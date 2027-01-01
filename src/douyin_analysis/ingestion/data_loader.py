"""分块加载并校验用户行为数据。"""

import hashlib
import json
import logging
from collections import Counter
from datetime import datetime
from itertools import islice
from pathlib import Path
from time import perf_counter
from typing import IO
from zipfile import ZipFile

import pandas as pd
import psutil
from distributed import Client

from douyin_analysis.config import COLUMNS, RAW_FILE, RESOURCES, ROOT

LOGGER = logging.getLogger(__name__)
BLOCK_BYTES = 1024**2


def _digest(stream: IO[bytes]) -> str:
    digest = hashlib.sha256()
    while block := stream.read(BLOCK_BYTES):
        digest.update(block)
    return digest.hexdigest()


def verify_source(path: Path) -> str:
    """逐块核对 CSV 和同名 ZIP 内的原始文件，返回 SHA-256。"""
    with path.open("rb") as source:
        fingerprint = _digest(source)
    with ZipFile(path.with_suffix(".csv.zip")) as archive:
        with archive.open(path.name) as member:
            if _digest(member) != fingerprint:
                raise ValueError("CSV 与压缩包内文件不一致，请检查数据版本")
    return fingerprint


def inspect_chunk(frame: pd.DataFrame) -> dict[str, int]:
    """统计各列空值、行为编码分布及时间格式异常数。"""
    if tuple(frame.columns) != COLUMNS:
        raise ValueError(f"CSV 表头或列顺序不匹配：{list(frame.columns)}")
    counts = {"rows": len(frame)}
    for column in COLUMNS:
        counts[f"blank_{column}"] = int(
            frame[column].fillna("").str.strip().eq("").sum()
        )
    codes = frame["behavior_type"].value_counts()
    for code in ("1", "2", "3", "4"):
        counts[f"code_{code}"] = int(codes.get(code, 0))
    counts["invalid_or_blank_code"] = len(frame) - sum(
        counts[f"code_{code}"] for code in "1234"
    )
    times = frame["time"]
    parsed = pd.to_datetime(times, format="%Y-%m-%d %H", errors="coerce")
    valid = times.str.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}", na=False)
    counts["invalid_or_blank_time"] = int((~valid | parsed.isna()).sum())
    return counts


def _rss_mib() -> float:
    return float(psutil.Process().memory_info().rss) / BLOCK_BYTES


def scan_csv(path: Path, client: Client) -> dict[str, int]:
    """每批最多提交一个分块给每个 worker，只取回汇总数字。"""
    totals: Counter[str] = Counter()
    size = RESOURCES["chunk_rows"]
    batch_size = RESOURCES["workers"]
    peak = 0.0
    with pd.read_csv(
        path,
        dtype="string[pyarrow]",
        chunksize=size,
        keep_default_na=False,
        skip_blank_lines=False,
        encoding="utf-8-sig",
        on_bad_lines="error",
    ) as reader:
        while True:
            batch = list(islice(reader, batch_size))
            if not batch:
                break
            if any(not isinstance(frame.index, pd.RangeIndex) for frame in batch):
                raise ValueError("CSV 行中存在多余字段")
            futures = client.map(
                inspect_chunk, client.scatter(batch, hash=False), pure=False
            )
            for counts in client.gather(futures):
                totals.update(counts)
                totals["chunks"] += 1
            peak = max(peak, _rss_mib() + sum(client.run(_rss_mib).values()))
            LOGGER.info("已读取 %d 块，累计 %d 行", totals["chunks"], totals["rows"])
            del batch, futures
    if not totals["rows"]:
        raise ValueError("CSV 没有数据行")
    return {**totals, "sampled_rss_mib": round(peak)}


def main() -> None:
    """按项目配置运行全量检查，保存本次日志与统计结果。"""
    started = datetime.now().astimezone()
    name = started.strftime("load_%Y%m%d_%H%M%S")
    log_dir = ROOT / "logs"
    reports = ROOT / "results/quality_reports"
    for directory in (log_dir, reports):
        directory.mkdir(parents=True, exist_ok=True)
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
        handlers=[
            logging.StreamHandler(),
            logging.FileHandler(log_dir / f"{name}.log", encoding="utf-8"),
        ],
    )
    start = perf_counter()
    fingerprint = verify_source(RAW_FILE)
    LOGGER.info("CSV 与 ZIP 内容一致")
    scan_start = perf_counter()
    with Client(
        host="127.0.0.1",
        dashboard_address=None,
        memory_limit=RESOURCES["memory_limit"],
        n_workers=RESOURCES["workers"],
        threads_per_worker=RESOURCES["threads_per_worker"],
    ) as client:
        client.wait_for_workers(RESOURCES["workers"], timeout=60)
        stats = scan_csv(RAW_FILE, client)
    report = {
        "started": started.isoformat(),
        "file": RAW_FILE.name,
        "bytes": RAW_FILE.stat().st_size,
        "sha256": fingerprint,
        "zip_matches": True,
        "authorization": "仅核对本地文件，数据使用授权须以提供方说明为准",
        "resources": RESOURCES,
        "scan_seconds_including_cluster": round(perf_counter() - scan_start, 3),
        "total_seconds": round(perf_counter() - start, 3),
        "memory_note": "每批完成时主进程及 worker 的 RSS 之和的最大采样值，非真实峰值",
        "stats": stats,
    }
    output = reports / f"{name}.json"
    output.write_text(
        json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    LOGGER.info("检查结果已保存到 %s", output)


if __name__ == "__main__":
    main()
