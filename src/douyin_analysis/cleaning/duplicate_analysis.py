"""统计不同用户行为的重复数量及重复率。"""

import json
import logging
from collections import Counter
from pathlib import Path

import pandas as pd

from douyin_analysis.config import RAW_FILE, RESOURCES, ROOT

LOGGER = logging.getLogger(__name__)

BEHAVIOR_NAMES = {
    "1": "浏览",
    "2": "收藏",
    "3": "加购",
    "4": "购买",
}

CLEAN_DIR = ROOT / "data" / "interim" / "clean_20261231_224553"
CLEAN_FILE = CLEAN_DIR / "cleaned.csv"
SUMMARY_FILE = CLEAN_DIR / "summary.json"
OUTPUT_DIR = ROOT / "results" / "quality_reports"


def count_behaviors(file_path: Path) -> Counter[str]:
    """分块统计各类用户行为的记录数量。"""
    if not file_path.is_file():
        raise FileNotFoundError(f"未找到数据文件：{file_path}")

    counts: Counter[str] = Counter()

    with pd.read_csv(
        file_path,
        usecols=["behavior_type"],
        dtype={"behavior_type": "string[pyarrow]"},
        chunksize=RESOURCES["chunk_rows"],
        encoding="utf-8-sig",
        keep_default_na=False,
        skip_blank_lines=False,
        on_bad_lines="error",
    ) as reader:
        for chunk in reader:
            behaviors = chunk["behavior_type"].str.strip()
            invalid = ~behaviors.isin(BEHAVIOR_NAMES.keys())

            if invalid.any():
                raise ValueError(f"{file_path.name} 存在无效行为编码")

            frequencies = behaviors.value_counts()

            for code, count in frequencies.items():
                counts[str(code)] += int(count)

    LOGGER.info(
        "%s 读取完成，共 %d 条记录",
        file_path.name,
        sum(counts.values()),
    )

    return counts


def validate_counts(
    raw_counts: Counter[str],
    clean_counts: Counter[str],
) -> None:
    """核对清洗前后的记录数量与清洗报告是否一致。"""
    if not SUMMARY_FILE.is_file():
        raise FileNotFoundError(f"未找到清洗报告：{SUMMARY_FILE}")

    with SUMMARY_FILE.open("r", encoding="utf-8") as stream:
        summary = json.load(stream)

    raw_total = sum(raw_counts.values())
    clean_total = sum(clean_counts.values())

    if raw_total != summary["input_rows"]:
        raise ValueError("原始记录数量与清洗报告不一致")

    if clean_total != summary["output_rows"]:
        raise ValueError("清洗后记录数量与清洗报告不一致")

    if summary["invalid_rows"] != 0:
        raise ValueError("存在无效记录，需单独区分无效记录与重复记录")

    if raw_total - clean_total != summary["duplicate_rows"]:
        raise ValueError("重复记录数量与清洗报告不一致")

    for code, name in BEHAVIOR_NAMES.items():
        if clean_counts[code] > raw_counts[code]:
            raise ValueError(f"{name}行为清洗后数量超过原始数量")

    LOGGER.info("记录数量核对通过")


def calculate_rate(numerator: int, denominator: int) -> float:
    """计算百分比，保留两位小数。"""
    if denominator == 0:
        return 0.0

    return round(numerator / denominator * 100, 2)


def analyze_duplicates(
    raw_counts: Counter[str],
    clean_counts: Counter[str],
) -> pd.DataFrame:
    """计算各类行为的重复率及其在全部重复记录中的占比。"""
    raw_total = sum(raw_counts.values())
    clean_total = sum(clean_counts.values())
    duplicate_total = raw_total - clean_total

    records = []

    for code, name in BEHAVIOR_NAMES.items():
        raw_count = raw_counts[code]
        clean_count = clean_counts[code]
        duplicate_count = raw_count - clean_count

        records.append(
            {
                "行为类型": name,
                "清洗前数量": raw_count,
                "清洗后数量": clean_count,
                "重复数量": duplicate_count,
                "重复率(%)": calculate_rate(
                    duplicate_count,
                    raw_count,
                ),
                "重复记录占比(%)": calculate_rate(
                    duplicate_count,
                    duplicate_total,
                ),
            }
        )

    records.append(
        {
            "行为类型": "合计",
            "清洗前数量": raw_total,
            "清洗后数量": clean_total,
            "重复数量": duplicate_total,
            "重复率(%)": calculate_rate(
                duplicate_total,
                raw_total,
            ),
            "重复记录占比(%)": 100.0 if duplicate_total else 0.0,
        }
    )

    return pd.DataFrame(records)


def save_report(result: pd.DataFrame) -> None:
    """保存不同用户行为的重复记录统计结果。"""
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    output_file = OUTPUT_DIR / "duplicate_analysis.csv"

    result.to_csv(
        output_file,
        index=False,
        encoding="utf-8-sig",
        float_format="%.2f",
    )

    LOGGER.info("统计结果已保存至 %s", output_file)


def main() -> None:
    """读取清洗前后的数据并生成重复记录分析报告。"""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(message)s",
    )

    LOGGER.info("开始统计原始数据")
    raw_counts = count_behaviors(RAW_FILE)

    LOGGER.info("开始统计清洗后数据")
    clean_counts = count_behaviors(CLEAN_FILE)

    validate_counts(raw_counts, clean_counts)

    result = analyze_duplicates(raw_counts, clean_counts)

    LOGGER.info(
        "各类用户行为重复情况：\n%s",
        result.to_string(index=False),
    )

    save_report(result)


if __name__ == "__main__":
    main()