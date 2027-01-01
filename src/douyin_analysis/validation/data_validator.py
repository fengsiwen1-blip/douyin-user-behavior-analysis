"""校验用户行为数据的完整性、一致性和唯一性。"""

import json
import logging
import sqlite3
from collections import Counter
from contextlib import closing
from datetime import datetime
from pathlib import Path
from tempfile import TemporaryDirectory

import pandas as pd

from douyin_analysis.config import COLUMNS, RESOURCES, ROOT

LOGGER = logging.getLogger(__name__)

CLEAN_DIR = ROOT / "data" / "interim" / "clean_20261231_224553"
CLEAN_FILE = CLEAN_DIR / "cleaned.csv"
SUMMARY_FILE = CLEAN_DIR / "summary.json"
OUTPUT_DIR = ROOT / "results" / "quality_reports"

TIME_FORMAT = "%Y-%m-%d %H:%M:%S"
TIME_PATTERN = r"[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2}"
VALID_BEHAVIORS = {"1", "2", "3", "4"}

CREATE_TABLE = """
CREATE TABLE events (
    time TEXT,
    user_id TEXT,
    item_id TEXT,
    item_category TEXT,
    behavior_type TEXT
)
"""

INSERT_ROW = """
INSERT INTO events (
    time, user_id, item_id, item_category, behavior_type
)
VALUES (?, ?, ?, ?, ?)
"""


def load_summary(file_path: Path) -> dict[str, int | float]:
    """读取清洗阶段的统计结果。"""
    if not file_path.is_file():
        raise FileNotFoundError(f"未找到清洗报告：{file_path}")

    with file_path.open("r", encoding="utf-8") as stream:
        summary = json.load(stream)

    required_fields = {
        "input_rows",
        "invalid_rows",
        "duplicate_rows",
        "output_rows",
    }

    if not required_fields.issubset(summary):
        raise ValueError("清洗报告缺少必要的统计字段")

    return summary


def check_completeness(frame: pd.DataFrame) -> dict[str, int]:
    """统计各字段的缺失值及空字符串数量。"""
    counts = {}
    missing_rows = pd.Series(False, index=frame.index)

    for column in COLUMNS:
        missing = frame[column].fillna("").str.strip().eq("")
        counts[f"missing_{column}"] = int(missing.sum())
        missing_rows |= missing

    counts["missing_rows"] = int(missing_rows.sum())

    return counts


def check_consistency(
    frame: pd.DataFrame,
    checked_at: pd.Timestamp,
) -> dict[str, int]:
    """检查行为编码、时间格式及时间有效性。"""
    behaviors = frame["behavior_type"]
    invalid_behavior = ~behaviors.isin(VALID_BEHAVIORS)

    times = frame["time"]
    valid_format = times.str.fullmatch(TIME_PATTERN, na=False)

    parsed_times = pd.to_datetime(
        times,
        format=TIME_FORMAT,
        errors="coerce",
    )

    invalid_time = ~valid_format | parsed_times.isna()
    future_time = parsed_times > checked_at

    unexpected_precision = (
        parsed_times.dt.minute.ne(0) | parsed_times.dt.second.ne(0)
    ) & parsed_times.notna()

    return {
        "invalid_behavior": int(invalid_behavior.sum()),
        "invalid_time": int(invalid_time.sum()),
        "future_time": int(future_time.sum()),
        "unexpected_precision": int(unexpected_precision.sum()),
    }


def check_duplicates(db: sqlite3.Connection) -> int:
    """统计四元组中重复出现的额外记录数。"""
    query = """
        SELECT COALESCE(SUM(record_count - 1), 0)
        FROM (
            SELECT COUNT(*) AS record_count
            FROM events
            GROUP BY user_id, item_id, behavior_type, time
            HAVING COUNT(*) > 1
        )
    """

    return int(db.execute(query).fetchone()[0])


def check_item_category(db: sqlite3.Connection) -> int:
    """统计对应多个商品类别的商品数量。"""
    query = """
        SELECT COUNT(*)
        FROM (
            SELECT item_id
            FROM events
            WHERE item_id <> ''
              AND item_category <> ''
            GROUP BY item_id
            HAVING COUNT(DISTINCT item_category) > 1
        )
    """

    return int(db.execute(query).fetchone()[0])


def scan_data(
    db: sqlite3.Connection,
    file_path: Path,
    checked_at: pd.Timestamp,
) -> Counter[str]:
    """分块读取清洗后的数据，汇总各项校验指标。"""
    if not file_path.is_file():
        raise FileNotFoundError(f"未找到清洗后的数据：{file_path}")

    db.execute(CREATE_TABLE)
    totals: Counter[str] = Counter()

    with pd.read_csv(
        file_path,
        chunksize=RESOURCES["chunk_rows"],
        dtype="string[pyarrow]",
        encoding="utf-8-sig",
        keep_default_na=False,
        skip_blank_lines=False,
        on_bad_lines="error",
    ) as reader:
        for number, frame in enumerate(reader, start=1):
            if tuple(frame.columns) != COLUMNS:
                raise ValueError("字段名称或字段顺序不一致")

            if not isinstance(frame.index, pd.RangeIndex):
                raise ValueError("数据行存在多余字段")

            totals["total_rows"] += len(frame)
            totals.update(check_completeness(frame))
            totals.update(check_consistency(frame, checked_at))

            with db:
                db.executemany(
                    INSERT_ROW,
                    frame.fillna("").itertuples(index=False, name=None),
                )

            LOGGER.info(
                "第 %d 块校验完成，累计检查 %d 行",
                number,
                totals["total_rows"],
            )

    if not totals["total_rows"]:
        raise ValueError("清洗后的数据文件为空")

    return totals


def calculate_rate(count: int, total: int) -> float:
    """计算异常记录占比。"""
    if total == 0:
        return 0.0

    return round(count / total * 100, 6)


def build_report(
    totals: Counter[str],
    summary: dict[str, int | float],
) -> pd.DataFrame:
    """汇总各项质量指标及校验结果。"""
    total_rows = totals["total_rows"]
    expected_rows = int(summary["output_rows"])

    checks = [
        ("完整性", "用户ID缺失", totals["missing_user_id"]),
        ("完整性", "商品ID缺失", totals["missing_item_id"]),
        ("完整性", "商品类别缺失", totals["missing_item_category"]),
        ("完整性", "行为类型缺失", totals["missing_behavior_type"]),
        ("完整性", "行为时间缺失", totals["missing_time"]),
        ("一致性", "无效行为编码", totals["invalid_behavior"]),
        ("一致性", "无效时间格式或日期", totals["invalid_time"]),
        ("一致性", "未来时间", totals["future_time"]),
        ("一致性", "时间精度异常", totals["unexpected_precision"]),
        ("唯一性", "四元组重复记录", totals["duplicate_rows"]),
    ]

    records = []

    for dimension, name, count in checks:
        records.append(
            {
                "校验维度": dimension,
                "校验项目": name,
                "异常数量": count,
                "异常占比(%)": calculate_rate(count, total_rows),
                "校验结果": "通过" if count == 0 else "未通过",
            }
        )

    category_count = totals["category_conflicts"]

    records.append(
        {
            "校验维度": "一致性",
            "校验项目": "对应多个类别的商品数",
            "异常数量": category_count,
            "异常占比(%)": None,
            "校验结果": "通过" if category_count == 0 else "待核查",
        }
    )

    row_difference = abs(total_rows - expected_rows)

    records.append(
        {
            "校验维度": "数量核对",
            "校验项目": "实际记录数与清洗报告差异",
            "异常数量": row_difference,
            "异常占比(%)": None,
            "校验结果": "通过" if row_difference == 0 else "未通过",
        }
    )

    calculated_rows = (
        int(summary["input_rows"])
        - int(summary["invalid_rows"])
        - int(summary["duplicate_rows"])
    )

    balance_difference = abs(calculated_rows - expected_rows)

    records.append(
        {
            "校验维度": "数量核对",
            "校验项目": "清洗前后记录数量平衡",
            "异常数量": balance_difference,
            "异常占比(%)": None,
            "校验结果": "通过" if balance_difference == 0 else "未通过",
        }
    )

    return pd.DataFrame(records)


def save_report(
    result: pd.DataFrame,
    totals: Counter[str],
    summary: dict[str, int | float],
    started_at: datetime,
) -> None:
    """保存质量校验结果及运行信息。"""
    run_name = started_at.strftime("validation_%Y%m%d_%H%M%S")
    report_dir = OUTPUT_DIR / run_name
    report_dir.mkdir(parents=True, exist_ok=False)

    csv_file = report_dir / "quality_report.csv"
    json_file = report_dir / "quality_report.json"

    result.to_csv(
        csv_file,
        index=False,
        encoding="utf-8-sig",
        float_format="%.6f",
    )

    passed = int(result["校验结果"].eq("通过").sum())
    failed = int(result["校验结果"].eq("未通过").sum())
    pending = int(result["校验结果"].eq("待核查").sum())

    if failed:
        status = "未通过"
    elif pending:
        status = "待核查"
    else:
        status = "通过"

    report = {
        "started_at": started_at.isoformat(),
        "finished_at": datetime.now().astimezone().isoformat(),
        "source_file": str(CLEAN_FILE.relative_to(ROOT)),
        "source_summary": str(SUMMARY_FILE.relative_to(ROOT)),
        "chunk_rows": RESOURCES["chunk_rows"],
        "total_rows": totals["total_rows"],
        "expected_rows": int(summary["output_rows"]),
        "missing_rows": totals["missing_rows"],
        "duplicate_rows": totals["duplicate_rows"],
        "category_conflicts": totals["category_conflicts"],
        "total_checks": len(result),
        "passed_checks": passed,
        "failed_checks": failed,
        "pending_checks": pending,
        "overall_status": status,
        "details": json.loads(
            result.to_json(
                orient="records",
                force_ascii=False,
            )
        ),
    }

    with json_file.open("w", encoding="utf-8") as stream:
        json.dump(
            report,
            stream,
            ensure_ascii=False,
            indent=2,
        )

    LOGGER.info("质量校验结果：%s", status)
    LOGGER.info("通过 %d 项，未通过 %d 项，待核查 %d 项", passed, failed, pending)
    LOGGER.info("质量报告已保存至 %s", report_dir)


def main() -> None:
    """执行数据质量校验并生成报告。"""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )

    started_at = datetime.now().astimezone()
    checked_at = pd.Timestamp.now()
    summary = load_summary(SUMMARY_FILE)

    LOGGER.info("开始校验清洗后的用户行为数据")

    with TemporaryDirectory(dir=CLEAN_DIR) as temp:
        db_path = Path(temp) / "validation.db"

        with closing(sqlite3.connect(db_path)) as db:
            db.execute("PRAGMA temp_store = FILE")

            totals = scan_data(db, CLEAN_FILE, checked_at)

            LOGGER.info("开始检查四元组唯一性")
            totals["duplicate_rows"] = check_duplicates(db)

            LOGGER.info("开始检查商品与类别的对应关系")
            totals["category_conflicts"] = check_item_category(db)

    result = build_report(totals, summary)

    LOGGER.info(
        "数据质量校验明细：\n%s",
        result.to_string(index=False),
    )

    save_report(result, totals, summary, started_at)


if __name__ == "__main__":
    main()