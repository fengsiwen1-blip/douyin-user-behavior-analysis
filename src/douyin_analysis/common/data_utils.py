"""用户行为数据读取、数据库字段定义及报告保存工具。"""

import json
from pathlib import Path

import pandas as pd

from douyin_analysis.config import RESOURCES

EVENT_COLUMNS = """
    time TEXT,
    user_id TEXT,
    item_id TEXT,
    item_category TEXT,
    behavior_type TEXT
"""


def read_csv_chunks(
    file_path: Path,
    usecols: list[str] | None = None,
) -> pd.io.parsers.TextFileReader:
    """按照项目配置分块读取用户行为数据。"""
    if not file_path.is_file():
        raise FileNotFoundError(f"未找到数据文件：{file_path}")

    return pd.read_csv(
        file_path,
        usecols=usecols,
        chunksize=RESOURCES["chunk_rows"],
        dtype="string[pyarrow]",
        encoding="utf-8-sig",
        keep_default_na=False,
        skip_blank_lines=False,
        on_bad_lines="error",
    )


def load_cleaning_summary(
    file_path: Path,
) -> dict[str, int | float]:
    """读取并检查数据清洗统计结果。"""
    if not file_path.is_file():
        raise FileNotFoundError(f"未找到清洗报告：{file_path}")

    with file_path.open("r", encoding="utf-8") as stream:
        summary = json.load(stream)

    if not isinstance(summary, dict):
        raise ValueError("清洗报告格式错误")

    required_fields = {
        "input_rows",
        "invalid_rows",
        "duplicate_rows",
        "output_rows",
    }

    if not required_fields.issubset(summary):
        raise ValueError("清洗报告缺少必要的统计字段")

    result: dict[str, int | float] = {}

    for key, value in summary.items():
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise ValueError(f"统计字段 {key} 的数据类型错误")

        if key in required_fields:
            if not isinstance(value, int) or value < 0:
                raise ValueError(f"统计字段 {key} 的记录数量无效")

        result[key] = value

    return result


def save_json_report(
    report: dict[str, object],
    file_path: Path,
) -> None:
    """将统计结果保存为 JSON 文件。"""
    file_path.parent.mkdir(parents=True, exist_ok=True)

    with file_path.open("w", encoding="utf-8") as stream:
        json.dump(
            report,
            stream,
            ensure_ascii=False,
            indent=2,
            allow_nan=False,
        )
        stream.write("\n")
