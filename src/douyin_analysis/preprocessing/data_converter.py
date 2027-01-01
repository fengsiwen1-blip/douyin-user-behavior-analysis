"""将清洗后的用户行为数据转换为 Parquet 格式。"""

import logging
from datetime import datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter

import pandas as pd
import pyarrow as pa  # type: ignore[import-untyped]
import pyarrow.parquet as pq  # type: ignore[import-untyped]

from douyin_analysis.common.data_utils import (
    load_cleaning_summary,
    read_csv_chunks,
    save_json_report,
)
from douyin_analysis.config import COLUMNS, RESOURCES, ROOT

LOGGER = logging.getLogger(__name__)

CLEAN_DIR = ROOT / "data" / "interim" / "clean_20261231_224553"
INPUT_FILE = CLEAN_DIR / "cleaned.csv"
SUMMARY_FILE = CLEAN_DIR / "summary.json"

OUTPUT_DIR = ROOT / "data" / "processed"
OUTPUT_FILE = OUTPUT_DIR / "user_behavior.parquet"
REPORT_DIR = ROOT / "results" / "quality_reports"

TIME_FORMAT = "%Y-%m-%d %H:%M:%S"
COMPRESSION = "snappy"
BYTES_PER_MIB = 1024**2

PARQUET_SCHEMA = pa.schema(
    [
        pa.field("time", pa.timestamp("ms"), nullable=False),
        pa.field("user_id", pa.string(), nullable=False),
        pa.field("item_id", pa.string(), nullable=False),
        pa.field("item_category", pa.string(), nullable=False),
        pa.field("behavior_type", pa.uint8(), nullable=False),
    ]
)


def get_file_size(file_path: Path) -> float:
    """计算文件大小，单位为 MiB。"""
    return round(file_path.stat().st_size / BYTES_PER_MIB, 2)


def optimize_types(frame: pd.DataFrame) -> pa.Table:
    """统一时间类型并压缩行为编码的存储空间。"""
    if tuple(frame.columns) != COLUMNS:
        raise ValueError("输入文件的字段名称或顺序不一致")

    if not isinstance(frame.index, pd.RangeIndex):
        raise ValueError("输入文件存在多余字段")

    data = frame.copy()

    for column in COLUMNS:
        if data[column].fillna("").str.strip().eq("").any():
            raise ValueError(f"字段 {column} 存在缺失值")

    data["time"] = pd.to_datetime(
        data["time"],
        format=TIME_FORMAT,
        errors="raise",
    )

    if data["time"].isna().any():
        raise ValueError("时间字段存在无效值")

    valid_behaviors = {"1", "2", "3", "4"}

    if not data["behavior_type"].isin(valid_behaviors).all():
        raise ValueError("存在无效行为编码")

    data["behavior_type"] = data["behavior_type"].astype("uint8")

    return pa.Table.from_pandas(
        data,
        schema=PARQUET_SCHEMA,
        preserve_index=False,
        safe=True,
    )


def convert_to_parquet(
    input_file: Path,
    output_file: Path,
) -> dict[str, int]:
    """分块转换并写入压缩后的 Parquet 文件。"""
    total_rows = 0
    total_chunks = 0

    with pq.ParquetWriter(
        output_file,
        PARQUET_SCHEMA,
        compression=COMPRESSION,
        use_dictionary=["item_category", "behavior_type"],
        write_statistics=True,
    ) as writer:
        with read_csv_chunks(input_file) as reader:
            for number, frame in enumerate(reader, start=1):
                table = optimize_types(frame)

                writer.write_table(
                    table,
                    row_group_size=RESOURCES["chunk_rows"],
                )

                total_rows += table.num_rows
                total_chunks += 1

                LOGGER.info(
                    "第 %d 块转换完成，累计写入 %d 行",
                    number,
                    total_rows,
                )

    if total_rows == 0:
        raise ValueError("输入文件没有有效数据")

    return {
        "total_rows": total_rows,
        "total_chunks": total_chunks,
    }


def validate_parquet(
    input_file: Path,
    output_file: Path,
    expected_rows: int,
) -> dict[str, int | bool]:
    """核对转换前后的记录数量、字段类型及数据内容。"""
    if not output_file.is_file():
        raise FileNotFoundError(f"未找到输出文件：{output_file}")

    verified_rows = 0
    verified_groups = 0

    with pq.ParquetFile(output_file) as parquet_file:
        actual_rows = parquet_file.metadata.num_rows
        row_groups = parquet_file.metadata.num_row_groups

        if actual_rows != expected_rows:
            raise ValueError(
                f"记录数量不一致，预期 {expected_rows} 行，实际 {actual_rows} 行"
            )

        if not parquet_file.schema_arrow.equals(PARQUET_SCHEMA):
            raise ValueError("Parquet 字段结构或数据类型不一致")

        with read_csv_chunks(input_file) as reader:
            for index, frame in enumerate(reader):
                if index >= row_groups:
                    raise ValueError("Parquet 数据块数量不足")

                source_table = optimize_types(frame)
                target_table = parquet_file.read_row_group(index)

                if not source_table.equals(target_table):
                    raise ValueError(f"第 {index + 1} 块数据内容不一致")

                verified_rows += target_table.num_rows
                verified_groups += 1

        if verified_rows != expected_rows:
            raise ValueError("逐块校验的记录总数不一致")

        if verified_groups != row_groups:
            raise ValueError("转换前后的数据块数量不一致")

    return {
        "verified_rows": verified_rows,
        "row_groups": verified_groups,
        "schema_matches": True,
        "content_matches": True,
    }


def calculate_reduction(
    original_size: int,
    converted_size: int,
) -> float:
    """计算格式转换后的文件体积减少比例。"""
    if original_size <= 0:
        raise ValueError("原始文件大小无效")

    reduction = (original_size - converted_size) / original_size
    return round(reduction * 100, 2)


def save_report(
    report: dict[str, object],
    started_at: datetime,
) -> None:
    """保存格式转换及数据一致性校验结果。"""
    report_name = started_at.strftime("conversion_%Y%m%d_%H%M%S.json")
    report_file = REPORT_DIR / report_name

    save_json_report(report, report_file)
    LOGGER.info("格式转换报告已保存至 %s", report_file)


def main() -> None:
    """执行 CSV 到 Parquet 的转换与校验。"""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )

    started_at = datetime.now().astimezone()
    summary = load_cleaning_summary(SUMMARY_FILE)
    expected_rows = int(summary["output_rows"])

    if expected_rows <= 0:
        raise ValueError("清洗报告中的记录数量无效")

    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    LOGGER.info("开始转换用户行为数据")
    LOGGER.info("预期记录数量：%d", expected_rows)

    with TemporaryDirectory(dir=OUTPUT_DIR) as temp:
        temporary_file = Path(temp) / OUTPUT_FILE.name
        convert_start = perf_counter()

        conversion = convert_to_parquet(
            INPUT_FILE,
            temporary_file,
        )

        convert_seconds = round(perf_counter() - convert_start, 2)

        LOGGER.info("格式转换完成，开始校验数据")

        validate_start = perf_counter()

        validation = validate_parquet(
            INPUT_FILE,
            temporary_file,
            expected_rows,
        )

        validate_seconds = round(perf_counter() - validate_start, 2)

        temporary_file.replace(OUTPUT_FILE)

    original_size = INPUT_FILE.stat().st_size
    converted_size = OUTPUT_FILE.stat().st_size

    reduction = calculate_reduction(
        original_size,
        converted_size,
    )

    report: dict[str, object] = {
        "started_at": started_at.isoformat(),
        "finished_at": datetime.now().astimezone().isoformat(),
        "input_file": str(INPUT_FILE.relative_to(ROOT)),
        "output_file": str(OUTPUT_FILE.relative_to(ROOT)),
        "input_format": "CSV",
        "output_format": "Parquet",
        "compression": COMPRESSION,
        "chunk_rows": RESOURCES["chunk_rows"],
        "expected_rows": expected_rows,
        "total_rows": conversion["total_rows"],
        "total_chunks": conversion["total_chunks"],
        "csv_size_mib": get_file_size(INPUT_FILE),
        "parquet_size_mib": get_file_size(OUTPUT_FILE),
        "size_reduction_percent": reduction,
        "conversion_seconds": convert_seconds,
        "validation_seconds": validate_seconds,
        "validation": validation,
        "field_types": {field.name: str(field.type) for field in PARQUET_SCHEMA},
        "status": "通过",
    }

    save_report(report, started_at)

    LOGGER.info("数据格式转换完成")
    LOGGER.info("转换记录数：%d", conversion["total_rows"])
    LOGGER.info("转换数据块数：%d", conversion["total_chunks"])
    LOGGER.info("CSV 文件大小：%.2f MiB", get_file_size(INPUT_FILE))
    LOGGER.info("Parquet 文件大小：%.2f MiB", get_file_size(OUTPUT_FILE))
    LOGGER.info("文件体积减少比例：%.2f%%", reduction)
    LOGGER.info("格式转换耗时：%.2f 秒", convert_seconds)
    LOGGER.info("数据校验耗时：%.2f 秒", validate_seconds)
    LOGGER.info("数据一致性校验通过")
    LOGGER.info("输出文件：%s", OUTPUT_FILE)


if __name__ == "__main__":
    main()
