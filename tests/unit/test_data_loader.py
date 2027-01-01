"""用户行为数据加载测试。"""

from pathlib import Path
from zipfile import ZipFile

import pandas as pd
import pytest

from douyin_analysis.config import COLUMNS
from douyin_analysis.ingestion.data_loader import inspect_chunk, verify_source


def test_inspect_chunk() -> None:
    """检查含重复记录的数据块中缺失值和异常值的统计结果。"""
    row = ["2025-12-01 09", "001", "2", "3", "1"]
    frame = pd.DataFrame(
        [row, row, ["2025-02-30 12", "", "2", "3", "5"]],
        columns=COLUMNS,
        dtype="string[pyarrow]",
    )
    original = frame.copy()
    stats = inspect_chunk(frame)
    assert stats["rows"] == 3
    assert stats["code_1"] == 2
    assert stats["blank_user_id"] == 1
    assert stats["invalid_or_blank_time"] == 1
    assert stats["invalid_or_blank_code"] == 1
    pd.testing.assert_frame_equal(frame, original)


def test_bad_header() -> None:
    """拒绝与约定不一致的表头。"""
    with pytest.raises(ValueError, match="表头"):
        inspect_chunk(pd.DataFrame(columns=["wrong"]))


def test_archive_mismatch(tmp_path: Path) -> None:
    """检查 CSV 与压缩包内容不一致时的报错。"""
    source = tmp_path / "sample.csv"
    source.write_bytes(b"original")
    with ZipFile(tmp_path / "sample.csv.zip", "w") as archive:
        archive.write(source, source.name)
    assert len(verify_source(source)) == 64
    source.write_bytes(b"changed")
    with pytest.raises(ValueError, match="不一致"):
        verify_source(source)
