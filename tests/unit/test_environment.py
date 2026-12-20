"""测试用户 ID 和 CSV 表头的读取。"""

from pathlib import Path

import pytest

from douyin_analysis.config import COLUMNS
from scripts.check_environment import read_sample


def test_valid_sample(tmp_path: Path) -> None:
    """用户 ID 001 读入后仍应是字符串 001。"""
    path = tmp_path / "sample.csv"
    path.write_text(",".join(COLUMNS) + "\n2025-12-06 02,001,2,3,1\n", encoding="utf-8")
    assert read_sample(path).iloc[0]["user_id"] == "001"


@pytest.mark.parametrize("content", ["wrong\n1\n", ",".join(COLUMNS) + "\n"])
def test_invalid_sample(tmp_path: Path, content: str) -> None:
    """列名不符或只有表头时，读取应失败。"""
    path = tmp_path / "sample.csv"
    path.write_text(content, encoding="utf-8")
    with pytest.raises(ValueError):
        read_sample(path)
