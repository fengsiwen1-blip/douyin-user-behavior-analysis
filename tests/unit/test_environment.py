"""验证样本读取规则。"""

from pathlib import Path

import pytest

from douyin_analysis.config import COLUMNS
from scripts.check_environment import read_sample


def test_valid_sample(tmp_path: Path) -> None:
    """标识符的前导零应保留。"""
    path = tmp_path / "sample.csv"
    path.write_text(",".join(COLUMNS) + "\n2025-12-06 02,001,2,3,1\n", encoding="utf-8")
    assert read_sample(path).iloc[0]["user_id"] == "001"


@pytest.mark.parametrize("content", ["wrong\n1\n", ",".join(COLUMNS) + "\n"])
def test_invalid_sample(tmp_path: Path, content: str) -> None:
    """拒绝错误字段或只有表头的文件。"""
    path = tmp_path / "sample.csv"
    path.write_text(content, encoding="utf-8")
    with pytest.raises(ValueError):
        read_sample(path)
