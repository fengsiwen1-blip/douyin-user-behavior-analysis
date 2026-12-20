"""以项目根目录为基准定位原始 CSV 和资源配置。"""

import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
RAW_FILE = ROOT / "data/raw/user_behavior.csv"
COLUMNS = ("time", "user_id", "item_id", "item_category", "behavior_type")
with (ROOT / "configs/resources.toml").open("rb") as stream:
    RESOURCES = tomllib.load(stream)
