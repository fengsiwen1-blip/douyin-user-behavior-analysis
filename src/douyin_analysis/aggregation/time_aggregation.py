"""按自然日统计用户行为次数、活跃用户数和购买用户数。"""

import logging
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq  # type: ignore[import-untyped]

from douyin_analysis.aggregation.user_aggregation import summarize_batch
from douyin_analysis.config import RESOURCES, ROOT

LOGGER = logging.getLogger(__name__)
SOURCE = ROOT / "data" / "processed" / "user_behavior.parquet"
TARGET = ROOT / "data" / "aggregated" / "time_aggregation.parquet"

DAILY_NAMES = {
    "user_pre_count": "day_pre_count",
    "user_fav_count": "day_fav_count",
    "user_cart_count": "day_cart_count",
    "user_buy_count": "day_buy_count",
}


def aggregate_days(source: Path) -> pd.DataFrame:
    """合并跨块的用户日记录，再按日期统计人数和次数。"""
    parts = []
    with pq.ParquetFile(source) as parquet:
        expected = int(parquet.metadata.num_rows)
        if not expected:
            raise ValueError("输入文件没有行为记录")

        for batch in parquet.iter_batches(
            columns=["time", "user_id", "behavior_type"],
            batch_size=RESOURCES["chunk_rows"],
        ):
            parts.append(summarize_batch(batch.to_pandas()))
            LOGGER.info("已汇总 %d 个数据块", len(parts))

    user_days = pd.concat(parts).groupby(level=["day", "user_id"]).sum()
    by_day = user_days.groupby(level="day", sort=True)
    daily = by_day.sum().rename(columns=DAILY_NAMES)
    daily.insert(0, "day_bev_count", daily.sum(axis=1))
    daily["day_active_users"] = by_day.size()
    buyers = user_days["user_buy_count"].gt(0)
    daily["day_buy_users"] = buyers.groupby(level="day").sum()

    if daily["day_bev_count"].sum() != expected:
        raise ValueError("每日交互次数合计与输入记录数不一致")
    if daily["day_buy_users"].gt(daily["day_active_users"]).any():
        raise ValueError("购买用户数超过当日活跃用户数")
    if daily["day_buy_users"].gt(daily["day_buy_count"]).any():
        raise ValueError("购买用户数超过当日购买次数")

    return daily.reset_index()


def main() -> None:
    """保存时间维度中间表，输出日期范围及行为合计。"""
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    daily = aggregate_days(SOURCE)
    TARGET.parent.mkdir(parents=True, exist_ok=True)
    daily.to_parquet(TARGET, engine="pyarrow", compression="snappy", index=False)

    dates = daily["day"].dt.date
    LOGGER.info("日期范围：%s 至 %s", dates.min(), dates.max())
    LOGGER.info("有行为记录的天数：%d", len(daily))
    for name in ["day_bev_count", *DAILY_NAMES.values()]:
        LOGGER.info("%s：%d", name, daily[name].sum())
    LOGGER.info("时间聚合表已保存至 %s", TARGET)


if __name__ == "__main__":
    main()
