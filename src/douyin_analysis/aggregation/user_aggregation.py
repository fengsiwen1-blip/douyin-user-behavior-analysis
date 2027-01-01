"""按用户汇总去重后的交互次数和活跃天数。"""

import logging
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq  # type: ignore[import-untyped]

from douyin_analysis.config import RESOURCES, ROOT

LOGGER = logging.getLogger(__name__)

INPUT_FILE = ROOT / "data" / "processed" / "user_behavior.parquet"
OUTPUT_FILE = ROOT / "data" / "aggregated" / "user_aggregation.parquet"

BEHAVIORS = {
    1: "user_pre_count",
    2: "user_fav_count",
    3: "user_cart_count",
    4: "user_buy_count",
}


def summarize_batch(frame: pd.DataFrame) -> pd.DataFrame:
    """按用户和自然日统计每种行为的次数。"""
    if frame.isna().any().any() or frame["user_id"].str.strip().eq("").any():
        raise ValueError("用户、时间或行为字段存在缺失值")

    if not frame["behavior_type"].isin(BEHAVIORS.keys()).all():
        raise ValueError("存在无效行为编码")

    day = frame["time"].dt.normalize().rename("day")
    counts = frame.groupby(["user_id", day, "behavior_type"]).size()

    return (
        counts.unstack("behavior_type", fill_value=0)
        .reindex(columns=list(BEHAVIORS), fill_value=0)
        .rename(columns=BEHAVIORS)
        .rename_axis(columns=None)
    )


def aggregate_users(source: Path) -> pd.DataFrame:
    """合并跨块的同一用户日，再计算全周期用户指标。"""
    parts = []

    with pq.ParquetFile(source) as parquet:
        total_rows = parquet.metadata.num_rows

        if total_rows == 0:
            raise ValueError("输入文件没有行为记录")

        batches = parquet.iter_batches(
            batch_size=RESOURCES["chunk_rows"],
            columns=["user_id", "time", "behavior_type"],
        )

        for number, batch in enumerate(batches, start=1):
            parts.append(summarize_batch(batch.to_pandas()))
            LOGGER.info("第 %d 块汇总完成", number)

    daily = pd.concat(parts).groupby(level=["user_id", "day"]).sum()

    grouped = daily.groupby(level="user_id")
    users = grouped.sum()

    users.insert(0, "user_bev_count", users.sum(axis=1))
    users["user_active_days"] = grouped.size()

    if not users.index.is_unique or users["user_bev_count"].sum() != total_rows:
        raise ValueError("用户唯一性或交互总数校验失败")

    return users.reset_index()


def main() -> None:
    """生成用户维度聚合表。"""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(message)s",
    )

    users = aggregate_users(INPUT_FILE)

    OUTPUT_FILE.parent.mkdir(parents=True, exist_ok=True)

    users.to_parquet(
        OUTPUT_FILE,
        engine="pyarrow",
        compression="snappy",
        index=False,
    )

    LOGGER.info("用户数：%d", len(users))
    LOGGER.info("总交互数：%d", users["user_bev_count"].sum())

    for name in BEHAVIORS.values():
        LOGGER.info("%s：%d", name, users[name].sum())

    LOGGER.info("用户聚合表已保存至 %s", OUTPUT_FILE)


if __name__ == "__main__":
    main()
