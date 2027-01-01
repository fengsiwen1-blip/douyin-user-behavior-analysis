"""按商品统计各类交互次数及独立用户数。"""

import logging
import sqlite3
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

import pandas as pd
import pyarrow as pa  # type: ignore[import-untyped]
import pyarrow.parquet as pq  # type: ignore[import-untyped]

from douyin_analysis.config import RESOURCES, ROOT

LOGGER = logging.getLogger(__name__)

SOURCE = ROOT / "data" / "processed" / "user_behavior.parquet"
TARGET = ROOT / "data" / "aggregated" / "item_aggregation.parquet"

FIELDS = ["item_id", "item_category", "user_id", "behavior_type"]

METRICS = ["item_pre_count", "item_fav_count", "item_cart_count", "item_buy_count"]

ITEM_QUERY = """
SELECT item_id,
       MIN(item_category) AS item_category,
       COUNT(*) AS item_bev_count,
       SUM(behavior_type = 1) AS item_pre_count,
       SUM(behavior_type = 2) AS item_fav_count,
       SUM(behavior_type = 3) AS item_cart_count,
       SUM(behavior_type = 4) AS item_buy_count,
       COUNT(DISTINCT user_id) AS item_user_count,
       COUNT(DISTINCT item_category) AS category_count
FROM interactions
GROUP BY item_id
"""


def load_interactions(db: sqlite3.Connection, source: Path) -> int:
    """分批读取商品交互明细，保留字符串形式的标识字段。"""
    db.execute("""
        CREATE TABLE interactions (
            item_id TEXT NOT NULL,
            item_category TEXT NOT NULL,
            user_id TEXT NOT NULL,
            behavior_type INTEGER NOT NULL CHECK (behavior_type BETWEEN 1 AND 4)
        )
        """)

    with pq.ParquetFile(source) as parquet:
        rows = int(parquet.metadata.num_rows)

        if not rows:
            raise ValueError("商品交互明细为空")

        batches = parquet.iter_batches(
            columns=FIELDS,
            batch_size=RESOURCES["chunk_rows"],
        )

        for number, batch in enumerate(batches, start=1):
            frame = batch.to_pandas()[FIELDS]

            if frame.isna().any().any():
                raise ValueError(f"第 {number} 块存在缺失值")

            with db:
                db.executemany(
                    "INSERT INTO interactions VALUES (?, ?, ?, ?)",
                    frame.itertuples(index=False, name=None),
                )

            LOGGER.info("已读取第 %d 块", number)

    return rows


def write_items(db: sqlite3.Connection, output: Path) -> None:
    """全局分组后分批写入，检查商品类别和行为次数。"""
    schema = pa.schema(
        [("item_id", pa.string()), ("item_category", pa.string())]
        + [
            (name, pa.int64())
            for name in ["item_bev_count", *METRICS, "item_user_count"]
        ]
    )

    with pq.ParquetWriter(output, schema, compression="snappy") as writer:
        for part in pd.read_sql_query(
            ITEM_QUERY, db, chunksize=RESOURCES["chunk_rows"]
        ):
            if part.pop("category_count").ne(1).any():
                raise ValueError("存在对应多个类别的商品")

            if part[METRICS].sum(axis=1).ne(part["item_bev_count"]).any():
                raise ValueError("商品行为次数合计不一致")

            writer.write_table(
                pa.Table.from_pandas(part, schema=schema, preserve_index=False)
            )


def main() -> None:
    """生成商品聚合表并核对交互总数。"""
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")

    TARGET.parent.mkdir(parents=True, exist_ok=True)

    with TemporaryDirectory(dir=TARGET.parent) as temp:
        output = Path(temp) / TARGET.name

        with closing(sqlite3.connect(Path(temp) / "items.db")) as db:
            db.execute("PRAGMA temp_store = FILE")
            expected = load_interactions(db, SOURCE)
            write_items(db, output)

        totals = pd.read_parquet(output, columns=["item_bev_count", *METRICS]).sum()

        if totals["item_bev_count"] != expected:
            raise ValueError("商品交互总数与输入记录数不一致")

        LOGGER.info("商品数：%d", pq.read_metadata(output).num_rows)
        LOGGER.info("各项合计：\n%s", totals.to_string())

        output.replace(TARGET)

    LOGGER.info("商品聚合表已保存至 %s", TARGET)


if __name__ == "__main__":
    main()
