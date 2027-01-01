"""清洗用户行为记录，按用户每日行为次数识别高频活动。"""

import json
import logging
import sqlite3
from contextlib import closing
from datetime import datetime
from pathlib import Path
from tempfile import TemporaryDirectory

import pandas as pd

from douyin_analysis.config import COLUMNS, RAW_FILE, RESOURCES, ROOT

LOGGER = logging.getLogger(__name__)
TIME_FORMAT = "%Y-%m-%d %H"

CREATE_TABLE = """
CREATE TABLE events (
    time TEXT,
    user_id TEXT,
    item_id TEXT,
    item_category TEXT,
    behavior_type TEXT,
    PRIMARY KEY (user_id, item_id, behavior_type, time)
) WITHOUT ROWID
"""

INSERT_ROW = """
INSERT INTO events VALUES (?, ?, ?, ?, ?)
ON CONFLICT(user_id, item_id, behavior_type, time) DO NOTHING
"""


def clean_chunk(frame: pd.DataFrame) -> pd.DataFrame:
    """去除首尾空白，筛选字段完整、行为编码和时间有效的记录。"""
    if tuple(frame.columns) != COLUMNS or not isinstance(frame.index, pd.RangeIndex):
        raise ValueError("CSV 字段或列顺序不匹配")

    data = frame.apply(lambda column: column.fillna("").str.strip())
    valid = data.ne("").all(axis=1) & data["behavior_type"].isin(list("1234"))

    times = pd.to_datetime(data["time"], format=TIME_FORMAT, errors="coerce")
    valid &= data["time"].str.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}")
    valid &= times.notna() & (times <= pd.Timestamp.now())

    result = data.loc[valid].copy()
    result["time"] = times.loc[valid].dt.strftime("%Y-%m-%d %H:%M:%S")
    return result


def load_events(db: sqlite3.Connection, source: Path) -> dict[str, int]:
    """用四字段主键跨块去重，保留最早读到的有效行。"""
    db.execute(CREATE_TABLE)
    total = valid = 0

    with pd.read_csv(
        source,
        chunksize=RESOURCES["chunk_rows"],
        dtype="string[pyarrow]",
        encoding="utf-8-sig",
        keep_default_na=False,
        skip_blank_lines=False,
        on_bad_lines="error",
    ) as reader:
        for number, frame in enumerate(reader, start=1):
            cleaned = clean_chunk(frame)
            total += len(frame)
            valid += len(cleaned)

            with db:
                db.executemany(
                    INSERT_ROW,
                    cleaned.itertuples(index=False, name=None),
                )

            LOGGER.info("第 %d 块完成，累计读取 %d 行", number, total)

    kept = db.execute("SELECT COUNT(*) FROM events").fetchone()[0]

    if not kept:
        raise ValueError("没有有效记录，请检查文件和时间格式")

    return {
        "input_rows": total,
        "invalid_rows": total - valid,
        "duplicate_rows": valid - kept,
        "output_rows": kept,
    }


def flag_activity(db: sqlite3.Connection, folder: Path) -> dict[str, float]:
    """按用户和日期汇总，按四分位距上界标记高频用户日。"""
    db.execute(
        """
        CREATE TABLE daily AS
        SELECT
            user_id,
            substr(time, 1, 10) AS day,
            COUNT(*) AS actions
        FROM events
        GROUP BY user_id, substr(time, 1, 10)
        """
    )

    counts = pd.read_sql_query("SELECT actions FROM daily", db)["actions"]
    lower, upper = counts.quantile([0.25, 0.75])
    limit = float(upper + 1.5 * (upper - lower))

    query = "SELECT * FROM daily WHERE actions > ?"

    with (folder / "high_activity.csv").open("w", encoding="utf-8") as stream:
        stream.write("user_id,day,actions\n")

        for part in pd.read_sql_query(
            query,
            db,
            params=(limit,),
            chunksize=50000,
        ):
            part.to_csv(stream, index=False, header=False)

    return {
        "iqr_upper": limit,
        "flagged_user_days": int((counts > limit).sum()),
    }


def run_cleaning(source: Path, folder: Path) -> None:
    """输出清洗明细、高频用户日清单和行数统计。"""
    folder.mkdir(parents=True, exist_ok=False)

    with TemporaryDirectory(dir=folder) as temp:
        with closing(sqlite3.connect(Path(temp) / "events.db")) as db:
            db.execute("PRAGMA temp_store = FILE")
            stats = load_events(db, source)
            activity = flag_activity(db, folder)

            output = folder / "cleaned.csv"

            with output.open("w", encoding="utf-8") as stream:
                stream.write(",".join(COLUMNS) + "\n")

                for part in pd.read_sql_query(
                    "SELECT * FROM events",
                    db,
                    chunksize=RESOURCES["chunk_rows"],
                ):
                    part.to_csv(stream, index=False, header=False)

    report = json.dumps({**stats, **activity}, indent=2)
    (folder / "summary.json").write_text(report + "\n", encoding="utf-8")

    LOGGER.info("清洗结果保存在 %s\n%s", folder, report)


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(message)s",
    )
    run_name = datetime.now().strftime("clean_%Y%m%d_%H%M%S")
    run_cleaning(RAW_FILE, ROOT / "data" / "interim" / run_name)