"""验证原始数据结构、分块读取和本地并行计算。"""

import logging
from importlib.metadata import version
from pathlib import Path
from time import perf_counter

import dask.array as da
import pandas as pd
import psutil
from distributed import Client, LocalCluster

from douyin_analysis.config import COLUMNS, RAW_FILE, RESOURCES


def read_sample(path: Path) -> pd.DataFrame:
    """读取首块并检查列名和非空性。"""
    with pd.read_csv(
        path,
        dtype="string[pyarrow]",
        chunksize=RESOURCES["chunk_rows"],
    ) as reader:
        frame = next(reader, None)
    if frame is None or frame.empty or tuple(frame.columns) != COLUMNS:
        raise ValueError("CSV 为空或字段不匹配")
    return frame


def main() -> None:
    """测试两个工作进程与本地分块读取。"""
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    for package in ("pandas", "numpy", "pyarrow", "dask"):
        logging.info("%s %s", package, version(package))
    logging.info("RAM %.1f GiB", psutil.virtual_memory().total / 2**30)
    start = perf_counter()
    frame = read_sample(RAW_FILE)
    logging.info(
        "rows=%d columns=%d memory=%.2f MiB read=%.3f s",
        *frame.shape,
        frame.memory_usage(deep=True).sum() / 2**20,
        perf_counter() - start,
    )
    with (
        LocalCluster(
            n_workers=RESOURCES["workers"],
            threads_per_worker=RESOURCES["threads_per_worker"],
            memory_limit=RESOURCES["memory_limit"],
            host="127.0.0.1",
            dashboard_address=None,
        ) as cluster,
        Client(cluster) as client,
    ):
        client.wait_for_workers(RESOURCES["workers"], timeout=30)
        valid = frame["behavior_type"].isin(["1", "2", "3", "4"]).to_numpy()
        count = da.from_array(valid, chunks=50000).sum().compute()
        logging.info("workers=%d valid_codes=%d", len(client.nthreads()), count)


if __name__ == "__main__":
    main()
