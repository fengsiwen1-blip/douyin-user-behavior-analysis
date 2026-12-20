# 抖音商城用户行为数据分析

分析商城里的浏览、收藏、加购和购买记录。目前可以用脚本试读 CSV，检查列名、列顺序和行为编码。全量清洗还没开始。

## 运行测试

用 Python 3.13，在项目根目录执行以下命令。测试会自己生成几行样本，不需要下载原始数据。

```sh
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
sh scripts/check.sh
```

已有虚拟环境时，重新打开终端只需先运行 `source .venv/bin/activate`。

## 试读本地 CSV

把压缩包里的 `user_behavior.csv` 解压到 `data/raw/`，然后运行

```sh
PYTHONPATH=src python scripts/check_environment.py
```

脚本只读第一块。先看日志里的 `rows` 和 `valid_codes`，两者相差多少，就有多少行的行为编码缺失或不在 1 到 4 之间。脚本不会删除这些行。

原始文件的列顺序如下。

```text
time,user_id,item_id,item_category,behavior_type
```

- 时间形如 `2025-12-06 02`，日期和小时之间有一个空格。清洗时再把 `time` 转为 `timestamp`，把 `item_category` 改名为 `category_id`。
- 用户、商品和类目 ID 按字符串读取，避免丢掉开头的零。
- 行为编码分别为 1 浏览、2 收藏、3 加购、4 购买。

## 分块大小怎么调

[资源配置](configs/resources.toml)按 16 GiB 内存设置。Pandas 每次读 30 万行，Dask 启动 2 个 worker，每个用 2 个线程，内存上限设为 4 GiB。

本机第一次试读用了约 0.071 秒，前 30 万行的行为编码都有效。日志里的 21.51 MiB 只计算这张表占用的内存。跑全量时还要看进程峰值，内存紧张时可以先把 `chunk_rows` 减到 150000。

## 文件放在哪

- `data/` 下的 `raw`、`interim`、`processed`、`aggregated` 分别放原始数据、临时文件、清洗结果和聚合表。数据明细留在本地。
- 处理逻辑放在 `src/douyin_analysis/`，运行入口放在 `scripts/`，测试放在 `tests/`。
- 探索分析放在 `notebooks/`，文档放在 `docs/`，可共享的图表和统计结果放在 `results/`。

提交代码前请看[评审说明](docs/code_review.md)。
