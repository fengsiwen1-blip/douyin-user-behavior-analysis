# 抖音商城用户行为数据分析

## 第一阶段 · 任务 1

本项目分析商城浏览、收藏、加购和购买记录。当前已搭建本地环境，尚未清洗全量数据。

## 在本机复查

从项目根目录运行以下命令。新克隆的仓库需先用 Python 3.13 执行
`python3 -m venv .venv`，激活后执行 `python -m pip install -r requirements.txt`。

```sh
source .venv/bin/activate
sh scripts/check.sh
PYTHONPATH=src python scripts/check_environment.py
```

第一条检查脚本使用合成测试数据。第二条需要本地文件 data/raw/user_behavior.csv。
压缩包中仅提取同名 CSV，忽略 __MACOSX。原始文件、环境和日志均不提交。

## 目录与数据约定

- data 下的 raw、interim、processed、aggregated 分别保存原始、临时、标准化和聚合数据。
- src/douyin_analysis 按加载、清洗、校验、预处理、聚合及特征工程划分模块。
- configs 保存资源参数，scripts 保存运行入口，tests 保存单元测试和集成测试。
- docs 存放论文笔记、数据字典及处理报告。results 存放可共享图表、统计和质量报告。
- notebooks 用于探索，logs 存放本地运行记录。中间表的生成代码、版本、统计及授权存储位置随仓库记录。

原始列依次为 time、user_id、item_id、item_category、behavior_type。
后续将 time 按 %Y-%m-%d %H 解析并改名为 timestamp，将 item_category 改名为 category_id。
标识符保留为字符串。行为编码 1 至 4 依次为浏览、收藏、加购、购买。

## 本机资源与验证

16 GiB 内存、10 个逻辑核心。configs/resources.toml 控制分块和调度。
每块 300000 行，两个 Dask 进程各用两个线程，每进程内存目标 4 GiB，
给主进程和系统预留余量。仅在回环地址运行。若内存吃紧，先将块大小减半。

首块实测 5 列，读取约 0.071 秒，Arrow 字符串表占用 21.51 MiB。
两个工作进程完成行为编码统计，300000 条均在允许范围内。
这次测试不衡量全量吞吐、峰值内存或全量质量。

## 协作与验收

从 dev 建立 feature/主题 分支，完成单一功能后按 Conventional Commits 提交，
例如 feat: add CSV reader、fix: validate timestamps、docs: describe schema。
提交前运行 sh scripts/check.sh。使用 4 空格、88 字符行宽、类型标注和文档字符串。
格式修复依次执行 python -m isort src scripts tests 和 python -m black src scripts tests。

功能分支经评审和检查后合入 dev，阶段验收后再从 dev 合入 main。
GitHub Actions 配置位于 .github/workflows/checks.yml，远程仓库启用后运行。
发布前核对提交身份和数据权限，禁止上传未获授权的明细。
