# 提交和评审

从最新的 `dev` 创建 `feature/主题` 分支。一次提交只改一件事，提交信息按 Conventional Commits 写，例如 `fix: preserve leading zeros in user IDs`。

## 开 PR 前

在项目根目录运行以下命令。第一条检查格式、类型和测试，第二条检查这次改动里多余的空白字符。

```sh
sh scripts/check.sh
git diff --check dev...HEAD
```

如果导入顺序或格式检查失败，先运行 `python -m isort src scripts tests`，再运行 `python -m black src scripts tests`。项目使用 4 个空格缩进，行宽 88 个字符。

## 评审时看什么

在 Files changed 里确认没有用户明细、凭据或本机路径。改动涉及数据处理时，说明用的是测试样本、原始文件的一部分还是全量数据。

例如，改 CSV 读取逻辑时，检查 `001` 读出来是否仍是 `001`，列顺序变化时脚本能否报错。改分块大小时，注明试读行数，区分表占用的内存和进程峰值。

功能分支向 `dev` 提 PR。等 Python checks 通过、另一位评审者批准后再合并。阶段结束时，从 `dev` 向 `main` 单独提 PR，按同样的流程评审。
