# Hyperliquid Perp 地址交易监控机器人

这是一个轻量级、完全免费且免服务器开机的 Hyperliquid 地址监控警报工具。通过 **GitHub Actions**，它能够每隔 30 分钟自动扫描您指定的钱包地址，并将新发生的开仓/平仓交易汇总发送至您的 Telegram 机器人。

## 📁 目录结构

* `hl_tracker_config.json` - 监控的钱包地址配置文件（您需要在此处配置监控地址）
* `hyperliquid_polling_tracker.py` - 核心逻辑 Python 脚本
* `.github/workflows/run_tracker.yml` - GitHub Actions 自动化工作流配置
* `test_tg_conn.py` - Telegram 连接一键测试脚本
* `.env` - 本地测试使用的环境变量文件（**请勿提交此文件到 GitHub 仓库**）

---

## 🛠️ GitHub 部署与配置步骤

由于您已经创建了私有仓库 `https://github.com/lala1ala/hyperliquid-perp`，请按照以下步骤配置：

### 第一步：将代码推送至您的 GitHub 仓库

如果您已经熟悉 Git 操作，可直接将当前文件夹中的所有文件提交并推送到您的 GitHub 仓库。如果没有，可以打开命令行，进入该文件夹并执行以下命令：

```bash
# 初始化 Git 并关联您的仓库
git init
git remote add origin https://github.com/lala1ala/hyperliquid-perp.git
git branch -M main

# 忽略本地 .env 文件防止泄露凭证
echo ".env" >> .gitignore

# 提交并推送到 GitHub
git add .
git commit -m "feat: init hyperliquid tracker bot"
git push -u origin main
```

---

### 第二步：配置 GitHub Repository Secrets (加密环境变量)

为了保护您的 Telegram Token 不泄露，我们需要在 GitHub 后台配置 Secrets：

1. 打开您的 GitHub 仓库页面：[lala1ala/hyperliquid-perp](https://github.com/lala1ala/hyperliquid-perp)
2. 点击页面右上角的 **Settings** (设置)。
3. 在左侧菜单栏中，依次点击 **Secrets and variables** -> **Actions**。
4. 点击右上角的 **New repository secret** (新建仓库密钥)。
5. 分别添加以下两个密钥：
   * **密钥名称**：`TELEGRAM_BOT_TOKEN`
     * **密钥内容**：`你的机器人Token`（在 [@BotFather](https://t.me/BotFather) 用 `/token` 获取，切勿把真实 Token 写进仓库）
   * **密钥名称**：`TELEGRAM_CHAT_ID`
     * **密钥内容**：`你的Chat ID`（给 [@userinfobot](https://t.me/userinfobot) 发消息获取）

---

### 第三步：开启 GitHub Actions 读写权限 (至关重要)

因为机器人需要更新并保存 `seen_trades.json` 文件（防止下次运行重复推送旧交易），所以必须授予 GitHub Actions 写入权限：

1. 同样在仓库的 **Settings** (设置) 页面中。
2. 在左侧菜单栏，点击 **Actions** 下方的 **General**。
3. 滚动到页面最底部，找到 **Workflow permissions** (工作流权限)。
4. 将默认的 "Read repository contents and packages permissions" 改为 **"Read and write permissions"**。
5. 点击 **Save** (保存)。

---

## 🚀 首次测试与运行

1. 在 Telegram 中搜索 `@hyperperpbbot`，并点击底部的 **【Start】（开始）** 按钮激活机器人（您之前报错 `chat not found` 就是因为未点击开始）。
2. 打开您的 GitHub 仓库，点击顶部的 **Actions** 标签页。
3. 在左侧列表点击 **Hyperliquid Wallet Tracker**。
4. 点击右侧的 **Run workflow** 下拉菜单，然后点击绿色的 **Run workflow** 按钮手动触发一次执行。
5. 约 1 分钟后，您的 Telegram 将收到一条 `🤖 Hyperliquid 监控机器人初始化成功！` 的消息，表示已全部配置成功！
6. 此后，GitHub 就会每 30 分钟为您自动扫描一次并汇总推送。

---

## ✏️ 以后如何添加或删除监控地址？

只需在本地或直接在 GitHub 网站上编辑 `hl_tracker_config.json` 文件，更新 `monitored_addresses` 地址列表即可。格式如下：

```json
{
  "monitored_addresses": [
    {
      "address": "0x第一人地址",
      "label": "聪明钱A"
    },
    {
      "address": "0x第二人地址",
      "label": "巨鲸B"
    }
  ]
}
```
保存并提交（Commit）修改后，机器人下一次运行就会自动加载新配置。

---

## ⚠️ 限流与退避（2026-12-24 起）

2026-12-24 出现过一次「⚠️ 获取警告：API 错误 / 持仓快照错误：Status 429: null / 429 Client Error: Too Many Requests」，整批钱包都失败。

**原因**：Hyperliquid 对 REST 的限流是**按 IP 的聚合 weight，1200/分钟**（`userFillsByTime` 一次 20 权重，另加每 20 条成交 +1；`clearinghouseState` 只有 2）。脚本每轮要为每个地址发 2 个请求，25 个地址 ≈ 51 次 `/info` ≈ 550–600+ 权重；原来 3 个线程无节流并发打完，几秒内就突发 600+ 权重，而 429 之后也只是「3 次 × 固定睡 2 秒」，三次全落在同一个限流窗口里。GitHub Actions 的出口 IP 是共享的，别的任务也在消耗同一份 1200/分钟的额度，所以更容易撞 429。

**已改**（`hyperliquid_polling_tracker.py` 里的 `hl_info_post` / `_HLRateLimiter`）：
- 所有 `/info` 请求共享一个全局限速器：相邻两次发起至少间隔 `HL_MIN_INTERVAL = 2.0` 秒（一轮 51 次 ≈ 100 秒）；
- 429 时优先读 `Retry-After`，没有就指数退避 4→8→16→32→60 秒（+随机抖动），并且**全局冷却**——其它线程一起等，不再继续撞；
- 5xx / 网络异常同样指数退避；其它 4xx 不重试；单个请求最多 8 次尝试；
- 整轮有 14 分钟时间预算（`HL_RUN_BUDGET_SECONDS`），超时带着错误报告收尾，不会被 20 分钟的 SIGALRM 硬杀；
- 工作流加了 `concurrency`，上一轮没跑完时下一轮排队，不再叠着跑。

改这块代码后请先跑 `python test_rate_limit.py`（不联网，工作流里每轮也会自动先跑）。

