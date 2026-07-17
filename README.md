# Poly Pulse Trader

Poly Pulse Trader 是一个本地运行的 Polymarket 研究与自动交易框架，重点观察 BTC、ETH、SOL、XRP 的短周期加密货币 Up/Down 市场。它包含 Python 数据/执行桥、React 仪表盘、纸面交易、实盘下单开关、结算回填、行情健康度监控，以及用于策略复盘的本地 SQLite 日志。

> 风险提示：这不是投资建议，也不是稳赚策略。预测市场和加密货币价格都可能剧烈波动。实盘交易会造成真实资金损失，请先长期纸面测试，并遵守 Polymarket 的服务条款和所在地法律法规。

## Screenshots

以下截图使用 demo data 生成，不包含真实账户余额、订单、钱包地址或私钥信息。

![Dashboard overview](docs/assets/dashboard-overview.png)

![Binance and Chainlink price comparison](docs/assets/price-comparison.png)

![Mobile dashboard](docs/assets/mobile-dashboard.png)

## 功能概览

- 四个加密资产的 5 分钟 Up/Down 市场监控：BTC、ETH、SOL、XRP。
- Polymarket CLOB 盘口、Binance 现货价格、Chainlink/结算相关价格的本地采集与对比。
- SSE 实时仪表盘，显示行情卡片、连接健康度、订单日志、轮次结果和收益曲线。
- 纸面交易与实盘交易共用一套策略信号，实盘需要显式环境变量解锁。
- 自动/手动下单入口，支持 FAK/GTC 等执行方式的策略实验。
- 本地 SQLite 记录 ticks、信号、订单、结算、模拟收益，便于复盘和调参。
- 独立 settlement worker，用线上结果回填真实订单的结算状态。

## 项目结构

```text
.
├── src/polymarket_trader/      # 可复用 Python 包：客户端、策略、风控、执行器
├── scripts/                    # 本地仪表盘桥接、回填、日志分析和启动脚本
├── dashboard/                  # React/Vinext 仪表盘
├── tests/                      # Python 单元测试
├── docs/                       # 研究笔记和标签策略说明
├── config.example.yaml         # CLI 策略框架示例配置
└── .env.example                # 环境变量模板，不包含真实密钥
```

本地运行数据、日志和交易历史默认写入 `.runtime/`，该目录不应提交到 Git。

## 快速开始

### 1. Python 环境

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev,live]"
cp .env.example .env
```

编辑 `.env`。如果只做纸面测试，可以保持私钥和实盘开关为空。

### 2. 启动后端桥接服务

```bash
scripts/run_dashboard_bridge.sh
```

默认监听：

```text
http://127.0.0.1:8790
```

健康检查：

```bash
curl http://127.0.0.1:8790/health
```

### 3. 启动前端仪表盘

```bash
cd dashboard
npm install
npm run dev
```

打开：

```text
http://127.0.0.1:3000
```

价格对比页：

```text
http://127.0.0.1:3000/prices
```

## 实盘交易开关

实盘默认关闭。需要同时配置钱包和显式解锁变量，例如：

```bash
POLYMARKET_PRIVATE_KEY=
POLYMARKET_FUNDER_ADDRESS=
POLYMARKET_SIGNATURE_TYPE=2
POLYMARKET_ENABLE_LIVE=YES_I_UNDERSTAND
DASHBOARD_LIVE_TRADING=YES_I_UNDERSTAND
```

自动赎回和复制/自动策略也有独立解锁变量，详见 `.env.example`。

请不要把 `.env`、`.runtime/`、日志、数据库、交易截图或个人研究导出提交到公开仓库。

## 代理与网络

默认不启用代理。确实需要本地代理时设置：

```bash
DASHBOARD_USE_PROXY=1
DASHBOARD_PROXY_URL=http://127.0.0.1:7890
```

不要使用 VPN、代理或其他方式规避 Polymarket 地理限制。开新仓前应以官方 `https://polymarket.com/api/geoblock` 返回结果为准。

## CLI 框架

项目仍保留一个通用策略 CLI：

```bash
polymarket-trader discover --limit 10 --search "bitcoin"
polymarket-trader quote <token_id>
polymarket-trader run --config config.example.yaml --cycles 3 --interval 10
```

`config.example.yaml` 默认是 paper 模式。

## 测试

```bash
pytest
cd dashboard && npm run build
```

重新生成 README 截图：

```bash
node scripts/capture_readme_screenshots.mjs
```

## 开源前检查

发布前请阅读 [OPEN_SOURCE_CHECKLIST.md](OPEN_SOURCE_CHECKLIST.md)。如果当前 `.env` 里的私钥曾经被复制到任何公开位置，建议直接更换钱包私钥/API 凭据。

## 许可证

默认提供 MIT 许可证草案，发布前请确认版权名和许可证选择符合你的预期。
