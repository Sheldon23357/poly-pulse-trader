# Polymarket 开源项目调研

调研日期：2026-07-13

## 结论

最适合当前目标的不是直接 fork 某个民间交易 bot，而是用官方接口/SDK 做数据与执行适配，自己搭一个可替换策略、可插拔 broker、默认纸交易的框架。

## 看过的方向

| 项目 | 观察 | 结论 |
| --- | --- | --- |
| [Polymarket/py-clob-client](https://github.com/Polymarket/py-clob-client) | 官方 CLOB Python 客户端，生态认知最高，但 GitHub 仓库显示 archived。 | 不能作为唯一长期基座，但接口模式值得兼容。 |
| [Polymarket/python-order-utils](https://github.com/Polymarket/python-order-utils) | 官方订单签名工具，偏底层。 | 适合作为执行层参考，不适合直接变成交易框架。 |
| [aulekator/Polymarket-BTC-15-Minute-Trading-Bot](https://github.com/aulekator/Polymarket-BTC-15-Minute-Trading-Bot) | 热门，专注 BTC 15 分钟预测市场。 | 策略太垂直，适合参考风控分层，不适合做通用框架。 |
| [chainstacklabs/polymarket-alpha-bot](https://github.com/chainstacklabs/polymarket-alpha-bot) | Apache-2.0，偏 alpha/仓位管理。 | 比多数 bot 更适合参考，但仍不如从通用接口层开始干净。 |
| [casatrick/polymarket-arbitrage-bot-python](https://github.com/casatrick/polymarket-arbitrage-bot-python) | 套利主题强。 | 可参考套利想法，不适合作为基础工程。 |

## 当前框架取舍

- 数据：直接调用 Gamma API 和 CLOB `/book` endpoint。
- 策略：只依赖 `MarketSnapshot` 和 `OrderBook`，方便以后接 ML、套利或事件型策略。
- 风控：在 broker 前统一拦截订单。
- 执行：默认 `PaperBroker`，实盘用 `LiveClobBroker` 并要求三重确认。
- SDK：把 `py-clob-client-v2` 放在 optional dependency，避免纸交易用户被实盘 SDK 阻塞。

