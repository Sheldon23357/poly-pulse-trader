# Security Policy

## Secrets

Never commit wallet private keys, CLOB API credentials, builder credentials, `.env`,
SQLite databases, runtime logs, screenshots with balances, or exported trading history.

Use `.env.example` as the public template and keep real values in a local `.env`.

## Live Trading Safety

Live trading is intentionally gated by explicit environment variables. Do not remove
those gates in public forks unless you fully understand the risk.

## Geographic Restrictions

Users are responsible for complying with Polymarket terms, geographic restrictions,
and local law. This project must not be used to bypass geoblocking with VPNs,
proxies, or other routing tricks.

## Reporting Issues

If you find a vulnerability, please open a private security advisory or contact the
maintainer privately. Do not publish secrets or exploit details in a public issue.
