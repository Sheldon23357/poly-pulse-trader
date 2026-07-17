# Dashboard

React/Vinext dashboard for the local Polymarket trading bridge.

## Local Development

Start the Python bridge from the repository root:

```bash
scripts/run_dashboard_bridge.sh
```

Then start the dashboard:

```bash
cd dashboard
npm install
npm run dev
```

Open `http://127.0.0.1:3000`.

The dashboard proxies `/api/live/*` requests to the bridge URL. By default it
uses `http://127.0.0.1:8790`; override it with `LIVE_BRIDGE_URL` if needed.

## Pages

- `/` - live trading dashboard, market cards, order logs, round summaries.
- `/prices` - Binance vs Chainlink price comparison chart.

## Build

```bash
npm run build
```

Generated output under `dist/`, Wrangler state, and local logs are ignored by
Git.
