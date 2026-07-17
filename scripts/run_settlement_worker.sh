#!/bin/zsh
set -eu

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
export PATH="/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin"
export PYTHONUNBUFFERED=1
if [[ -f "$ROOT/.env" ]]; then
  set -a
  source "$ROOT/.env"
  set +a
fi
source "$ROOT/scripts/proxy_env.sh"
cd "$ROOT"
exec "$ROOT/.venv/bin/python" -m polymarket_trader.settlement_worker --root "$ROOT" --interval 30
