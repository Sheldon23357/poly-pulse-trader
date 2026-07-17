#!/bin/zsh
set -eu

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
export PATH="/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin"
export WRANGLER_LOG_PATH="$ROOT/dashboard/.wrangler/wrangler.log"
if [[ -f "$ROOT/.env" ]]; then
  set -a
  source "$ROOT/.env"
  set +a
fi
source "$ROOT/scripts/proxy_env.sh"
cd "$ROOT"
exec npm --prefix dashboard run dev
