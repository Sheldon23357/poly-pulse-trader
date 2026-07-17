#!/bin/zsh

# Optional network proxy for Polymarket/Binance API access.
# Set DASHBOARD_USE_PROXY=1 and override DASHBOARD_PROXY_URL if needed.
if [[ "${DASHBOARD_USE_PROXY:-0}" != "1" ]]; then
  return 0 2>/dev/null || exit 0
fi

export DASHBOARD_PROXY_URL="${DASHBOARD_PROXY_URL:-http://127.0.0.1:7890}"
export HTTP_PROXY="${HTTP_PROXY:-$DASHBOARD_PROXY_URL}"
export HTTPS_PROXY="${HTTPS_PROXY:-$DASHBOARD_PROXY_URL}"
export ALL_PROXY="${ALL_PROXY:-$DASHBOARD_PROXY_URL}"
export http_proxy="${http_proxy:-$HTTP_PROXY}"
export https_proxy="${https_proxy:-$HTTPS_PROXY}"
export all_proxy="${all_proxy:-$ALL_PROXY}"
export NO_PROXY="${NO_PROXY:-127.0.0.1,localhost,::1}"
export no_proxy="${no_proxy:-$NO_PROXY}"
