#!/bin/sh
cd "$(dirname "$0")"
export PYTHONDONTWRITEBYTECODE=1 PYTHONPATH="$PWD/core:$PWD/target217:$PWD/tests"
exec python3 pool_browser.py
