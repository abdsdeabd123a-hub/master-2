#!/usr/bin/env bash
set -u
cd "$(dirname "$0")"
export PYTHONUNBUFFERED=1
exec python3 portrait_relay.py
