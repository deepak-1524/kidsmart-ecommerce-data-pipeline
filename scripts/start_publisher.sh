#!/usr/bin/env bash
source "$(dirname "$0")/env.sh" || exit 1
exec python consumer/publisher.py
