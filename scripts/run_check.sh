#!/usr/bin/env bash
source "$(dirname "$0")/env.sh" || exit 1
exec python scripts/check_system.py --admin-password "$ADMIN_PASSWORD" "$@"
