#!/usr/bin/env bash
source "$(dirname "$0")/env.sh" || exit 1
cd backend && python seed.py || true      # says "Already seeded" on later runs; that is fine
exec uvicorn app.main:app --port 8000
