#!/usr/bin/env bash
# Loads .env and builds DATABASE_URL. Use:  source scripts/env.sh   (Ubuntu terminal, project folder)
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
[ -f "$ROOT/.env" ] || { echo "Missing .env: run  cp .env.example .env  and edit it"; return 1; }
set -a; . "$ROOT/.env"; set +a
if [ -z "$JWT_SECRET" ]; then
  export JWT_SECRET=$(python3 -c "import secrets;print(secrets.token_hex(32))")
  sed -i "s|^JWT_SECRET=.*|JWT_SECRET=$JWT_SECRET|" "$ROOT/.env"
fi
export DATABASE_URL="postgresql+psycopg://kidsmart:${POSTGRES_PASSWORD}@localhost:5433/kidsmart"
[ -d "$HOME/kidsmart-venv" ] && source "$HOME/kidsmart-venv/bin/activate"
cd "$ROOT"
