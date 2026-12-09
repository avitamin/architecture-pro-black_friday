#!/usr/bin/env bash
set -eEuo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."
export LC_ALL=C
trap 'echo "Проверка кеша не пройдена (строка $LINENO). Проверьте docker compose logs." >&2' ERR

BASE_URL="http://localhost:${API_PORT:-8080}"
KEY=$(docker compose exec -T gateway python -B -c 'from cache_keys import users_cache_key; print(users_cache_key("helloDoc"))')
docker compose exec -T redis redis-cli DEL "$KEY" >/dev/null

for request in {0..10}; do
  result=$(curl --fail --silent --show-error --max-time 35 --output /dev/null \
    --write-out '%{http_code} %{time_total}' "$BASE_URL/helloDoc/users")
  read -r code seconds <<< "$result"
  if [ "$code" != 200 ]; then
    echo "Запрос $request: ожидался HTTP 200, получен $code" >&2
    exit 1
  fi
  awk -v n="$request" -v seconds="$seconds" 'BEGIN {
    printf "%s: HTTP 200, %.3f ms\n", n == 0 ? "Первый запрос" : "Повтор " n, seconds * 1000;
    if (n > 0 && seconds >= 0.100) exit 1;
  }'
done
