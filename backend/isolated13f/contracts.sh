#!/bin/bash
set -euo pipefail
cd "$(dirname "$0")/.."
tag="walnut-13f-${GITHUB_RUN_ID:-local}-$$"
docker build --target contracts -t "$tag" -f isolated13f/Dockerfile .
db="$(docker run --rm --detach --network none --memory 2048m --tmpfs /var/lib/postgresql/data:rw,size=1400m --env POSTGRES_HOST_AUTH_METHOD=trust --env POSTGRES_DB=institutional_preparation_test postgres:17)"
trap 'docker stop --time 5 "$db" >/dev/null' EXIT
for i in {1..35}; do
  if docker exec "$db" pg_isready -q -h 127.0.0.1 -U postgres; then break; fi
  sleep 1
done
docker exec "$db" pg_isready -q -h 127.0.0.1 -U postgres
docker run --rm --network "container:$db" -e CI=true -e DATABASE_URL=sqlite:// -e INSTITUTIONAL_TEST_POSTGRES_URL=postgresql+psycopg://postgres@127.0.0.1:5432/institutional_preparation_test "$tag"
