#!/usr/bin/env bash
# Runs the driver's integration tests against a real Hadoop and Hive cluster built from docker-hadoop's published
# images (https://github.com/timveil/docker-hadoop). Needs only Docker: Maven runs in a container on the cluster's
# network. KEEP_UP=1 leaves the cluster running afterwards. Kerberos and NOSASL tests need servers this cluster
# doesn't have, so they are left out.
set -euo pipefail

DOCKER_HADOOP_TAG=${DOCKER_HADOOP_TAG:-v2026.12.1}
TESTS=${TESTS:-'!*Kerberos*,!BinaryNoSaslTest'}

here=$(cd "$(dirname "$0")" && pwd)
repo=$(dirname "$here")
# one checkout per tag, so changing DOCKER_HADOOP_TAG never reuses another release's compose file
work="$repo/target/test-cluster/$DOCKER_HADOOP_TAG"
project=hive-jdbc-driver-tests

compose() {
  TAG="$DOCKER_HADOOP_TAG" docker compose -p "$project" --project-directory "$work" \
    -f "$work/compose.yml" -f "$here/compose.override.yml" "$@"
}

beeline() {
  compose exec -T -e HADOOP_CLIENT_OPTS=-Dorg.jline.terminal.provider=dumb hiveserver2 \
    beeline -u jdbc:hive2://localhost:10000/default --silent=true --showHeader=false --outputformat=tsv2 "$@" < /dev/null
}

cleanup() {
  local status=$?
  if (( status != 0 )); then
    compose ps -a || true
    compose logs --tail=80 hiveserver2 zookeeper || true
  fi
  [[ -n ${KEEP_UP:-} ]] || compose down -v --remove-orphans
  exit "$status"
}

if [[ ! -f "$work/compose.yml" ]]; then
  mkdir -p "$work"
  curl -fsSL "https://codeload.github.com/timveil/docker-hadoop/tar.gz/refs/tags/$DOCKER_HADOOP_TAG" \
    | tar -xz -C "$work" --strip-components=1
fi

trap cleanup EXIT

printf '== starting docker-hadoop %s\n' "$DOCKER_HADOOP_TAG"
compose pull --quiet
compose up -d --wait --wait-timeout 600

printf '== loading the test tables into the tests database\n'
beeline -e "CREATE DATABASE IF NOT EXISTS tests" > /dev/null
for sql in "$work"/images/hive/test-data/*.sql; do
  name=$(basename "$sql" .sql)
  table=${name//-/_}
  compose exec -T hiveserver2 bash -c "hdfs dfs -mkdir -p /tmp/$table && hdfs dfs -put -f /opt/test-data/$name.csv /tmp/$table/"
  beeline -e "USE tests; $(cat "$sql")" > /dev/null
  printf '%s: %s rows\n' "$table" "$(beeline -e "SELECT count(*) FROM tests.$table" | tr -d '[:space:]')"
done

printf '== running tests: %s\n' "$TESTS"
docker run --rm --network "${project}_default" \
  -v "$repo":/src -v "${MAVEN_CACHE_VOLUME:-hive-jdbc-driver-m2}":/root/.m2 -w /src \
  maven:3-eclipse-temurin-21 \
  mvn -B -Dtest.host=hiveserver2 -Dtest="$TESTS" -Dsurefire.failIfNoSpecifiedTests=false verify
