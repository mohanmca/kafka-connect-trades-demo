#!/bin/sh
set -eu

mkdir -p /opt/h2-data

java -cp /opt/h2/h2.jar org.h2.tools.Server \
  -tcp \
  -tcpAllowOthers \
  -tcpPort 1521 \
  -web \
  -webAllowOthers \
  -webPort 8082 \
  -ifNotExists \
  -baseDir /opt/h2-data &

server_pid=$!

for _ in $(seq 1 30); do
  if java -cp /opt/h2/h2.jar org.h2.tools.Shell \
    -url jdbc:h2:tcp://localhost:1521//opt/h2-data/trades \
    -user sa \
    -password '' \
    -sql 'SELECT 1' >/dev/null 2>&1; then
    break
  fi
  sleep 1
done

java -cp /opt/h2/h2.jar org.h2.tools.RunScript \
  -url jdbc:h2:tcp://localhost:1521//opt/h2-data/trades \
  -user sa \
  -password '' \
  -script /opt/h2/init.sql

wait "$server_pid"
