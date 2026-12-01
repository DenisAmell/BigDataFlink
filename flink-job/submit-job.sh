#!/usr/bin/env bash
# Отправляет streaming-джобу в Flink session cluster (если она ещё не запущена).
# Параметры джобы берутся из переменных окружения (см. StarSchemaJob) или из аргументов скрипта.
set -euo pipefail

JOBMANAGER="${FLINK_JOBMANAGER:-jobmanager:8081}"
JOB_NAME="kafka-mock-data-to-postgres-star"
JAR="/opt/flink/jobs/flink-star-schema-job.jar"

echo "Waiting for Flink JobManager at ${JOBMANAGER}..."
until /opt/flink/bin/flink list -m "${JOBMANAGER}" >/dev/null 2>&1; do
  sleep 2
done

if /opt/flink/bin/flink list -r -m "${JOBMANAGER}" 2>/dev/null | grep -q "${JOB_NAME}"; then
  echo "Job '${JOB_NAME}' is already running:"
  /opt/flink/bin/flink list -r -m "${JOBMANAGER}"
  exit 0
fi

echo "Submitting ${JAR} ..."
# Клиент не читает FLINK_PROPERTIES кластера, поэтому параллелизм задаём явно.
exec /opt/flink/bin/flink run -d -m "${JOBMANAGER}" -p "${FLINK_PARALLELISM:-2}" "${JAR}" "$@"
