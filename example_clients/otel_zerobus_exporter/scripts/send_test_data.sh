#!/usr/bin/env bash
# Sends one span, one log record, and three metric data points (a gauge, a sum,
# and a histogram) to the Collector's OTLP/HTTP receiver, stamped with the
# current time and the service name you pass. Needs only bash, curl, date, and od.
#
# Usage: scripts/send_test_data.sh <service-name> [otlp-http-endpoint]
#        The endpoint defaults to http://127.0.0.1:4318.
set -euo pipefail

SERVICE="${1:?usage: scripts/send_test_data.sh <service-name> [otlp-http-endpoint]}"
ENDPOINT="${2:-http://127.0.0.1:4318}"

NOW_S="$(date +%s)"
START_NS="${NOW_S}000000000"
END_NS="$((NOW_S + 1))000000000"
TRACE_ID="$(od -An -N16 -tx1 /dev/urandom | tr -d ' \n')"
SPAN_ID="$(od -An -N8 -tx1 /dev/urandom | tr -d ' \n')"
RESOURCE="{\"attributes\":[{\"key\":\"service.name\",\"value\":{\"stringValue\":\"${SERVICE}\"}}]}"
SCOPE='{"name":"send_test_data.sh","version":"0.1.0"}'

post() {
  printf '%-8s ' "$1"
  curl -sS -H 'Content-Type: application/json' --data-binary "$2" \
    -w ' HTTP %{http_code}\n' "${ENDPOINT}/v1/$1"
}

post traces "{\"resourceSpans\":[{\"resource\":${RESOURCE},\"scopeSpans\":[{\"scope\":${SCOPE},\"spans\":[{
  \"traceId\":\"${TRACE_ID}\",\"spanId\":\"${SPAN_ID}\",\"name\":\"quickstart-span\",\"kind\":2,
  \"startTimeUnixNano\":\"${START_NS}\",\"endTimeUnixNano\":\"${END_NS}\",
  \"attributes\":[{\"key\":\"http.route\",\"value\":{\"stringValue\":\"/quickstart\"}}],
  \"status\":{\"code\":1}}]}]}]}"

post logs "{\"resourceLogs\":[{\"resource\":${RESOURCE},\"scopeLogs\":[{\"scope\":${SCOPE},\"logRecords\":[{
  \"timeUnixNano\":\"${START_NS}\",\"observedTimeUnixNano\":\"${START_NS}\",
  \"severityNumber\":9,\"severityText\":\"INFO\",\"body\":{\"stringValue\":\"quickstart log record\"},
  \"traceId\":\"${TRACE_ID}\",\"spanId\":\"${SPAN_ID}\"}]}]}]}"

post metrics "{\"resourceMetrics\":[{\"resource\":${RESOURCE},\"scopeMetrics\":[{\"scope\":${SCOPE},\"metrics\":[
  {\"name\":\"quickstart.temperature\",\"unit\":\"Cel\",\"gauge\":{\"dataPoints\":[
    {\"timeUnixNano\":\"${END_NS}\",\"asDouble\":21.5}]}},
  {\"name\":\"quickstart.requests\",\"unit\":\"{requests}\",\"sum\":{\"aggregationTemporality\":2,\"isMonotonic\":true,
    \"dataPoints\":[{\"startTimeUnixNano\":\"${START_NS}\",\"timeUnixNano\":\"${END_NS}\",\"asInt\":\"7\"}]}},
  {\"name\":\"quickstart.latency\",\"unit\":\"ms\",\"histogram\":{\"aggregationTemporality\":2,
    \"dataPoints\":[{\"startTimeUnixNano\":\"${START_NS}\",\"timeUnixNano\":\"${END_NS}\",
    \"count\":\"3\",\"sum\":60,\"bucketCounts\":[\"1\",\"1\",\"1\"],\"explicitBounds\":[10,50]}]}}]}]}]}"
