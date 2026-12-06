#!/usr/bin/env bash
# Runs scenarios A and E against the deployed stack and checks the result in
# Jaeger, the Notification Service logs and the DLQ topic (design section 10).
# Meant for the EC2 instance after deploy/setup-ec2.sh, but works on any host
# running the compose "app" profile.
#
#   bash deploy/verify-ec2.sh          (needs docker access: docker group or sudo)
#
# Environment: ORDER_SERVICE_URL (http://localhost:5000),
#              JAEGER_QUERY_URL (http://localhost:16686)
# Exit code 0 when every check passes.

set -Euo pipefail

ORDER_SERVICE_URL="${ORDER_SERVICE_URL:-http://localhost:5000}"
JAEGER_QUERY_URL="${JAEGER_QUERY_URL:-http://localhost:16686}"
cd "$(dirname "$0")/.." || exit 1
compose=(docker compose -f infra/docker-compose.yml --profile app)

failures=0
check() { # label condition-result
  if [[ $2 == true ]]; then printf 'PASS  %s\n' "$1"; else printf 'FAIL  %s\n' "$1"; failures=$((failures + 1)); fi
}

post_order() { # body -> trace_id
  curl -fsS -X POST "$ORDER_SERVICE_URL/orders" -H 'Content-Type: application/json' -d "$1" | jq -r .trace_id
}

fetch_trace() { # trace_id expected_spans -> OTLP JSON (waits for the batch exporter)
  local body
  for _ in $(seq 1 20); do
    body=$(curl -fsS "$JAEGER_QUERY_URL/api/v3/traces/$1" 2>/dev/null || true)
    if [[ -n $body ]] && [[ $(jq '[.result.resourceSpans[].scopeSpans[].spans[]] | length' <<<"$body") -ge $2 ]]; then
      echo "$body"
      return
    fi
    sleep 1
  done
  echo "${body:-{\}}"
}

# Flattens a trace to: name kind service status parentName exceptionEvents
# shellcheck disable=SC2016  # jq program, not shell expansion
span_table='
  [.result.resourceSpans[]
   | (.resource.attributes[] | select(.key=="service.name") | .value.stringValue) as $svc
   | .scopeSpans[].spans[] | . + {svc: $svc}] as $spans
  | ($spans | map({key: .spanId, value: .name}) | from_entries) as $names
  | $spans | sort_by(.startTimeUnixNano)[]
  | [.name,
     ({"2":"SERVER","4":"PRODUCER","5":"CONSUMER"}[(.kind|tostring)] // (.kind|tostring)),
     .svc,
     (if .status.code == 2 then "ERROR" else "UNSET" end),
     ($names[.parentSpanId // ""] // "-"),
     ([.events[]? | select(.name=="exception")] | length)]
  | @tsv'

has_span() { # json name kind service parentName [status]
  jq -e --arg n "$2" --arg k "$3" --arg s "$4" --arg p "$5" --arg st "${6:-}" '
    [.result.resourceSpans[]
     | (.resource.attributes[] | select(.key=="service.name") | .value.stringValue) as $svc
     | .scopeSpans[].spans[] | . + {svc: $svc}] as $spans
    | ($spans | map({key: .spanId, value: .name}) | from_entries) as $names
    | any($spans[];
        .name == $n and ({"2":"SERVER","4":"PRODUCER","5":"CONSUMER"}[(.kind|tostring)]) == $k
        and .svc == $s and ($names[.parentSpanId // ""] // "-") == $p
        and ($st == "" or (if $st == "ERROR" then .status.code == 2 else .status.code != 2 end)))' \
    <<<"$1" >/dev/null && echo true || echo false
}

echo "== Sending orders to $ORDER_SERVICE_URL"
tag=$(date -u +%H%M%S)
trace_a=$(post_order "{\"order_id\":\"ORD-A-$tag\",\"item\":\"Buku Diktat Scalable\",\"amount\":150000}")
trace_e1=$(post_order "{\"order_id\":\"ORD-E1-$tag\",\"item\":\"Buku Diktat Scalable\",\"amount\":-1}")
trace_e2=$(post_order "{\"order_id\":\"ORD-E2-$tag\",\"amount\":50000}")
printf 'A  (valid)          trace_id=%s\nE1 (amount -1)     trace_id=%s\nE2 (without item)  trace_id=%s\n' \
  "$trace_a" "$trace_e1" "$trace_e2"

echo
echo "== Scenario A: $JAEGER_QUERY_URL/trace/$trace_a"
json_a=$(fetch_trace "$trace_a" 3)
jq -r "$span_table" <<<"$json_a" | column -t -s $'\t' -N SPAN,KIND,SERVICE,STATUS,PARENT,EXCEPTIONS
check "A: exactly 3 spans" "$(jq '[.result.resourceSpans[].scopeSpans[].spans[]] | length == 3' <<<"$json_a")"
check "A: POST /orders is the SERVER root" "$(has_span "$json_a" 'POST /orders' SERVER order-service -)"
check "A: publish_order_created is a child of POST /orders" \
  "$(has_span "$json_a" publish_order_created PRODUCER order-service 'POST /orders')"
check "A: process_notification is a child of publish_order_created" \
  "$(has_span "$json_a" process_notification CONSUMER notification-service publish_order_created UNSET)"

for trace_e in "$trace_e1" "$trace_e2"; do
  echo
  echo "== Scenario E: $JAEGER_QUERY_URL/trace/$trace_e"
  json_e=$(fetch_trace "$trace_e" 4)
  jq -r "$span_table" <<<"$json_e" | column -t -s $'\t' -N SPAN,KIND,SERVICE,STATUS,PARENT,EXCEPTIONS
  check "E: process_notification is ERROR" \
    "$(has_span "$json_e" process_notification CONSUMER notification-service publish_order_created ERROR)"
  check "E: process_notification has an exception event" "$(jq '
    [.result.resourceSpans[].scopeSpans[].spans[] | select(.name=="process_notification")
     | .events[]? | select(.name=="exception")] | length > 0' <<<"$json_e")"
  check "E: publish_order_dlq is a child of process_notification" \
    "$(has_span "$json_e" publish_order_dlq PRODUCER notification-service process_notification)"
done

echo
echo "== Notification Service logs (trace_id correlation)"
logs=$("${compose[@]}" logs --no-log-prefix notification-service 2>/dev/null | grep '^{' || true)
for trace in "$trace_a" "$trace_e1" "$trace_e2"; do
  jq -c --arg t "$trace" 'select(.trace_id == $t) | {level, trace_id, span_id, order_id, err: .err.message, msg}' \
    <<<"$logs"
done
check "G: log trace_id of A equals the Jaeger trace ID" \
  "$(jq -s --arg t "$trace_a" 'any(.[]; .trace_id == $t and .msg == "Notification processed successfully")' <<<"$logs")"
check "E: error logs carry the Jaeger trace IDs" \
  "$(jq -s --arg a "$trace_e1" --arg b "$trace_e2" '
    [.[] | select(.level == "error" and (.trace_id == $a or .trace_id == $b))] | length == 2' <<<"$logs")"

echo
echo "== DLQ (orders.created.dlq) records of this run"
dlq=$("${compose[@]}" exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic orders.created.dlq --from-beginning --timeout-ms 8000 \
  --property print.headers=true --property print.key=true --property print.offset=true 2>/dev/null |
  grep -E "$trace_e1|$trace_e2" || true)
echo "${dlq:-(none)}"
check "E: both failed orders are in the DLQ with traceparent and x-error-* headers" \
  "$( [[ $(grep -c 'x-error-type:ValidationError' <<<"$dlq") -eq 2 ]] && echo true || echo false)"

echo
if ((failures == 0)); then echo "All checks passed."; else echo "$failures check(s) failed."; fi
exit $((failures > 0))
