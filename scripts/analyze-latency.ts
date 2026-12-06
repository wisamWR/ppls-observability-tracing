// Latency analysis from the Jaeger v2 query API (design section 9).
//
//   npm run analyze-latency -- <B|C|D|F>
//
// 1. Reads results/<scenario>/run.json (written by load-test.ts) for the time
//    window of the scenario.
// 2. Fetches the order-service traces started in that window from
//    GET /api/v3/traces (OTLP JSON; each trace is returned with the spans of
//    every service).
// 3. Keeps complete traces only, i.e. with
//      R = POST /orders (SERVER), P = publish_order_created (PRODUCER),
//      C = process_notification (CONSUMER, child of P).
// 4. Computes per trace:
//      http_ms         R.end - R.start
//      publish_ms      P.end - P.start
//      queue_delay_ms  C.start - P.end
//      processing_ms   C.end - C.start
//      end_to_end_ms   C.end - R.start
//    plus app_queue_delay_ms (attribute set by the consumer: processing start
//    minus the record's CreateTime) as a cross-check.
// 5. Nearest-rank P50/P95/P99, min, max and mean per metric.
// 6. Writes results/<scenario>/latency.csv and summary.json.
//
// If a message was read more than once (DLQ unavailable), the last
// process_notification attempt is used, since that is the one that completed.

import { readFileSync, writeFileSync } from "node:fs";
import { loadScriptsConfig } from "@ppls/shared";
import { parseScenario, resultPath, stats, toCsv, type RunInfo, type Stats } from "./scenarios.js";

const WINDOW_MARGIN_MS = 2_000;
const POLL_INTERVAL_MS = 3_000;
const POLL_ATTEMPTS = 20;

const SPAN_KIND_SERVER = 2;
const SPAN_KIND_PRODUCER = 4;
const SPAN_KIND_CONSUMER = 5;
const STATUS_CODE_ERROR = 2;

const scenario = parseScenario(process.argv[2]);
const config = loadScriptsConfig();

// --- OTLP JSON (subset) ---------------------------------------------------------

interface OtlpAttribute {
  key: string;
  value: { stringValue?: string; intValue?: string | number; doubleValue?: number; boolValue?: boolean };
}
interface OtlpSpan {
  traceId: string;
  spanId: string;
  parentSpanId?: string;
  name: string;
  kind: number;
  startTimeUnixNano: string;
  endTimeUnixNano: string;
  attributes?: OtlpAttribute[];
  status?: { code?: number; message?: string };
}
interface OtlpTraces {
  result?: { resourceSpans?: { scopeSpans?: { spans?: OtlpSpan[] }[] }[] };
}

function attr(span: OtlpSpan, key: string): string | number | boolean | undefined {
  const value = span.attributes?.find((a) => a.key === key)?.value;
  if (!value) return undefined;
  if (value.intValue !== undefined) return Number(value.intValue);
  return value.stringValue ?? value.doubleValue ?? value.boolValue;
}

const nanos = (value: string) => BigInt(value);
const ms = (from: string, to: string) => Number(nanos(to) - nanos(from)) / 1e6;

/** The v3 API may stream several JSON objects; parse them all. */
function parseChunks(text: string): OtlpTraces[] {
  try {
    return [JSON.parse(text) as OtlpTraces];
  } catch {
    return text
      .split(/\n(?=\{)/)
      .map((chunk) => chunk.trim())
      .filter((chunk) => chunk.length > 0)
      .map((chunk) => JSON.parse(chunk) as OtlpTraces);
  }
}

async function fetchSpans(startMin: Date, startMax: Date, depth: number): Promise<OtlpSpan[]> {
  const params = new URLSearchParams({
    "query.service_name": "order-service",
    "query.operation_name": "POST /orders",
    "query.start_time_min": startMin.toISOString(),
    "query.start_time_max": startMax.toISOString(),
    "query.search_depth": String(depth),
  });
  const res = await fetch(`${config.jaegerQueryUrl}/api/v3/traces?${params}`);
  // Jaeger answers 404 when no trace matches.
  if (res.status === 404) return [];
  if (!res.ok) throw new Error(`Jaeger query failed: HTTP ${res.status} ${await res.text()}`);
  return parseChunks(await res.text()).flatMap(
    (body) => body.result?.resourceSpans?.flatMap((r) => r.scopeSpans ?? []).flatMap((s) => s.spans ?? []) ?? [],
  );
}

// --- Per-trace metrics ------------------------------------------------------------

interface TraceRow {
  traceId: string;
  orderId: string | undefined;
  status: "ok" | "error";
  errorType: string | undefined;
  consumerAttempts: number;
  dlqSpans: number;
  partition: string | undefined;
  httpMs: number;
  publishMs: number;
  queueDelayMs: number;
  processingMs: number;
  endToEndMs: number;
  appQueueDelayMs: number | undefined;
}

function analyseTrace(traceId: string, spans: OtlpSpan[]): TraceRow | undefined {
  const r = spans.find((s) => s.name === "POST /orders" && s.kind === SPAN_KIND_SERVER);
  const p = spans.find((s) => s.name === "publish_order_created" && s.kind === SPAN_KIND_PRODUCER);
  if (!r || !p) return undefined;
  const consumers = spans
    .filter((s) => s.name === "process_notification" && s.kind === SPAN_KIND_CONSUMER && s.parentSpanId === p.spanId)
    .sort((a, b) => (nanos(a.endTimeUnixNano) < nanos(b.endTimeUnixNano) ? -1 : 1));
  const c = consumers.at(-1);
  if (!c) return undefined;

  const failed = c.status?.code === STATUS_CODE_ERROR;
  const queueDelay = attr(c, "app.queue_delay_ms");
  return {
    traceId,
    orderId: attr(r, "order.id") as string | undefined,
    status: failed ? "error" : "ok",
    errorType: failed ? (attr(c, "error.type") as string | undefined) : undefined,
    consumerAttempts: consumers.length,
    dlqSpans: spans.filter((s) => s.name === "publish_order_dlq").length,
    partition: attr(p, "messaging.destination.partition.id") as string | undefined,
    httpMs: ms(r.startTimeUnixNano, r.endTimeUnixNano),
    publishMs: ms(p.startTimeUnixNano, p.endTimeUnixNano),
    queueDelayMs: ms(p.endTimeUnixNano, c.startTimeUnixNano),
    processingMs: ms(c.startTimeUnixNano, c.endTimeUnixNano),
    endToEndMs: ms(r.startTimeUnixNano, c.endTimeUnixNano),
    appQueueDelayMs: typeof queueDelay === "number" ? queueDelay : undefined,
  };
}

// --- Main -----------------------------------------------------------------------

async function main(): Promise<void> {
  const run = JSON.parse(readFileSync(resultPath(scenario.id, "run.json"), "utf8")) as RunInfo;
  const requestTraceIds = new Set(
    readFileSync(resultPath(scenario.id, "requests.csv"), "utf8")
      .trim()
      .split("\n")
      .slice(1)
      .map((line) => line.split(",")[5])
      .filter((id): id is string => id !== undefined && id.length === 32),
  );

  const windowStart = new Date(new Date(run.started_at).getTime() - WINDOW_MARGIN_MS);
  const windowEnd = new Date(new Date(run.finished_sending_at).getTime() + WINDOW_MARGIN_MS);
  const depth = Math.max(1000, run.http.sent * 2);

  // Spans are exported in batches, so poll until every accepted request has a
  // complete trace or the count stops changing.
  let byTrace = new Map<string, OtlpSpan[]>();
  let rows: TraceRow[] = [];
  let previousComplete = -1;
  for (let attempt = 1; attempt <= POLL_ATTEMPTS; attempt++) {
    const spans = await fetchSpans(windowStart, windowEnd, depth);
    byTrace = new Map();
    for (const span of spans) {
      const id = span.traceId.toLowerCase();
      byTrace.set(id, [...(byTrace.get(id) ?? []), span]);
    }
    rows = [...byTrace].flatMap(([id, traceSpans]) => analyseTrace(id, traceSpans) ?? []);
    console.error(`attempt ${attempt}: ${byTrace.size} traces in window, ${rows.length} complete`);
    if (rows.length >= run.http.accepted || rows.length === previousComplete) break;
    previousComplete = rows.length;
    await new Promise((resolve) => setTimeout(resolve, POLL_INTERVAL_MS));
  }
  rows.sort((a, b) => (a.orderId ?? "").localeCompare(b.orderId ?? ""));

  const completeIds = new Set(rows.map((row) => row.traceId));
  const incomplete = [...byTrace.keys()].filter((id) => !completeIds.has(id));
  const errorRows = rows.filter((row) => row.status === "error");
  const errorsByType: Record<string, number> = {};
  for (const row of errorRows) errorsByType[row.errorType ?? "unknown"] = (errorsByType[row.errorType ?? "unknown"] ?? 0) + 1;

  const metric = (pick: (row: TraceRow) => number | undefined, subset = rows): Stats | null =>
    stats(subset.map(pick).filter((value): value is number => value !== undefined));
  const metricsOf = (subset: TraceRow[]) => ({
    http_ms: metric((row) => row.httpMs, subset),
    publish_ms: metric((row) => row.publishMs, subset),
    queue_delay_ms: metric((row) => row.queueDelayMs, subset),
    processing_ms: metric((row) => row.processingMs, subset),
    end_to_end_ms: metric((row) => row.endToEndMs, subset),
    app_queue_delay_ms: metric((row) => row.appQueueDelayMs, subset),
  });

  const summary = {
    scenario: run.scenario,
    description: run.description,
    generated_at: new Date().toISOString(),
    source: `${config.jaegerQueryUrl}/api/v3/traces (service order-service, operation "POST /orders")`,
    percentile_method: "nearest-rank: value at rank ceil(p/100 * n) of the ascending data",
    window: { start: windowStart.toISOString(), end: windowEnd.toISOString() },
    requests: { sent: run.http.sent, accepted: run.http.accepted, failed: run.http.failed },
    traces: {
      in_window: byTrace.size,
      from_this_run: [...byTrace.keys()].filter((id) => requestTraceIds.has(id)).length,
      complete: rows.length,
      incomplete: incomplete.length,
      incomplete_trace_ids: incomplete,
      ok: rows.length - errorRows.length,
      error: errorRows.length,
      error_rate: rows.length > 0 ? Math.round((errorRows.length / rows.length) * 10000) / 10000 : null,
      errors_by_type: errorsByType,
      with_dlq_span: rows.filter((row) => row.dlqSpans > 0).length,
      redelivered: rows.filter((row) => row.consumerAttempts > 1).length,
    },
    dlq: {
      expected_failure_rate: run.parameters.expected_failure_rate,
      messages_in_kafka_during_run: run.dlq.messages,
    },
    metrics_ms: metricsOf(rows),
    // Failed traces include the DLQ publication in processing_ms; the
    // success-only view isolates the normal path.
    metrics_ms_ok_only: errorRows.length > 0 ? metricsOf(rows.filter((row) => row.status === "ok")) : undefined,
  };

  const fmt = (value: number | undefined) => (value === undefined ? "" : value.toFixed(3));
  writeFileSync(
    resultPath(scenario.id, "latency.csv"),
    toCsv(
      [
        "trace_id",
        "order_id",
        "status",
        "error_type",
        "partition",
        "consumer_attempts",
        "dlq_spans",
        "http_ms",
        "publish_ms",
        "queue_delay_ms",
        "processing_ms",
        "end_to_end_ms",
        "app_queue_delay_ms",
      ],
      rows.map((row) => [
        row.traceId,
        row.orderId,
        row.status,
        row.errorType,
        row.partition,
        row.consumerAttempts,
        row.dlqSpans,
        fmt(row.httpMs),
        fmt(row.publishMs),
        fmt(row.queueDelayMs),
        fmt(row.processingMs),
        fmt(row.endToEndMs),
        row.appQueueDelayMs,
      ]),
    ),
  );
  writeFileSync(resultPath(scenario.id, "summary.json"), JSON.stringify(summary, null, 2) + "\n");

  console.log(`Scenario ${run.scenario}: ${rows.length}/${run.http.accepted} complete traces, ${errorRows.length} error(s)`);
  console.table(
    Object.fromEntries(
      Object.entries(summary.metrics_ms).map(([name, s]) => [name, s ? { ...s } : { n: 0 }]),
    ),
  );
  console.log(`Written: results/${run.scenario}/latency.csv, results/${run.scenario}/summary.json`);

  if (rows.length < run.http.accepted) {
    console.error(`WARNING: only ${rows.length} of ${run.http.accepted} accepted requests have a complete trace`);
    process.exitCode = 1;
  }
}

main().catch((err: unknown) => {
  console.error(err);
  process.exitCode = 1;
});
