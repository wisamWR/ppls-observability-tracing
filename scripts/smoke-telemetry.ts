// Stage T3 smoke test for the shared module.
//
//   npm run smoke:telemetry -- <service-name>     (default: smoke-test)
//
// 1. Initialises telemetry with the given service.name.
// 2. Starts a parent span, injects its context into a header object, converts
//    the values to Buffer (as a Kafka consumer receives them), extracts the
//    context again with the Kafka carrier and starts a child span from it.
// 3. Logs inside both spans so trace_id/span_id can be compared.
// 4. Flushes spans, then queries the Jaeger v2 API (/api/v3/traces/{id}) and
//    checks service.name, span count and the parent/child link.
//
// Exits with code 0 when every check passes, 1 otherwise.

import { context, propagation, ROOT_CONTEXT, SpanKind, trace } from "@opentelemetry/api";
import {
  createLogger,
  initTelemetry,
  kafkaHeaderGetter,
  kafkaHeaderSetter,
  loadCommonConfig,
  type KafkaHeaders,
} from "@ppls/shared";

const serviceName = process.argv[2] ?? "smoke-test";
const config = loadCommonConfig();
const jaegerQueryUrl = process.env.JAEGER_QUERY_URL ?? "http://localhost:16686";

const telemetry = initTelemetry({
  serviceName,
  serviceVersion: "0.0.0",
  deploymentEnv: config.deploymentEnv,
  otlpEndpoint: config.otlpEndpoint,
});
const logger = createLogger(serviceName, config.logLevel);
const tracer = telemetry.tracer;

const ids = await tracer.startActiveSpan("smoke_parent", { kind: SpanKind.PRODUCER }, async (parent) => {
  logger.info("inside parent span");

  const headers: Record<string, string> = {};
  propagation.inject(context.active(), headers, kafkaHeaderSetter);

  // Simulate the round trip through Kafka: header values arrive as Buffer.
  const received: KafkaHeaders = Object.fromEntries(
    Object.entries(headers).map(([key, value]) => [key, Buffer.from(value, "utf8")]),
  );
  const extracted = propagation.extract(ROOT_CONTEXT, received, kafkaHeaderGetter);

  const childSpanId = await tracer.startActiveSpan(
    "smoke_child",
    { kind: SpanKind.CONSUMER },
    extracted,
    async (child) => {
      logger.info({ traceparent: headers.traceparent }, "inside child span (context extracted from Buffer headers)");
      child.end();
      return child.spanContext().spanId;
    },
  );

  parent.end();
  return {
    traceId: parent.spanContext().traceId,
    parentSpanId: parent.spanContext().spanId,
    childSpanId,
  };
});

logger.info({ outside_span: trace.getActiveSpan() === undefined }, "outside any span (no trace_id expected)");
await telemetry.shutdown();

// --- Verify in Jaeger ------------------------------------------------------

interface OtlpSpan {
  spanId: string;
  parentSpanId?: string;
  name: string;
}
interface OtlpTrace {
  result?: {
    resourceSpans?: {
      resource?: { attributes?: { key: string; value: { stringValue?: string } }[] };
      scopeSpans?: { spans?: OtlpSpan[] }[];
    }[];
  };
}

// Jaeger v2 returns span/trace IDs in OTLP JSON as hex strings; normalise case.
const hex = (id: string | undefined) => (id ?? "").toLowerCase();

async function fetchTrace(traceId: string): Promise<OtlpTrace | undefined> {
  for (let attempt = 0; attempt < 20; attempt++) {
    const res = await fetch(`${jaegerQueryUrl}/api/v3/traces/${traceId}`);
    if (res.ok) {
      const body = (await res.json()) as OtlpTrace;
      const count = body.result?.resourceSpans?.flatMap((r) => r.scopeSpans ?? []).flatMap((s) => s.spans ?? []).length;
      if (count === 2) return body;
    }
    await new Promise((resolve) => setTimeout(resolve, 500));
  }
  return undefined;
}

const body = await fetchTrace(ids.traceId);
const checks: [string, boolean][] = [];
if (!body) {
  checks.push([`trace ${ids.traceId} found in Jaeger with 2 spans`, false]);
} else {
  const resourceSpans = body.result?.resourceSpans ?? [];
  const serviceNames = resourceSpans.map(
    (r) => r.resource?.attributes?.find((a) => a.key === "service.name")?.value.stringValue,
  );
  const spans = resourceSpans.flatMap((r) => r.scopeSpans ?? []).flatMap((s) => s.spans ?? []);
  const child = spans.find((s) => s.name === "smoke_child");
  checks.push([`trace ${ids.traceId} found in Jaeger with 2 spans`, spans.length === 2]);
  checks.push([`service.name is "${serviceName}"`, serviceNames.every((name) => name === serviceName)]);
  checks.push([
    "smoke_child is a child of smoke_parent (context survived Buffer headers)",
    hex(child?.parentSpanId) === hex(ids.parentSpanId) && hex(child?.spanId) === hex(ids.childSpanId),
  ]);
}

let ok = true;
for (const [label, passed] of checks) {
  ok &&= passed;
  console.error(`${passed ? "PASS" : "FAIL"}  ${label}`);
}
console.error(`Jaeger UI: ${jaegerQueryUrl}/trace/${ids.traceId}`);
process.exit(ok ? 0 : 1);
