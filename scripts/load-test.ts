// Load generator for scenarios B, C, D and F (design section 10).
//
//   npm run load-test -- <B|C|D|F>
//
// Sends POST /orders to the Order Service, waits until the Notification
// Service has drained orders.created (consumer-group lag 0), and writes
// results/<scenario>/run.json and requests.csv for analyze-latency.ts.
//
// The script is a plain HTTP client: it sends no traceparent, so every
// request starts a new trace in the Order Service.
//
// Preconditions checked before sending:
//   - Order Service answers GET /healthz
//   - B, C, F: the consumer group has active members (Notification Service running)
//   - D: the consumer group has NO active members (Notification Service stopped);
//     after sending, the script waits for it to be started again.
// FAILURE_RATE belongs to the Notification Service and cannot be checked
// here: run it with FAILURE_RATE=0.05 for scenario F and 0 otherwise.

import { writeFileSync } from "node:fs";
import { createKafka, createLogger, loadScriptsConfig, type KafkaClient } from "@ppls/shared";
import { parseScenario, resultPath, stats, toCsv, type RunInfo, type Scenario } from "./scenarios.js";

const DRAIN_TIMEOUT_MS = 10 * 60_000;
const REQUEST_TIMEOUT_MS = 30_000;

const scenario = parseScenario(process.argv[2]);
const config = loadScriptsConfig();
const logger = createLogger("load-test", config.logLevel);

type Admin = ReturnType<KafkaClient["admin"]>;

interface RequestResult {
  index: number;
  orderId: string;
  sentAt: Date;
  status: number | null;
  latencyMs: number;
  traceId: string | null;
  partition: number | null;
  error: string | null;
}

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

// --- Kafka helpers -----------------------------------------------------------

async function activeMembers(admin: Admin): Promise<number> {
  const { groups } = await admin.describeGroups([config.consumerGroup]);
  return groups[0]?.members.length ?? 0;
}

async function endOffsetSum(admin: Admin, topic: string): Promise<number> {
  const partitions = await admin.fetchTopicOffsets(topic);
  return partitions.reduce((sum, p) => sum + Number(p.high), 0);
}

/** Total lag of the consumer group on the order topic. */
async function groupLag(admin: Admin): Promise<number> {
  const [ends, committed] = await Promise.all([
    admin.fetchTopicOffsets(config.orderTopic),
    admin.fetchOffsets({ groupId: config.consumerGroup, topics: [config.orderTopic] }),
  ]);
  const committedByPartition = new Map(
    (committed[0]?.partitions ?? []).map((p) => [p.partition, Number(p.offset)]),
  );
  return ends.reduce((lag, p) => {
    const done = committedByPartition.get(p.partition) ?? -1;
    // -1: nothing committed yet for this partition, everything from "low" is pending.
    const from = done >= 0 ? done : Number(p.low);
    return lag + Math.max(0, Number(p.high) - from);
  }, 0);
}

// --- HTTP --------------------------------------------------------------------

let runTag = "";

function orderBody(index: number) {
  return {
    order_id: `LT-${scenario.id}-${runTag}-${String(index).padStart(4, "0")}`,
    item: "Buku Diktat Scalable",
    amount: 10_000 + Math.floor(Math.random() * 190_000),
  };
}

async function sendOrder(index: number): Promise<RequestResult> {
  const body = orderBody(index);
  const sentAt = new Date();
  const started = performance.now();
  try {
    const res = await fetch(`${config.orderServiceUrl}/orders`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify(body),
      signal: AbortSignal.timeout(REQUEST_TIMEOUT_MS),
    });
    const json = (await res.json().catch(() => ({}))) as { trace_id?: string; kafka?: { partition?: number } };
    return {
      index,
      orderId: body.order_id,
      sentAt,
      status: res.status,
      latencyMs: performance.now() - started,
      traceId: json.trace_id ?? null,
      partition: json.kafka?.partition ?? null,
      error: res.ok ? null : `HTTP ${res.status}`,
    };
  } catch (err) {
    return {
      index,
      orderId: body.order_id,
      sentAt,
      status: null,
      latencyMs: performance.now() - started,
      traceId: null,
      partition: null,
      error: (err as Error).message,
    };
  }
}

/** Open loop: request i is started at i * interval, without waiting for responses. */
async function runAtRate(s: Scenario, ratePerSecond: number): Promise<RequestResult[]> {
  const intervalMs = 1000 / ratePerSecond;
  const start = performance.now();
  const pending: Promise<RequestResult>[] = [];
  for (let i = 0; i < s.requests; i++) {
    const wait = start + i * intervalMs - performance.now();
    if (wait > 0) await sleep(wait);
    pending.push(sendOrder(i + 1));
  }
  return Promise.all(pending);
}

/** Closed loop: N workers, each sends its next request as soon as the previous one answered. */
async function runWithConcurrency(s: Scenario, concurrency: number): Promise<RequestResult[]> {
  const results: RequestResult[] = [];
  let next = 1;
  const worker = async () => {
    while (next <= s.requests) {
      const index = next++;
      results.push(await sendOrder(index));
    }
  };
  await Promise.all(Array.from({ length: Math.min(concurrency, s.requests) }, worker));
  return results.sort((a, b) => a.index - b.index);
}

// --- Main ----------------------------------------------------------------------

async function main(): Promise<void> {
  logger.info({ scenario: scenario.id, description: scenario.description }, "Load test starting");

  const health = await fetch(`${config.orderServiceUrl}/healthz`).catch(() => undefined);
  if (!health?.ok) throw new Error(`Order Service is not reachable at ${config.orderServiceUrl}/healthz`);

  const kafka = createKafka({ clientId: "load-test", brokers: config.kafkaBrokers, logger });
  const admin = kafka.admin();
  await admin.connect();
  try {
    const members = await activeMembers(admin);
    if (scenario.consumerStopped && members > 0) {
      throw new Error(
        `scenario ${scenario.id} needs the Notification Service stopped, but consumer group "${config.consumerGroup}" has ${members} active member(s)`,
      );
    }
    if (!scenario.consumerStopped && members === 0) {
      throw new Error(`consumer group "${config.consumerGroup}" has no active member: start the Notification Service first`);
    }
    const initialLag = await groupLag(admin);
    if (initialLag > 0 && !scenario.consumerStopped) {
      throw new Error(`consumer group lag is ${initialLag} before the run; wait until it is 0`);
    }
    if (scenario.expectedFailureRate > 0) {
      logger.warn(
        { expected_failure_rate: scenario.expectedFailureRate },
        "Make sure the Notification Service runs with this FAILURE_RATE",
      );
    }

    const dlqBefore = await endOffsetSum(admin, config.dlqTopic);
    runTag = new Date().toISOString().replace(/\D/g, "").slice(0, 14);

    const startedAt = new Date();
    const results =
      scenario.mode.type === "rate"
        ? await runAtRate(scenario, scenario.mode.ratePerSecond)
        : await runWithConcurrency(scenario, scenario.mode.concurrency);
    const finishedSendingAt = new Date();

    const accepted = results.filter((r) => r.status === 202).length;
    logger.info(
      { sent: results.length, accepted, seconds: (finishedSendingAt.getTime() - startedAt.getTime()) / 1000 },
      "All requests sent",
    );

    if (scenario.consumerStopped) {
      logger.warn({ lag: await groupLag(admin) }, "Backlog created: start the Notification Service now");
    }

    // Wait until the consumer has committed every message (lag 0).
    const deadline = Date.now() + DRAIN_TIMEOUT_MS;
    let lag = await groupLag(admin);
    let lastReported = -1;
    while (lag > 0) {
      if (Date.now() > deadline) throw new Error(`consumer lag still ${lag} after ${DRAIN_TIMEOUT_MS / 1000} s`);
      if (lag !== lastReported) {
        logger.info({ lag }, "Waiting for the consumer to drain the topic");
        lastReported = lag;
      }
      await sleep(1000);
      lag = await groupLag(admin);
    }
    const drainedAt = new Date();
    const dlqAfter = await endOffsetSum(admin, config.dlqTopic);

    const statusCounts: Record<string, number> = {};
    for (const r of results) {
      const key = r.status === null ? "error" : String(r.status);
      statusCounts[key] = (statusCounts[key] ?? 0) + 1;
    }
    const clientLatency = stats(results.map((r) => r.latencyMs));

    const run: RunInfo = {
      scenario: scenario.id,
      description: scenario.description,
      parameters: {
        requests: scenario.requests,
        mode: scenario.mode,
        expected_failure_rate: scenario.expectedFailureRate,
        consumer_stopped: scenario.consumerStopped,
      },
      order_service_url: config.orderServiceUrl,
      order_topic: config.orderTopic,
      consumer_group: config.consumerGroup,
      started_at: startedAt.toISOString(),
      finished_sending_at: finishedSendingAt.toISOString(),
      drained_at: drainedAt.toISOString(),
      http: {
        sent: results.length,
        accepted,
        failed: results.length - accepted,
        status_counts: statusCounts,
        client_latency_ms: clientLatency && {
          min: clientLatency.min,
          p50: clientLatency.p50,
          p95: clientLatency.p95,
          p99: clientLatency.p99,
          max: clientLatency.max,
          mean: clientLatency.mean,
        },
      },
      dlq: {
        topic: config.dlqTopic,
        end_offset_before: dlqBefore,
        end_offset_after: dlqAfter,
        messages: dlqAfter - dlqBefore,
      },
    };

    writeFileSync(resultPath(scenario.id, "run.json"), JSON.stringify(run, null, 2) + "\n");
    writeFileSync(
      resultPath(scenario.id, "requests.csv"),
      toCsv(
        ["index", "order_id", "sent_at", "status", "client_latency_ms", "trace_id", "partition", "error"],
        results.map((r) => [
          r.index,
          r.orderId,
          r.sentAt.toISOString(),
          r.status,
          r.latencyMs.toFixed(3),
          r.traceId,
          r.partition,
          r.error,
        ]),
      ),
    );
    logger.info(
      { accepted, failed: run.http.failed, dlq_messages: run.dlq.messages, results: `results/${scenario.id}/` },
      "Load test finished",
    );
  } finally {
    await admin.disconnect();
  }
}

main().catch((err: unknown) => {
  logger.fatal({ err }, "Load test failed");
  process.exitCode = 1;
});
