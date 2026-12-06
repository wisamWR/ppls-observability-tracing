// Load-test scenarios (design section 10) and the files shared by
// load-test.ts (writer) and analyze-latency.ts (reader).
//
//   results/<scenario>/run.json       parameters, time window, HTTP and DLQ counts
//   results/<scenario>/requests.csv   one row per HTTP request (client view)
//   results/<scenario>/latency.csv    one row per complete trace (analyze-latency)
//   results/<scenario>/summary.json   percentiles per metric (analyze-latency)

import { mkdirSync } from "node:fs";
import { fileURLToPath } from "node:url";

export type ScenarioId = "B" | "C" | "D" | "F";

export interface Scenario {
  id: ScenarioId;
  description: string;
  requests: number;
  /** "rate": open loop, one request every 1000/ratePerSecond ms regardless of responses.
   *  "concurrency": closed loop, N workers each sending the next request after a response. */
  mode: { type: "rate"; ratePerSecond: number } | { type: "concurrency"; concurrency: number };
  /** D: the Notification Service must be stopped while the requests are sent. */
  consumerStopped: boolean;
  /** FAILURE_RATE the Notification Service must run with (it cannot be set from here). */
  expectedFailureRate: number;
}

export const SCENARIOS: Record<ScenarioId, Scenario> = {
  B: {
    id: "B",
    description: "Normal load: 100 requests at ~10 requests/s, FAILURE_RATE=0",
    requests: 100,
    mode: { type: "rate", ratePerSecond: 10 },
    consumerStopped: false,
    expectedFailureRate: 0,
  },
  C: {
    id: "C",
    description: "Burst: 300 requests at once with concurrency 50, FAILURE_RATE=0",
    requests: 300,
    mode: { type: "concurrency", concurrency: 50 },
    consumerStopped: false,
    expectedFailureRate: 0,
  },
  D: {
    id: "D",
    description: "Backlog: consumer stopped, 50 requests at ~10 requests/s, then the consumer is started again",
    requests: 50,
    mode: { type: "rate", ratePerSecond: 10 },
    consumerStopped: true,
    expectedFailureRate: 0,
  },
  F: {
    id: "F",
    description: "Random errors: 200 requests at ~10 requests/s with FAILURE_RATE=0.05",
    requests: 200,
    mode: { type: "rate", ratePerSecond: 10 },
    consumerStopped: false,
    expectedFailureRate: 0.05,
  },
};

export function parseScenario(arg: string | undefined): Scenario {
  const id = arg?.toUpperCase();
  if (id === undefined || !(id in SCENARIOS)) {
    throw new Error(`usage: <script> <scenario>, scenario is one of ${Object.keys(SCENARIOS).join(", ")}`);
  }
  return SCENARIOS[id as ScenarioId];
}

/** Written by load-test.ts, read by analyze-latency.ts. Times are ISO 8601 UTC. */
export interface RunInfo {
  scenario: ScenarioId;
  description: string;
  parameters: { requests: number; mode: Scenario["mode"]; expected_failure_rate: number; consumer_stopped: boolean };
  order_service_url: string;
  order_topic: string;
  consumer_group: string;
  started_at: string;
  finished_sending_at: string;
  drained_at: string;
  http: {
    sent: number;
    accepted: number;
    failed: number;
    status_counts: Record<string, number>;
    client_latency_ms: { min: number; p50: number; p95: number; p99: number; max: number; mean: number } | null;
  };
  dlq: { topic: string; end_offset_before: number; end_offset_after: number; messages: number };
}

// scripts/*.ts (tsx) or scripts/dist/*.js (compiled): both resolve to <repo>/results/.
const RESULTS_DIR = fileURLToPath(
  new URL(import.meta.url.includes("/dist/") ? "../../results/" : "../results/", import.meta.url),
);

/** Absolute path of results/<scenario>/<file>; creates the directory. */
export function resultPath(scenario: ScenarioId, file: string): string {
  const dir = `${RESULTS_DIR}${scenario}`;
  mkdirSync(dir, { recursive: true });
  return `${dir}/${file}`;
}

/** Nearest-rank percentile: the value at rank ceil(p/100 * n) of the ascending data. */
export function percentile(sortedAscending: number[], p: number): number {
  if (sortedAscending.length === 0) throw new Error("percentile of empty data");
  const rank = Math.max(1, Math.ceil((p / 100) * sortedAscending.length));
  return sortedAscending[rank - 1]!;
}

export interface Stats {
  n: number;
  min: number;
  p50: number;
  p95: number;
  p99: number;
  max: number;
  mean: number;
}

const round3 = (value: number) => Math.round(value * 1000) / 1000;

export function stats(values: number[]): Stats | null {
  if (values.length === 0) return null;
  const sorted = [...values].sort((a, b) => a - b);
  return {
    n: sorted.length,
    min: round3(sorted[0]!),
    p50: round3(percentile(sorted, 50)),
    p95: round3(percentile(sorted, 95)),
    p99: round3(percentile(sorted, 99)),
    max: round3(sorted[sorted.length - 1]!),
    mean: round3(sorted.reduce((sum, value) => sum + value, 0) / sorted.length),
  };
}

/** Minimal CSV writer (RFC 4180 quoting). */
export function toCsv(header: string[], rows: (string | number | null | undefined)[][]): string {
  const cell = (value: string | number | null | undefined) => {
    const text = value === null || value === undefined ? "" : String(value);
    return /[",\r\n]/.test(text) ? `"${text.replace(/"/g, '""')}"` : text;
  };
  return [header, ...rows].map((row) => row.map(cell).join(",")).join("\n") + "\n";
}
