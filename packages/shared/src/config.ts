// Environment-variable configuration (design section 12).
// Every value is read and validated once at startup; invalid configuration
// throws a ConfigError that names the offending variable.

export class ConfigError extends Error {
  override name = "ConfigError";
}

type Env = Record<string, string | undefined>;

function raw(env: Env, name: string): string | undefined {
  const value = env[name]?.trim();
  return value === undefined || value === "" ? undefined : value;
}

function readString(env: Env, name: string, fallback: string): string {
  return raw(env, name) ?? fallback;
}

function readNumber(
  env: Env,
  name: string,
  fallback: number,
  { min, max, integer }: { min?: number; max?: number; integer?: boolean } = {},
): number {
  const value = raw(env, name);
  if (value === undefined) return fallback;
  const parsed = Number(value);
  if (!Number.isFinite(parsed)) {
    throw new ConfigError(`${name} must be a number, got "${value}"`);
  }
  if (integer && !Number.isInteger(parsed)) {
    throw new ConfigError(`${name} must be an integer, got "${value}"`);
  }
  if (min !== undefined && parsed < min) {
    throw new ConfigError(`${name} must be >= ${min}, got ${parsed}`);
  }
  if (max !== undefined && parsed > max) {
    throw new ConfigError(`${name} must be <= ${max}, got ${parsed}`);
  }
  return parsed;
}

function readUrl(env: Env, name: string, fallback: string): string {
  const value = readString(env, name, fallback);
  try {
    new URL(value);
  } catch {
    throw new ConfigError(`${name} must be a valid URL, got "${value}"`);
  }
  return value;
}

const LOG_LEVELS = ["fatal", "error", "warn", "info", "debug", "trace", "silent"] as const;
export type LogLevel = (typeof LOG_LEVELS)[number];

function readLogLevel(env: Env): LogLevel {
  const value = readString(env, "LOG_LEVEL", "info").toLowerCase();
  if (!(LOG_LEVELS as readonly string[]).includes(value)) {
    throw new ConfigError(`LOG_LEVEL must be one of ${LOG_LEVELS.join(", ")}, got "${value}"`);
  }
  return value as LogLevel;
}

export interface CommonConfig {
  kafkaBrokers: string[];
  orderTopic: string;
  otlpEndpoint: string;
  deploymentEnv: string;
  logLevel: LogLevel;
}

export interface OrderServiceConfig extends CommonConfig {
  port: number;
}

export interface NotificationServiceConfig extends CommonConfig {
  dlqTopic: string;
  consumerGroup: string;
  failureRate: number;
  processingDelayMinMs: number;
  processingDelayMaxMs: number;
}

export function loadCommonConfig(env: Env = process.env): CommonConfig {
  const kafkaBrokers = readString(env, "KAFKA_BROKERS", "localhost:9092")
    .split(",")
    .map((broker) => broker.trim())
    .filter((broker) => broker.length > 0);
  if (kafkaBrokers.length === 0) {
    throw new ConfigError("KAFKA_BROKERS must contain at least one host:port");
  }
  for (const broker of kafkaBrokers) {
    if (!/^[^:\s]+:\d+$/.test(broker)) {
      throw new ConfigError(`KAFKA_BROKERS entries must be host:port, got "${broker}"`);
    }
  }

  return {
    kafkaBrokers,
    orderTopic: readString(env, "ORDER_TOPIC", "orders.created"),
    otlpEndpoint: readUrl(env, "OTEL_EXPORTER_OTLP_ENDPOINT", "http://localhost:4317"),
    deploymentEnv: readString(env, "DEPLOYMENT_ENV", "local"),
    logLevel: readLogLevel(env),
  };
}

export function loadOrderServiceConfig(env: Env = process.env): OrderServiceConfig {
  return {
    ...loadCommonConfig(env),
    port: readNumber(env, "PORT", 5000, { min: 1, max: 65535, integer: true }),
  };
}

export function loadNotificationServiceConfig(env: Env = process.env): NotificationServiceConfig {
  const processingDelayMinMs = readNumber(env, "PROCESSING_DELAY_MIN_MS", 50, { min: 0, integer: true });
  const processingDelayMaxMs = readNumber(env, "PROCESSING_DELAY_MAX_MS", 300, { min: 0, integer: true });
  if (processingDelayMaxMs < processingDelayMinMs) {
    throw new ConfigError(
      `PROCESSING_DELAY_MAX_MS (${processingDelayMaxMs}) must be >= PROCESSING_DELAY_MIN_MS (${processingDelayMinMs})`,
    );
  }

  return {
    ...loadCommonConfig(env),
    dlqTopic: readString(env, "DLQ_TOPIC", "orders.created.dlq"),
    consumerGroup: readString(env, "CONSUMER_GROUP", "notification-service"),
    failureRate: readNumber(env, "FAILURE_RATE", 0, { min: 0, max: 1 }),
    processingDelayMinMs,
    processingDelayMaxMs,
  };
}

/** Configuration of scripts/load-test.ts and scripts/analyze-latency.ts. */
export interface ScriptsConfig extends CommonConfig {
  dlqTopic: string;
  consumerGroup: string;
  orderServiceUrl: string;
  jaegerQueryUrl: string;
}

export function loadScriptsConfig(env: Env = process.env): ScriptsConfig {
  return {
    ...loadCommonConfig(env),
    dlqTopic: readString(env, "DLQ_TOPIC", "orders.created.dlq"),
    consumerGroup: readString(env, "CONSUMER_GROUP", "notification-service"),
    orderServiceUrl: readUrl(env, "ORDER_SERVICE_URL", "http://localhost:5000").replace(/\/+$/, ""),
    jaegerQueryUrl: readUrl(env, "JAEGER_QUERY_URL", "http://localhost:16686").replace(/\/+$/, ""),
  };
}
