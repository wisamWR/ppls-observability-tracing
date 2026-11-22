// Notification Service entry point: Kafka consumer (orders.created).

import { readFileSync } from "node:fs";
import {
  ConfigError,
  createConsumer,
  createKafka,
  createLogger,
  initTelemetry,
  loadNotificationServiceConfig,
  onShutdown,
  shutdown,
} from "@ppls/shared";
import { createMessageHandler } from "./consumer.js";

const SERVICE_NAME = "notification-service";
// orders.created has 3 partitions; one message at a time per partition
// (design section 5.2), partitions processed in parallel.
const PARTITIONS_CONSUMED_CONCURRENTLY = 3;

// Resolves to services/notification-service/package.json from src/ and dist/.
const { version: SERVICE_VERSION } = JSON.parse(
  readFileSync(new URL("../package.json", import.meta.url), "utf8"),
) as { version: string };

let config;
try {
  config = loadNotificationServiceConfig();
} catch (err) {
  if (err instanceof ConfigError) {
    console.error(`Invalid configuration: ${err.message}`);
    process.exit(1);
  }
  throw err;
}

const telemetry = initTelemetry({
  serviceName: SERVICE_NAME,
  serviceVersion: SERVICE_VERSION,
  deploymentEnv: config.deploymentEnv,
  otlpEndpoint: config.otlpEndpoint,
});
const logger = createLogger(SERVICE_NAME, config.logLevel);

const kafka = createKafka({ clientId: SERVICE_NAME, brokers: config.kafkaBrokers, logger });
const consumer = createConsumer(kafka, config.consumerGroup);

try {
  await consumer.connect();
  await consumer.subscribe({ topics: [config.orderTopic] });
} catch (err) {
  logger.fatal({ err, brokers: config.kafkaBrokers }, "Could not connect Kafka consumer");
  await shutdown("startup failure");
  process.exit(1);
}
// Registered after telemetry, so it runs before the tracer provider flushes.
onShutdown("kafka-consumer", () => consumer.disconnect());

await consumer.run({
  partitionsConsumedConcurrently: PARTITIONS_CONSUMED_CONCURRENTLY,
  eachMessage: createMessageHandler({ tracer: telemetry.tracer, logger, consumer, config }),
});

logger.info(
  {
    topic: config.orderTopic,
    consumer_group: config.consumerGroup,
    kafka_brokers: config.kafkaBrokers,
    otlp_endpoint: config.otlpEndpoint,
    failure_rate: config.failureRate,
    processing_delay_ms: [config.processingDelayMinMs, config.processingDelayMaxMs],
  },
  `${SERVICE_NAME} consuming`,
);
