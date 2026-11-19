// Order Service entry point: HTTP -> Kafka producer (orders.created).

import { readFileSync } from "node:fs";
import type { Server } from "node:http";
import {
  ConfigError,
  createKafka,
  createLogger,
  createProducer,
  initTelemetry,
  loadOrderServiceConfig,
  onShutdown,
  shutdown,
} from "@ppls/shared";
import { createApp } from "./app.js";

const SERVICE_NAME = "order-service";
// Resolves to services/order-service/package.json from both src/ and dist/.
const { version: SERVICE_VERSION } = JSON.parse(
  readFileSync(new URL("../package.json", import.meta.url), "utf8"),
) as { version: string };

let config;
try {
  config = loadOrderServiceConfig();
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
const producer = createProducer(kafka);

try {
  await producer.connect();
} catch (err) {
  logger.fatal({ err, brokers: config.kafkaBrokers }, "Could not connect Kafka producer");
  await shutdown("startup failure");
  process.exit(1);
}
onShutdown("kafka-producer", () => producer.disconnect());

const app = createApp({ tracer: telemetry.tracer, logger, producer, orderTopic: config.orderTopic });
const server: Server = app.listen(config.port, () => {
  logger.info(
    { port: config.port, kafka_brokers: config.kafkaBrokers, topic: config.orderTopic, otlp_endpoint: config.otlpEndpoint },
    `${SERVICE_NAME} listening`,
  );
});
server.on("error", async (err) => {
  logger.fatal({ err }, "HTTP server error");
  await shutdown("server error");
  process.exit(1);
});
// Registered last, so it runs first: stop accepting requests before the
// producer disconnects and the tracer provider flushes.
onShutdown("http-server", () => new Promise<void>((resolve) => server.close(() => resolve())));
