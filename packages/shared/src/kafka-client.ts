// Factories for the Kafka client (@confluentinc/kafka-javascript, KafkaJS-
// compatible API). In this API the KafkaJS-style options live under the
// "kafkaJS" key; librdkafka properties may be given alongside it.

import { KafkaJS } from "@confluentinc/kafka-javascript";
import type { Logger } from "pino";

const { Kafka, logLevel } = KafkaJS;

export type KafkaClient = KafkaJS.Kafka;
export type KafkaProducer = KafkaJS.Producer;
export type KafkaConsumer = KafkaJS.Consumer;
export type KafkaEachMessagePayload = KafkaJS.EachMessagePayload;

/**
 * Routes the client's own log output through pino so it stays JSON.
 * Filtering is left to pino (LOG_LEVEL).
 */
function kafkaLogger(logger: Logger): KafkaJS.Logger {
  const child = logger.child({ component: "kafka-client" });
  const adapter: KafkaJS.Logger = {
    info: (message, extra) => child.info(extra ?? {}, message),
    warn: (message, extra) => child.warn(extra ?? {}, message),
    error: (message, extra) => child.error(extra ?? {}, message),
    debug: (message, extra) => child.debug(extra ?? {}, message),
    namespace: () => adapter,
    setLogLevel: () => {},
  };
  return adapter;
}

export function createKafka(options: { clientId: string; brokers: string[]; logger: Logger }): KafkaClient {
  return new Kafka({
    kafkaJS: {
      clientId: options.clientId,
      brokers: options.brokers,
      logLevel: logLevel.WARN,
      logger: kafkaLogger(options.logger),
    },
  });
}

/**
 * Producer that waits for the broker acknowledgement (acks=all) so the
 * producer span ends only after the record is stored. message.timeout.ms
 * (librdkafka, default 300 s) is lowered so a send fails within 10 s when the
 * broker is unreachable instead of holding the HTTP request for minutes.
 */
export function createProducer(kafka: KafkaClient): KafkaProducer {
  return kafka.producer({
    "message.timeout.ms": 10_000,
    kafkaJS: {
      acks: -1,
      allowAutoTopicCreation: false,
    },
  });
}

/**
 * Consumer with auto-commit disabled (offsets are committed explicitly after
 * successful processing or after the message reached the DLQ) and starting
 * from the earliest offset when the group has no committed offset yet.
 */
export function createConsumer(kafka: KafkaClient, groupId: string): KafkaConsumer {
  return kafka.consumer({
    kafkaJS: {
      groupId,
      fromBeginning: true,
      autoCommit: false,
      allowAutoTopicCreation: false,
    },
  });
}
