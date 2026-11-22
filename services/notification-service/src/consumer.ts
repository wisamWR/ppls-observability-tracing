// Kafka message handler with manual context extraction (design 4.3, 6.4).
//
//   publish_order_created        PRODUCER  order-service  (remote parent)
//   └── process_notification     CONSUMER  notification-service
//
// The parent context is rebuilt from the record headers with
// propagation.extract() and passed explicitly to startActiveSpan(), so the
// consumer span joins the producer's trace instead of starting a new one.
// Offsets are committed manually (auto-commit is disabled) only after the
// message has been processed.

import { propagation, ROOT_CONTEXT, SpanKind, SpanStatusCode, type Tracer } from "@opentelemetry/api";
import {
  ATTR_APP_QUEUE_DELAY_MS,
  ATTR_KAFKA_MESSAGE_KEY,
  ATTR_KAFKA_OFFSET,
  ATTR_MESSAGING_CONSUMER_GROUP_NAME,
  ATTR_MESSAGING_DESTINATION_NAME,
  ATTR_MESSAGING_DESTINATION_PARTITION_ID,
  ATTR_MESSAGING_OPERATION_NAME,
  ATTR_MESSAGING_OPERATION_TYPE,
  ATTR_MESSAGING_SYSTEM,
  ATTR_ORDER_ID,
  kafkaHeaderGetter,
  MESSAGING_OPERATION_TYPE_PROCESS,
  MESSAGING_SYSTEM_KAFKA,
  type KafkaConsumer,
  type KafkaEachMessagePayload,
  type KafkaHeaders,
  type Logger,
  type NotificationServiceConfig,
} from "@ppls/shared";
import { orderIdOf, parseOrderEvent, sendNotification } from "./processing.js";

export interface HandlerDeps {
  tracer: Tracer;
  logger: Logger;
  consumer: KafkaConsumer;
  config: NotificationServiceConfig;
}

export function createMessageHandler({ tracer, logger, consumer, config }: HandlerDeps) {
  return async ({ topic, partition, message }: KafkaEachMessagePayload): Promise<void> => {
    // Queueing delay: time between the record's CreateTime (set by the
    // producer) and the moment this consumer starts processing it.
    const queueDelayMs = Math.max(0, Date.now() - Number(message.timestamp));
    const kafka = { topic, partition, offset: message.offset };
    const key = message.key?.toString("utf8");

    // 1. Rebuild the remote parent context from the Kafka record headers.
    const headers: KafkaHeaders = message.headers ?? {};
    const parentContext = propagation.extract(ROOT_CONTEXT, headers, kafkaHeaderGetter);

    // 2. Start the CONSUMER span as a child of the extracted context.
    await tracer.startActiveSpan(
      "process_notification",
      {
        kind: SpanKind.CONSUMER,
        attributes: {
          [ATTR_MESSAGING_SYSTEM]: MESSAGING_SYSTEM_KAFKA,
          [ATTR_MESSAGING_OPERATION_TYPE]: MESSAGING_OPERATION_TYPE_PROCESS,
          [ATTR_MESSAGING_OPERATION_NAME]: "process",
          [ATTR_MESSAGING_DESTINATION_NAME]: topic,
          [ATTR_MESSAGING_CONSUMER_GROUP_NAME]: config.consumerGroup,
          [ATTR_MESSAGING_DESTINATION_PARTITION_ID]: String(partition),
          [ATTR_KAFKA_OFFSET]: Number(message.offset),
          [ATTR_APP_QUEUE_DELAY_MS]: queueDelayMs,
          ...(key !== undefined && { [ATTR_KAFKA_MESSAGE_KEY]: key }),
        },
      },
      parentContext,
      async (span) => {
        let orderId: string | undefined;
        try {
          const order = parseOrderEvent(message.value);
          orderId = orderIdOf(order);
          if (orderId !== undefined) span.setAttribute(ATTR_ORDER_ID, orderId);

          const processingMs = await sendNotification(
            order,
            config.processingDelayMinMs,
            config.processingDelayMaxMs,
          );

          // 3. Commit only after successful processing. Kafka expects the
          //    offset of the *next* message to read.
          await consumer.commitOffsets([{ topic, partition, offset: (BigInt(message.offset) + 1n).toString() }]);

          logger.info(
            { order_id: orderId, kafka, queue_delay_ms: queueDelayMs, processing_ms: processingMs },
            "Notification processed successfully",
          );
        } catch (err) {
          // Interim behaviour (stage T5): the error is recorded and the offset
          // is NOT committed; rethrowing makes the client seek back so the
          // message is read again. Stage T6 replaces this with the DLQ path.
          span.recordException(err as Error);
          span.setStatus({ code: SpanStatusCode.ERROR, message: (err as Error).message });
          logger.error({ err, order_id: orderId, kafka, queue_delay_ms: queueDelayMs }, "Failed to process notification");
          throw err;
        } finally {
          span.end();
        }
      },
    );
  };
}
