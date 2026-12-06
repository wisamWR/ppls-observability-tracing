// Kafka message handler with manual context extraction and DLQ handling
// (design 4.3, 4.4, 6.4, 8).
//
//   publish_order_created        PRODUCER  order-service  (remote parent)
//   └── process_notification     CONSUMER  notification-service
//       └── publish_order_dlq    PRODUCER  notification-service  (failure only)
//
// The parent context is rebuilt from the record headers with
// propagation.extract() and passed explicitly to startActiveSpan(), so the
// consumer span joins the producer's trace instead of starting a new one.
//
// Offsets are committed manually (auto-commit is disabled):
//   - after successful processing, or
//   - after a failed message has been acknowledged by the DLQ topic.
// Failures go straight to the DLQ, without retry. If the DLQ publication
// itself fails, the offset is NOT committed and the error is rethrown: the
// client then seeks back to this offset and the message is read again, so
// nothing is lost.

import { propagation, ROOT_CONTEXT, SpanKind, SpanStatusCode, type Tracer } from "@opentelemetry/api";
import {
  ATTR_APP_QUEUE_DELAY_MS,
  ATTR_ERROR_TYPE,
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
  type KafkaProducer,
  type Logger,
  type NotificationServiceConfig,
} from "@ppls/shared";
import { publishToDlq } from "./dlq.js";
import { orderIdOf, parseOrderEvent, sendNotification, validateOrderEvent } from "./processing.js";

export interface HandlerDeps {
  tracer: Tracer;
  logger: Logger;
  consumer: KafkaConsumer;
  /** Producer used to publish failed messages to the DLQ topic. */
  producer: KafkaProducer;
  config: NotificationServiceConfig;
}

function toError(value: unknown): Error {
  return value instanceof Error ? value : new Error(String(value));
}

export function createMessageHandler({ tracer, logger, consumer, producer, config }: HandlerDeps) {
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
        // Kafka expects the offset of the *next* message to read.
        const commit = () =>
          consumer.commitOffsets([{ topic, partition, offset: (BigInt(message.offset) + 1n).toString() }]);

        let orderId: string | undefined;
        let processingError: Error | undefined;
        try {
          let processingMs = 0;
          try {
            const order = parseOrderEvent(message.value);
            orderId = orderIdOf(order);
            if (orderId !== undefined) span.setAttribute(ATTR_ORDER_ID, orderId);

            processingMs = await sendNotification(validateOrderEvent(order), {
              minDelayMs: config.processingDelayMinMs,
              maxDelayMs: config.processingDelayMaxMs,
              failureRate: config.failureRate,
            });
          } catch (err) {
            processingError = toError(err);
          }

          if (processingError === undefined) {
            // 3. Commit only after successful processing.
            await commit();
            logger.info(
              { order_id: orderId, kafka, queue_delay_ms: queueDelayMs, processing_ms: processingMs },
              "Notification processed successfully",
            );
            return;
          }

          // Failure path (design section 8.2), in this exact order.
          const failedAt = new Date();
          span.recordException(processingError); // 1. exception event
          span.setStatus({ code: SpanStatusCode.ERROR, message: processingError.message }); // 2.
          span.setAttribute(ATTR_ERROR_TYPE, processingError.name); // 3.
          logger.error(
            // 4. Logged inside the consumer span: trace_id/span_id come from the mixin.
            { err: processingError, order_id: orderId, kafka, queue_delay_ms: queueDelayMs, dlq_topic: config.dlqTopic },
            "Failed to process notification, message moved to DLQ",
          );

          // 5. publish_order_dlq (child of this span) with the original record.
          let dlq;
          try {
            dlq = await publishToDlq(tracer, producer, config.dlqTopic, {
              error: processingError,
              failedAt,
              original: { topic, partition, offset: message.offset, key: message.key, value: message.value },
            });
          } catch (err) {
            // No commit: the message will be read again (no message loss).
            logger.fatal(
              { err, order_id: orderId, kafka, dlq_topic: config.dlqTopic, processing_error: processingError.name },
              "Failed to publish message to DLQ, offset not committed",
            );
            throw err;
          }

          // 6. Commit the original offset only after the DLQ acknowledged it.
          await commit();
          logger.info(
            { order_id: orderId, kafka, dlq: { topic: config.dlqTopic, partition: dlq.partition, offset: dlq.offset } },
            "Message published to DLQ and offset committed",
          );
        } catch (err) {
          // Unexpected failure (DLQ publication or offset commit): rethrowing
          // makes the client seek back so the message is read again.
          // The status keeps the processing error when there is one.
          span.recordException(toError(err));
          if (processingError === undefined) {
            span.setStatus({ code: SpanStatusCode.ERROR, message: toError(err).message });
          }
          throw err;
        } finally {
          span.end(); // 7.
        }
      },
    );
  };
}
