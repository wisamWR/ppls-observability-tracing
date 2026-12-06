// Dead Letter Queue publisher (design section 8.2, step 5).
//
//   process_notification     CONSUMER  notification-service   [status: ERROR]
//   └── publish_order_dlq    PRODUCER  notification-service
//
// Must be called while the consumer span is active: the DLQ span becomes its
// child, and the DLQ span's own context is injected into the record headers
// so a dead-lettered message can be traced back to its original trace.
// The original key and value are forwarded unchanged; failure metadata is
// carried in x-* headers.

import { context, propagation, SpanKind, SpanStatusCode, type Tracer } from "@opentelemetry/api";
import {
  ATTR_ERROR_TYPE,
  ATTR_KAFKA_MESSAGE_KEY,
  ATTR_KAFKA_OFFSET,
  ATTR_MESSAGING_DESTINATION_NAME,
  ATTR_MESSAGING_DESTINATION_PARTITION_ID,
  ATTR_MESSAGING_OPERATION_NAME,
  ATTR_MESSAGING_OPERATION_TYPE,
  ATTR_MESSAGING_SYSTEM,
  kafkaHeaderSetter,
  MESSAGING_OPERATION_TYPE_SEND,
  MESSAGING_SYSTEM_KAFKA,
  type KafkaProducer,
} from "@ppls/shared";

export const DLQ_HEADER_ERROR_TYPE = "x-error-type";
export const DLQ_HEADER_ERROR_MESSAGE = "x-error-message";
export const DLQ_HEADER_ORIGINAL_TOPIC = "x-original-topic";
export const DLQ_HEADER_ORIGINAL_PARTITION = "x-original-partition";
export const DLQ_HEADER_ORIGINAL_OFFSET = "x-original-offset";
export const DLQ_HEADER_FAILED_AT = "x-failed-at";

export interface DeadLetter {
  error: Error;
  failedAt: Date;
  original: {
    topic: string;
    partition: number;
    offset: string;
    key: Buffer | null;
    value: Buffer | null;
  };
}

export interface DlqResult {
  partition: number | undefined;
  offset: string | undefined;
}

/**
 * Publishes the original record to the DLQ inside a publish_order_dlq
 * PRODUCER span. Resolves once the broker has acknowledged the record;
 * rejects (with the span marked ERROR) when the publication fails.
 */
export function publishToDlq(
  tracer: Tracer,
  producer: KafkaProducer,
  dlqTopic: string,
  { error, failedAt, original }: DeadLetter,
): Promise<DlqResult> {
  const key = original.key?.toString("utf8");
  return tracer.startActiveSpan(
    "publish_order_dlq",
    {
      kind: SpanKind.PRODUCER,
      attributes: {
        [ATTR_MESSAGING_SYSTEM]: MESSAGING_SYSTEM_KAFKA,
        [ATTR_MESSAGING_OPERATION_TYPE]: MESSAGING_OPERATION_TYPE_SEND,
        [ATTR_MESSAGING_OPERATION_NAME]: "send",
        [ATTR_MESSAGING_DESTINATION_NAME]: dlqTopic,
        [ATTR_ERROR_TYPE]: error.name,
        ...(key !== undefined && { [ATTR_KAFKA_MESSAGE_KEY]: key }),
      },
    },
    async (dlqSpan) => {
      try {
        // traceparent/tracestate of the DLQ span (not of the original record).
        const headers: Record<string, string> = {};
        propagation.inject(context.active(), headers, kafkaHeaderSetter);
        headers[DLQ_HEADER_ERROR_TYPE] = error.name;
        headers[DLQ_HEADER_ERROR_MESSAGE] = error.message;
        headers[DLQ_HEADER_ORIGINAL_TOPIC] = original.topic;
        headers[DLQ_HEADER_ORIGINAL_PARTITION] = String(original.partition);
        headers[DLQ_HEADER_ORIGINAL_OFFSET] = original.offset;
        headers[DLQ_HEADER_FAILED_AT] = failedAt.toISOString();

        const [record] = await producer.send({
          topic: dlqTopic,
          messages: [{ key: original.key, value: original.value, headers }],
        });

        const offset = record?.offset ?? record?.baseOffset;
        if (record) dlqSpan.setAttribute(ATTR_MESSAGING_DESTINATION_PARTITION_ID, String(record.partition));
        if (offset !== undefined) dlqSpan.setAttribute(ATTR_KAFKA_OFFSET, Number(offset));
        return { partition: record?.partition, offset };
      } catch (err) {
        dlqSpan.recordException(err as Error);
        dlqSpan.setStatus({ code: SpanStatusCode.ERROR, message: (err as Error).message });
        throw err;
      } finally {
        dlqSpan.end();
      }
    },
  );
}
