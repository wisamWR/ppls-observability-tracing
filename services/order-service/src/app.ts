// Express application for the Order Service.
//
// Manual instrumentation (no HTTP/Express instrumentation packages):
//   POST /orders           SERVER    root span, new trace
//   └── publish_order_created PRODUCER  child span; W3C context is injected
//                                       into the Kafka record headers here
//
// The request body is read inside the root span so the span covers the whole
// request. Business validation (amount > 0, non-empty item, ...) deliberately
// happens in the Notification Service so the failure path can be demonstrated;
// this service only checks that the body is a JSON object.

import {
  context,
  propagation,
  SpanKind,
  SpanStatusCode,
  type Span,
  type Tracer,
} from "@opentelemetry/api";
import {
  ATTR_HTTP_REQUEST_METHOD,
  ATTR_HTTP_RESPONSE_STATUS_CODE,
  ATTR_HTTP_ROUTE,
  ATTR_KAFKA_MESSAGE_KEY,
  ATTR_KAFKA_OFFSET,
  ATTR_MESSAGING_DESTINATION_NAME,
  ATTR_MESSAGING_DESTINATION_PARTITION_ID,
  ATTR_MESSAGING_OPERATION_NAME,
  ATTR_MESSAGING_OPERATION_TYPE,
  ATTR_MESSAGING_SYSTEM,
  ATTR_ORDER_ID,
  ATTR_URL_PATH,
  kafkaHeaderSetter,
  MESSAGING_OPERATION_TYPE_SEND,
  MESSAGING_SYSTEM_KAFKA,
  type KafkaProducer,
  type Logger,
} from "@ppls/shared";
import express, { type Request, type Response } from "express";

const MAX_BODY_BYTES = 64 * 1024;

export interface AppDeps {
  tracer: Tracer;
  logger: Logger;
  producer: KafkaProducer;
  orderTopic: string;
}

class BadRequestError extends Error {
  override name = "BadRequestError";
  constructor(
    message: string,
    readonly statusCode = 400,
  ) {
    super(message);
  }
}

async function readJsonObject(req: Request): Promise<Record<string, unknown>> {
  const chunks: Buffer[] = [];
  let size = 0;
  for await (const chunk of req) {
    const buffer = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk as string);
    size += buffer.length;
    if (size > MAX_BODY_BYTES) throw new BadRequestError("request body too large", 413);
    chunks.push(buffer);
  }
  const text = Buffer.concat(chunks).toString("utf8");
  let parsed: unknown;
  try {
    parsed = JSON.parse(text);
  } catch {
    throw new BadRequestError("request body must be valid JSON");
  }
  if (parsed === null || typeof parsed !== "object" || Array.isArray(parsed)) {
    throw new BadRequestError("request body must be a JSON object");
  }
  return parsed as Record<string, unknown>;
}

function respond(span: Span, res: Response, status: number, body: unknown): void {
  span.setAttribute(ATTR_HTTP_RESPONSE_STATUS_CODE, status);
  // Semantic conventions: on SERVER spans only 5xx marks the span as an error.
  if (status >= 500) span.setStatus({ code: SpanStatusCode.ERROR, message: `HTTP ${status}` });
  res.status(status).json(body);
}

export function createApp({ tracer, logger, producer, orderTopic }: AppDeps): express.Express {
  const app = express();
  app.disable("x-powered-by");

  // Not traced on purpose: health checks would flood Jaeger with noise.
  app.get("/healthz", (_req, res) => {
    res.json({ status: "ok" });
  });

  app.post("/orders", (req, res) =>
    tracer.startActiveSpan(
      "POST /orders",
      {
        kind: SpanKind.SERVER,
        attributes: {
          [ATTR_HTTP_REQUEST_METHOD]: req.method,
          [ATTR_URL_PATH]: req.path,
          [ATTR_HTTP_ROUTE]: "/orders",
        },
      },
      async (rootSpan) => {
        const traceId = rootSpan.spanContext().traceId;
        try {
          let order: Record<string, unknown>;
          try {
            order = await readJsonObject(req);
          } catch (err) {
            if (!(err instanceof BadRequestError)) throw err;
            // Client error: the reason is enough, a stack trace is noise.
            logger.warn({ status: err.statusCode, reason: err.message }, "Rejected order request");
            respond(rootSpan, res, err.statusCode, { error: err.message, trace_id: traceId });
            return;
          }

          const orderId = typeof order.order_id === "string" ? order.order_id : undefined;
          if (orderId !== undefined) rootSpan.setAttribute(ATTR_ORDER_ID, orderId);

          const metadata = await tracer.startActiveSpan(
            "publish_order_created",
            {
              kind: SpanKind.PRODUCER,
              attributes: {
                [ATTR_MESSAGING_SYSTEM]: MESSAGING_SYSTEM_KAFKA,
                [ATTR_MESSAGING_OPERATION_TYPE]: MESSAGING_OPERATION_TYPE_SEND,
                [ATTR_MESSAGING_OPERATION_NAME]: "send",
                [ATTR_MESSAGING_DESTINATION_NAME]: orderTopic,
                ...(orderId !== undefined && { [ATTR_KAFKA_MESSAGE_KEY]: orderId }),
              },
            },
            async (producerSpan) => {
              try {
                // Inject the *producer span* context: the consumer span becomes
                // a child of publish_order_created (design section 6.2).
                const headers: Record<string, string> = {};
                propagation.inject(context.active(), headers, kafkaHeaderSetter);

                const [record] = await producer.send({
                  topic: orderTopic,
                  messages: [{ key: orderId ?? null, value: JSON.stringify(order), headers }],
                });

                if (record) {
                  producerSpan.setAttribute(ATTR_MESSAGING_DESTINATION_PARTITION_ID, String(record.partition));
                  const offset = record.offset ?? record.baseOffset;
                  if (offset !== undefined) producerSpan.setAttribute(ATTR_KAFKA_OFFSET, Number(offset));
                }
                logger.info(
                  { order_id: orderId, kafka: { topic: orderTopic, partition: record?.partition, offset: record?.offset ?? record?.baseOffset } },
                  "Order event published",
                );
                return record;
              } catch (err) {
                producerSpan.recordException(err as Error);
                producerSpan.setStatus({ code: SpanStatusCode.ERROR, message: (err as Error).message });
                throw err;
              } finally {
                producerSpan.end();
              }
            },
          );

          respond(rootSpan, res, 202, {
            status: "accepted",
            order_id: orderId ?? null,
            trace_id: traceId,
            kafka: { topic: orderTopic, partition: metadata?.partition ?? null },
          });
        } catch (err) {
          rootSpan.recordException(err as Error);
          logger.error({ err }, "Failed to publish order event");
          respond(rootSpan, res, 503, { error: "order could not be published", trace_id: traceId });
        } finally {
          rootSpan.end();
        }
      },
    ),
  );

  return app;
}
