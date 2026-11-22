// Business logic of the Notification Service: decode the order event and
// simulate sending a notification. Kept free of tracing/Kafka concerns so
// the consumer handler stays focused on context propagation.

export interface OrderEvent {
  order_id?: unknown;
  item?: unknown;
  amount?: unknown;
  [key: string]: unknown;
}

export class DeserializationError extends Error {
  override name = "DeserializationError";
}

/** Parses the record value; anything that is not a JSON object is rejected. */
export function parseOrderEvent(value: Buffer | null): OrderEvent {
  if (value === null) throw new DeserializationError("message value is empty");
  let parsed: unknown;
  try {
    parsed = JSON.parse(value.toString("utf8"));
  } catch {
    throw new DeserializationError("message value is not valid JSON");
  }
  if (parsed === null || typeof parsed !== "object" || Array.isArray(parsed)) {
    throw new DeserializationError("message value is not a JSON object");
  }
  return parsed as OrderEvent;
}

export function orderIdOf(order: OrderEvent): string | undefined {
  return typeof order.order_id === "string" && order.order_id.length > 0 ? order.order_id : undefined;
}

/**
 * Simulates delivering a notification (e-mail/SMS gateway call) by waiting a
 * random time in [minMs, maxMs]. Returns the time actually spent.
 */
export async function sendNotification(_order: OrderEvent, minMs: number, maxMs: number): Promise<number> {
  const started = performance.now();
  const delay = minMs + Math.floor(Math.random() * (maxMs - minMs + 1));
  await new Promise((resolve) => setTimeout(resolve, delay));
  return Math.round(performance.now() - started);
}
