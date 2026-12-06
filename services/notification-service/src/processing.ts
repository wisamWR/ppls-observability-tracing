// Business logic of the Notification Service: decode the order event and
// simulate sending a notification. Kept free of tracing/Kafka concerns so
// the consumer handler stays focused on context propagation.

export interface OrderEvent {
  order_id?: unknown;
  item?: unknown;
  amount?: unknown;
  [key: string]: unknown;
}

export interface ValidOrderEvent extends OrderEvent {
  order_id: string;
  item: string;
  amount: number;
}

// Every processing failure is sent straight to the DLQ without retry
// (design section 8.1). The class name becomes error.type / x-error-type.

/** The record value is not a JSON object. */
export class DeserializationError extends Error {
  override name = "DeserializationError";
}

/** A business rule is violated (amount <= 0, empty order_id or item). */
export class ValidationError extends Error {
  override name = "ValidationError";
}

/** Random failure injected with probability FAILURE_RATE. */
export class SimulatedProcessingError extends Error {
  override name = "SimulatedProcessingError";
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

function isNonEmptyString(value: unknown): value is string {
  return typeof value === "string" && value.trim().length > 0;
}

/**
 * Business validation. It lives in the consumer on purpose: the Order Service
 * accepts any JSON object so that invalid orders reach Kafka and the failure
 * path can be demonstrated (design section 8.1).
 */
export function validateOrderEvent(order: OrderEvent): ValidOrderEvent {
  if (!isNonEmptyString(order.order_id)) throw new ValidationError("order_id must be a non-empty string");
  if (!isNonEmptyString(order.item)) throw new ValidationError("item must be a non-empty string");
  if (typeof order.amount !== "number" || !Number.isFinite(order.amount)) {
    throw new ValidationError("amount must be a number");
  }
  if (order.amount <= 0) throw new ValidationError("amount must be greater than 0");
  return order as ValidOrderEvent;
}

export interface SendOptions {
  minDelayMs: number;
  maxDelayMs: number;
  /** Probability (0-1) that the simulated gateway call fails. */
  failureRate: number;
}

/**
 * Simulates delivering a notification (e-mail/SMS gateway call) by waiting a
 * random time in [minDelayMs, maxDelayMs]. With probability failureRate the
 * call fails after the delay, like a gateway error would. Returns the time
 * actually spent.
 */
export async function sendNotification(
  _order: ValidOrderEvent,
  { minDelayMs, maxDelayMs, failureRate }: SendOptions,
): Promise<number> {
  const started = performance.now();
  const delay = minDelayMs + Math.floor(Math.random() * (maxDelayMs - minDelayMs + 1));
  await new Promise((resolve) => setTimeout(resolve, delay));
  if (Math.random() < failureRate) {
    throw new SimulatedProcessingError(`simulated notification gateway failure (FAILURE_RATE=${failureRate})`);
  }
  return Math.round(performance.now() - started);
}
