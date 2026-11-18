// TextMapSetter / TextMapGetter for Kafka record headers (design section 6.4).
//
// The W3C propagator works with string values, while Kafka headers are byte
// arrays: the consumer receives them as Buffer (possibly as an array when a
// header key repeats). The setter writes plain strings, which the Kafka
// client encodes as UTF-8; the getter converts Buffer back to string.

import type { TextMapGetter, TextMapSetter } from "@opentelemetry/api";

export type KafkaHeaders = Record<string, Buffer | string | (Buffer | string)[] | undefined>;

export const kafkaHeaderSetter: TextMapSetter<Record<string, string>> = {
  set(carrier, key, value) {
    carrier[key] = value;
  },
};

export const kafkaHeaderGetter: TextMapGetter<KafkaHeaders> = {
  keys(carrier) {
    return Object.keys(carrier ?? {});
  },
  get(carrier, key) {
    const raw = carrier?.[key];
    if (raw === undefined) return undefined;
    const first = Array.isArray(raw) ? raw[0] : raw;
    if (first === undefined) return undefined;
    return Buffer.isBuffer(first) ? first.toString("utf8") : first;
  },
};

/** Reads a single header as a UTF-8 string (for non-tracing headers such as x-error-*). */
export function readHeader(headers: KafkaHeaders | undefined, key: string): string | undefined {
  const value = kafkaHeaderGetter.get(headers ?? {}, key);
  return Array.isArray(value) ? value[0] : value;
}
