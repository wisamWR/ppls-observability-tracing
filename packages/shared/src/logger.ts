// Structured JSON logging (design section 7).
//
// The pino mixin runs on every log call and reads the *active* span from the
// OpenTelemetry context, so trace_id / span_id are attached automatically and
// never passed by hand. Logging outside a span simply omits those fields.

import { isSpanContextValid, trace } from "@opentelemetry/api";
import { pino, type Logger } from "pino";
import type { LogLevel } from "./config.js";

export type { Logger } from "pino";

export function createLogger(serviceName: string, level: LogLevel = "info"): Logger {
  return pino({
    level,
    // Replace pino's default pid/hostname bindings with the service name.
    base: { service: serviceName },
    timestamp: pino.stdTimeFunctions.isoTime,
    formatters: {
      // Emit "level":"info" instead of the numeric level.
      level: (label) => ({ level: label }),
    },
    mixin() {
      const spanContext = trace.getActiveSpan()?.spanContext();
      if (!spanContext || !isSpanContextValid(spanContext)) return {};
      return {
        trace_id: spanContext.traceId,
        span_id: spanContext.spanId,
        trace_flags: spanContext.traceFlags.toString(16).padStart(2, "0"),
      };
    },
  });
}
