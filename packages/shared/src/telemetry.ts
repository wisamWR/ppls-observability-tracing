// OpenTelemetry SDK initialisation (design section 6.1).
//
// Manual instrumentation only: no instrumentation packages are registered.
// The SDK is wired by hand so the propagation steps stay explicit:
//   - Resource with service.name / service.version / deployment.environment.name
//   - TracerProvider + BatchSpanProcessor + OTLP gRPC exporter (SDK 3.x API:
//     span processors are passed through the constructor options)
//   - W3CTraceContextPropagator as the global propagator
//   - AsyncLocalStorageContextManager so the active span follows async/await

import {
  context,
  diag,
  DiagConsoleLogger,
  DiagLogLevel,
  propagation,
  trace,
  type Tracer,
} from "@opentelemetry/api";
import { AsyncLocalStorageContextManager } from "@opentelemetry/context-async-hooks";
import { W3CTraceContextPropagator } from "@opentelemetry/core";
import { OTLPTraceExporter } from "@opentelemetry/exporter-trace-otlp-grpc";
import { defaultResource, resourceFromAttributes } from "@opentelemetry/resources";
import { BatchSpanProcessor, TracerProvider } from "@opentelemetry/sdk-trace";
import {
  ATTR_DEPLOYMENT_ENVIRONMENT_NAME,
  ATTR_SERVICE_NAME,
  ATTR_SERVICE_VERSION,
} from "./semconv.js";
import { installSignalHandlers, onShutdown } from "./shutdown.js";

export interface TelemetryOptions {
  serviceName: string;
  serviceVersion: string;
  deploymentEnv: string;
  otlpEndpoint: string;
}

export interface Telemetry {
  tracer: Tracer;
  provider: TracerProvider;
  /** Flushes buffered spans and stops the exporter. Safe to call once. */
  shutdown(): Promise<void>;
}

let initialised: Telemetry | undefined;

export function initTelemetry(options: TelemetryOptions): Telemetry {
  if (initialised) return initialised;

  // Surface exporter problems (e.g. Jaeger unreachable) on stderr.
  diag.setLogger(new DiagConsoleLogger(), DiagLogLevel.WARN);

  // service.name is what Jaeger lists under "Service". The name passed to
  // getTracer() below is only the instrumentation scope.
  const resource = defaultResource().merge(
    resourceFromAttributes({
      [ATTR_SERVICE_NAME]: options.serviceName,
      [ATTR_SERVICE_VERSION]: options.serviceVersion,
      [ATTR_DEPLOYMENT_ENVIRONMENT_NAME]: options.deploymentEnv,
    }),
  );

  const exporter = new OTLPTraceExporter({ url: options.otlpEndpoint });
  const provider = new TracerProvider({
    resource,
    spanProcessors: [new BatchSpanProcessor({ exporter })],
  });

  context.setGlobalContextManager(new AsyncLocalStorageContextManager().enable());
  propagation.setGlobalPropagator(new W3CTraceContextPropagator());
  trace.setGlobalTracerProvider(provider);

  let shutdownPromise: Promise<void> | undefined;
  const shutdown = () => (shutdownPromise ??= provider.shutdown());

  // Registered first, so it runs last (hooks are LIFO).
  onShutdown("telemetry", shutdown);
  installSignalHandlers();

  initialised = {
    tracer: trace.getTracer(options.serviceName, options.serviceVersion),
    provider,
    shutdown,
  };
  return initialised;
}
