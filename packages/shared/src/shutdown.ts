// Graceful shutdown coordinator. Hooks run in reverse registration order
// (LIFO), so the tracer provider, registered first by initTelemetry(), is
// flushed last, after Kafka clients and the HTTP server have been closed and
// their final spans have ended.

type ShutdownHook = { name: string; fn: () => Promise<void> | void };

const hooks: ShutdownHook[] = [];
let shuttingDown: Promise<void> | undefined;
let handlersInstalled = false;

export function onShutdown(name: string, fn: () => Promise<void> | void): void {
  hooks.push({ name, fn });
}

export function shutdown(reason: string): Promise<void> {
  shuttingDown ??= (async () => {
    for (const hook of [...hooks].reverse()) {
      try {
        await hook.fn();
      } catch (err) {
        // The logger may already be closed; stderr is the last resort.
        console.error(`shutdown hook "${hook.name}" failed during ${reason}:`, err);
      }
    }
  })();
  return shuttingDown;
}

/** Installs SIGINT/SIGTERM handlers that run all hooks and then exit. */
export function installSignalHandlers(): void {
  if (handlersInstalled) return;
  handlersInstalled = true;
  for (const signal of ["SIGINT", "SIGTERM"] as const) {
    process.once(signal, () => {
      void shutdown(signal).finally(() => process.exit(0));
    });
  }
}
