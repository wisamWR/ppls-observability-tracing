// Placeholder entry point. The Express app (POST /orders, GET /healthz) and
// the Kafka producer are implemented in stage T4.
import { createLogger } from "@ppls/shared";

createLogger("order-service").info("order-service scaffold OK");
