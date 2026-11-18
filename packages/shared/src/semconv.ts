// Attribute names used on spans.
//
// Stable attributes are re-exported from @opentelemetry/semantic-conventions.
// Messaging/Kafka attributes are still "incubating" upstream; the
// OpenTelemetry guidance is to copy incubating names locally instead of
// importing the unstable entry point. Names follow semantic conventions 1.45,
// where messaging.kafka.offset / messaging.kafka.message.key were replaced by
// kafka.offset / kafka.message.key.

export {
  ATTR_DEPLOYMENT_ENVIRONMENT_NAME,
  ATTR_ERROR_TYPE,
  ATTR_HTTP_REQUEST_METHOD,
  ATTR_HTTP_RESPONSE_STATUS_CODE,
  ATTR_HTTP_ROUTE,
  ATTR_SERVICE_NAME,
  ATTR_SERVICE_VERSION,
  ATTR_URL_PATH,
} from "@opentelemetry/semantic-conventions";

export const ATTR_MESSAGING_SYSTEM = "messaging.system";
export const ATTR_MESSAGING_OPERATION_TYPE = "messaging.operation.type";
export const ATTR_MESSAGING_OPERATION_NAME = "messaging.operation.name";
export const ATTR_MESSAGING_DESTINATION_NAME = "messaging.destination.name";
export const ATTR_MESSAGING_DESTINATION_PARTITION_ID = "messaging.destination.partition.id";
export const ATTR_MESSAGING_CONSUMER_GROUP_NAME = "messaging.consumer.group.name";
export const ATTR_KAFKA_MESSAGE_KEY = "kafka.message.key";
export const ATTR_KAFKA_OFFSET = "kafka.offset";

export const MESSAGING_SYSTEM_KAFKA = "kafka";
export const MESSAGING_OPERATION_TYPE_SEND = "send";
export const MESSAGING_OPERATION_TYPE_PROCESS = "process";

// Application-specific attributes.
export const ATTR_ORDER_ID = "order.id";
export const ATTR_APP_QUEUE_DELAY_MS = "app.queue_delay_ms";
