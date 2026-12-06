# order-service image (compose profile "app", used for the EC2 deployment).
# Build context: repository root, e.g.
#   docker build -f services/order-service/Dockerfile .
#
# Stage 1 compiles the shared package and this service with tsc.
# Stage 2 installs production dependencies only and copies the compiled
# output. @confluentinc/kafka-javascript downloads a prebuilt librdkafka
# binary during "npm ci" (glibc base image, so no compiler is needed).

FROM node:24.23.0-trixie-slim AS build
WORKDIR /app
COPY package.json package-lock.json .npmrc tsconfig.base.json ./
COPY packages/shared/package.json packages/shared/
COPY services/order-service/package.json services/order-service/
COPY services/notification-service/package.json services/notification-service/
COPY scripts/package.json scripts/
RUN npm ci --workspace packages/shared --workspace services/order-service --include-workspace-root
COPY packages/shared/ packages/shared/
COPY services/order-service/ services/order-service/
RUN npx tsc -b services/order-service

FROM node:24.23.0-trixie-slim
ENV NODE_ENV=production
WORKDIR /app
COPY package.json package-lock.json .npmrc ./
COPY packages/shared/package.json packages/shared/
COPY services/order-service/package.json services/order-service/
COPY services/notification-service/package.json services/notification-service/
COPY scripts/package.json scripts/
RUN npm ci --omit=dev --workspace packages/shared --workspace services/order-service \
  && npm cache clean --force
COPY --from=build /app/packages/shared/dist packages/shared/dist
COPY --from=build /app/services/order-service/dist services/order-service/dist
USER node
WORKDIR /app/services/order-service
EXPOSE 5000
HEALTHCHECK --interval=10s --timeout=3s --start-period=20s --retries=3 \
  CMD ["node", "-e", "fetch(`http://127.0.0.1:${process.env.PORT ?? 5000}/healthz`).then((r) => process.exit(r.ok ? 0 : 1), () => process.exit(1))"]
CMD ["node", "dist/index.js"]
