# notification-service image (compose profile "app", used for the EC2 deployment).
# Build context: repository root, e.g.
#   docker build -f services/notification-service/Dockerfile .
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
RUN npm ci --workspace packages/shared --workspace services/notification-service --include-workspace-root
COPY packages/shared/ packages/shared/
COPY services/notification-service/ services/notification-service/
RUN npx tsc -b services/notification-service

FROM node:24.23.0-trixie-slim
ENV NODE_ENV=production
WORKDIR /app
COPY package.json package-lock.json .npmrc ./
COPY packages/shared/package.json packages/shared/
COPY services/order-service/package.json services/order-service/
COPY services/notification-service/package.json services/notification-service/
COPY scripts/package.json scripts/
RUN npm ci --omit=dev --workspace packages/shared --workspace services/notification-service \
  && npm cache clean --force
COPY --from=build /app/packages/shared/dist packages/shared/dist
COPY --from=build /app/services/notification-service/dist services/notification-service/dist
USER node
WORKDIR /app/services/notification-service
CMD ["node", "dist/index.js"]
