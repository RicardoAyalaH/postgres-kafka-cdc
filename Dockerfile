# One image for the pipeline's Node processes (consumer, slot monitor, generator); each
# Compose service picks its script with `command`.
#
# bookworm-slim: Debian (glibc), which the Kafka client's prebuilt native binary is
# known to load on (CI checks it on Ubuntu). Alpine (musl) wasn't tried.
FROM node:24-bookworm-slim

WORKDIR /app

# Dependencies first, so editing src/ doesn't invalidate the npm ci layer.
# --omit=dev: no TypeScript or Vitest; Node 24 runs the .ts files by stripping types.
COPY package.json package-lock.json ./
RUN npm ci --omit=dev && npm cache clean --force

COPY tsconfig.json ./
COPY src ./src

# The image's unprivileged user. /app/logs is where Compose mounts the trace directory.
RUN mkdir -p /app/logs && chown node:node /app/logs
USER node

# Exec form: node is PID 1 and receives SIGTERM from `docker stop` directly (a shell
# in between wouldn't forward it). Services override this with their own script.
CMD ["node", "src/check-kafka-client.ts"]
