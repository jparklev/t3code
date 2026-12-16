FROM node:24-slim AS node
FROM ghcr.io/astral-sh/uv:0.9.18-trixie-slim AS uv

FROM rust:1-slim

RUN apt-get update \
  && apt-get install -y --no-install-recommends \
    ca-certificates curl git build-essential pkg-config python3 \
  && rm -rf /var/lib/apt/lists/*

COPY --from=node /usr/local/bin/node /usr/local/bin/node
COPY --from=node /usr/local/lib/node_modules /usr/local/lib/node_modules
RUN ln -s /usr/local/lib/node_modules/npm/bin/npm-cli.js /usr/local/bin/npm \
  && ln -s /usr/local/lib/node_modules/npm/bin/npx-cli.js /usr/local/bin/npx \
  && ln -s /usr/local/lib/node_modules/corepack/dist/corepack.js /usr/local/bin/corepack \
  && corepack enable
COPY --from=uv /usr/local/bin/uv /usr/local/bin/uv
COPY --from=uv /usr/local/bin/uvx /usr/local/bin/uvx

RUN mkdir -p /app && chmod 0700 /app
COPY --chmod=0400 server.mjs commands.ts /app/

ENV PORT=8080
EXPOSE 8080

CMD ["node", "/app/server.mjs"]
