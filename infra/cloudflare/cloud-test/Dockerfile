FROM node:24-slim AS node
FROM rust:1-slim

COPY --from=node /usr/local/bin/node /usr/local/bin/node

RUN chmod go-w /usr/local/cargo /usr/local/cargo/bin /usr/local/rustup \
  && mkdir -p /app \
  && chmod 0700 /app

COPY --chmod=0400 server.mjs /app/server.mjs

ENV PORT=8080
EXPOSE 8080

CMD ["node", "/app/server.mjs"]
