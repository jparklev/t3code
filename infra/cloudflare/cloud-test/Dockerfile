FROM node:24-slim AS node

# The machine Hand runs this stage alone: docker build --target python
FROM ghcr.io/astral-sh/uv:0.9.18-trixie-slim AS python
COPY requirements.txt /tmp/requirements.txt
RUN UV_PYTHON_INSTALL_DIR=/opt/python/base uv venv --no-cache --managed-python -p 3.13.11 /opt/python/venv \
  && uv pip install --no-cache --compile-bytecode --require-hashes \
    -p /opt/python/venv -r /tmp/requirements.txt \
  && /opt/python/venv/bin/python -m compileall -q /opt/python/base
COPY --chmod=0555 t3-python /opt/python/t3-python

FROM rust:1-slim

COPY --from=node /usr/local/bin/node /usr/local/bin/node
COPY --from=python /opt/python /opt/python

RUN chmod go-w /usr/local/cargo /usr/local/cargo/bin /usr/local/rustup \
  && mkdir -p /app \
  && chmod 0700 /app

COPY --chmod=0400 server.mjs commands.ts /app/

ENV PORT=8080
EXPOSE 8080

CMD ["node", "/app/server.mjs"]
