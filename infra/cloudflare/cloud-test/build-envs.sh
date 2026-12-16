#!/bin/sh
# Runs in the image build. Installs each staged uv.lock at /opt/python/envs/<sha256 of uv.lock>.
# Every group and extra goes in, so the lock alone decides the contents.
set -eu
for lock in /envs/*/uv.lock; do
  [ -e "$lock" ] || continue
  project=${lock%/uv.lock}
  digest=${project##*/}
  env=/opt/python/envs/$digest
  echo "$digest  $lock" | sha256sum -c -
  UV_PROJECT_ENVIRONMENT=$env uv sync --project "$project" --frozen --no-install-local \
    --all-groups --all-extras --compile-bytecode --link-mode copy -p /opt/python/venv/bin/python
  printf '{"uvLock":"%s","python":"%s","packages":%s}\n' "$digest" \
    "$("$env/bin/python" -I -c 'import platform; print(platform.python_version())')" \
    "$(uv pip list --format json -p "$env")" >"$env/manifest.json"
done
