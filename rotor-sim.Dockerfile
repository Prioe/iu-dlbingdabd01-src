# hadolint global ignore=DL3018
FROM ghcr.io/astral-sh/uv:python3.12-alpine

RUN apk add --no-cache coreutils curl jq

WORKDIR /app

COPY tools/simulate_rotor.py .

# Pre-install any dependencies declared in the script header
# (this speeds up startup by caching the venv)
RUN uv sync --script /app/simulate_rotor.py

ENV PYTHONUNBUFFERED=1

ENTRYPOINT ["/app/simulate_rotor.py"]
