FROM python:3.12-slim AS drover-builder

WORKDIR /app

COPY --from=ghcr.io/astral-sh/uv:latest /uv /uvx /bin/

RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc \
    git \
    libc6-dev \
    && rm -rf /var/lib/apt/lists/*

COPY pyproject.toml uv.lock LICENSE ./
RUN uv sync --frozen --no-dev --extra service --no-install-project

COPY drover/ ./drover/
RUN uv sync --frozen --no-dev --extra service

FROM python:3.12-slim AS drover-helm
ARG TARGETARCH
RUN apt-get update && apt-get install -y --no-install-recommends curl ca-certificates \
    && rm -rf /var/lib/apt/lists/*
RUN set -eu; \
    case "$TARGETARCH" in \
      amd64) sha=258e830a9e613c8a7a302d6059b4bb3b9758f2f3e1bb8ea0d707ce10a9a72fea ;; \
      arm64) sha=5ea2d6bc2cda3f8edf985e028809f5a9278f404fb8ab24044de9b7cb9b79a691 ;; \
      *) exit 1 ;; \
    esac; \
    tarball="helm-v3.20.2-linux-$TARGETARCH.tar.gz"; \
    curl -fsSL "https://get.helm.sh/$tarball" -o /tmp/helm.tar.gz; \
    echo "$sha  /tmp/helm.tar.gz" | sha256sum -c -; \
    tar -xzf /tmp/helm.tar.gz -C /tmp "linux-$TARGETARCH/helm"; \
    install -m 0755 "/tmp/linux-$TARGETARCH/helm" /usr/local/bin/helm

FROM python:3.12-slim AS drover-runtime

WORKDIR /app

COPY --from=drover-builder /app/.venv /app/.venv
COPY pyproject.toml uv.lock LICENSE ./
COPY drover/ ./drover/

RUN apt-get update && apt-get install -y --no-install-recommends curl \
    && rm -rf /var/lib/apt/lists/* \
    && python -m compileall -q drover \
    && adduser --disabled-password --gecos "" appuser \
    && adduser appuser root \
    && chown -R appuser:appuser /app

ENV PATH="/app/.venv/bin:$PATH"

USER appuser

FROM drover-runtime AS drover-api
CMD ["uvicorn", "drover.main:app", "--host", "0.0.0.0", "--port", "8011", "--no-proxy-headers"]

FROM drover-runtime AS drover-worker
COPY --from=drover-helm /usr/local/bin/helm /usr/local/bin/helm
CMD ["python", "-m", "drover.worker"]
