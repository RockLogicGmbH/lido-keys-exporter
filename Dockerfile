# syntax=docker/dockerfile:1

FROM python:3.15-slim AS builder

ARG POETRY_VERSION=2.1.3
ENV PIP_NO_CACHE_DIR=1 PIP_DISABLE_PIP_VERSION_CHECK=1 POETRY_NO_INTERACTION=1
# Poetry lives in its own environment, so it is not part of the image.
RUN python -m venv /opt/poetry \
    && /opt/poetry/bin/pip install "poetry==${POETRY_VERSION}" \
    && python -m venv /opt/venv
ENV VIRTUAL_ENV=/opt/venv PATH="/opt/venv/bin:$PATH"

WORKDIR /build
# Dependencies come from poetry.lock, so the image has the versions that were tested and audited.
COPY pyproject.toml poetry.lock README.md ./
RUN /opt/poetry/bin/poetry check --lock \
    && /opt/poetry/bin/poetry install --only main --no-root
COPY src ./src
# pip is not needed at runtime and is left out of the image.
RUN pip install --no-deps . \
    && python -m pip uninstall -y pip

FROM python:3.15-slim

ARG VERSION=dev
ARG REVISION=unknown
LABEL org.opencontainers.image.title="lido-keys-exporter" \
      org.opencontainers.image.description="Prometheus exporter for deposits, Lido exit requests and EIP-7002 triggered withdrawals of Lido validator keys" \
      org.opencontainers.image.version="${VERSION}" \
      org.opencontainers.image.revision="${REVISION}"

COPY --from=builder /opt/venv /opt/venv
ENV PATH="/opt/venv/bin:$PATH" \
    PYTHONUNBUFFERED=1 \
    LKE_CONFIG=/opt/app/config.yaml

# Security updates that are newer than the base image; pip is removed as in the builder.
RUN apt-get update \
    && apt-get upgrade -y \
    && rm -rf /var/lib/apt/lists/* \
    && /usr/local/bin/python -m pip uninstall -y --root-user-action=ignore pip

RUN groupadd --gid 2000 app \
    && useradd --uid 2000 --gid 2000 --no-create-home --shell /usr/sbin/nologin app \
    && mkdir -p /opt/app/data \
    && chown -R 2000:2000 /opt/app/data

WORKDIR /opt/app
VOLUME /opt/app/data
EXPOSE 9800
USER 2000:2000

ENTRYPOINT ["python", "-m", "src"]
