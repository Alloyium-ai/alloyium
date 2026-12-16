# === Build stage: install dependencies ===
FROM python:3.12-slim@sha256:5b5fe805d367f8f5a359ded6ab2652b7f9a206453ee6ee789c0045ba6ec15016 AS builder

# Install build dependencies for pykeepass (lxml needs libxml2)
RUN apt-get update && \
    apt-get install -y --no-install-recommends \
        gcc \
        libxml2-dev \
        libxslt1-dev \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /build

COPY requirements.lock .
RUN pip install --no-cache-dir --prefix=/install --require-hashes -r requirements.lock


# === Production stage: lean runtime image ===
FROM python:3.12-slim@sha256:5b5fe805d367f8f5a359ded6ab2652b7f9a206453ee6ee789c0045ba6ec15016 AS production

# Install only runtime libs (no compiler)
RUN apt-get update && \
    apt-get install -y --no-install-recommends \
        libxml2 \
        libxslt1.1 \
        curl \
    && rm -rf /var/lib/apt/lists/*

# Create non-root user
RUN adduser --system --no-create-home --group vault

# Copy installed packages from builder
COPY --from=builder /install /usr/local

WORKDIR /app

# Copy only production source code (no tests)
COPY vault_engine.py vault_api.py vault_auth.py vault_client.py audit_logger.py ./
COPY scripts/ scripts/
RUN mkdir -p /data/vault && chown vault:vault /data/vault

# Switch to non-root user
USER vault

# Bind to 127.0.0.1 inside container - use network_mode: host in compose
CMD ["python", "-m", "uvicorn", "vault_api:app", "--host", "127.0.0.1", "--port", "8484", "--workers", "1"]


# === Test stage: includes dev dependencies and tests ===
FROM python:3.12-slim@sha256:5b5fe805d367f8f5a359ded6ab2652b7f9a206453ee6ee789c0045ba6ec15016 AS test
RUN adduser --system --no-create-home --group vault

RUN apt-get update && \
    apt-get install -y --no-install-recommends \
        gcc \
        libxml2-dev \
        libxslt1-dev \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY requirements.lock requirements-dev.txt ./
RUN pip install --no-cache-dir --require-hashes -r requirements.lock && pip install --no-cache-dir -r requirements-dev.txt

COPY vault_engine.py vault_api.py vault_auth.py vault_client.py audit_logger.py ./
COPY conftest.py pytest.ini ./
COPY scripts/ scripts/
RUN mkdir -p /data/vault && chown vault:vault /data/vault
COPY tests/ tests/

CMD ["pytest", "-q", "tests/"]
