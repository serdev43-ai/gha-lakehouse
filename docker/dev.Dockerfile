# Dev image: Python 3.12 + Java 17 (local Spark/Delta) + uv. Mount the repo at /workspace.
FROM python:3.12-slim-bookworm

COPY --from=ghcr.io/astral-sh/uv:0.11.6 /uv /uvx /usr/local/bin/

RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless make git procps curl ca-certificates \
    && rm -rf /var/lib/apt/lists/*

ENV UV_PROJECT_ENVIRONMENT=/opt/venv \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never \
    PATH=/opt/venv/bin:$PATH

# JAVA_HOME differs per arch (arm64 on Apple Silicon, amd64 elsewhere): normalise via a symlink.
RUN ln -sfn "$(dirname "$(dirname "$(readlink -f "$(command -v java)")")")" /usr/lib/jvm/default-java
ENV JAVA_HOME=/usr/lib/jvm/default-java

# Databricks CLI (bundles), pinned and checksum-verified (SHA256SUMS of the GitHub release).
ARG DATABRICKS_CLI_VERSION=1.32.0
ARG DATABRICKS_CLI_SHA256_AMD64=38a6bce684f088bbbaa2c101dcf61855bc0bb2bf890e292aac2369fd0f7e3e2f
ARG DATABRICKS_CLI_SHA256_ARM64=9eb083b62c5528de1f9f3f611c5b1aa75624a0e56cc8015d0db0b1efde9100f7
RUN set -eu; arch="$(dpkg --print-architecture)"; \
    case "$arch" in amd64) sum="$DATABRICKS_CLI_SHA256_AMD64";; arm64) sum="$DATABRICKS_CLI_SHA256_ARM64";; \
      *) echo "unsupported arch $arch"; exit 1;; esac; \
    f="databricks_cli_${DATABRICKS_CLI_VERSION}_linux_${arch}.tar.gz"; \
    curl -fsSL -o "/tmp/$f" "https://github.com/databricks/cli/releases/download/v${DATABRICKS_CLI_VERSION}/$f"; \
    echo "$sum  /tmp/$f" | sha256sum -c -; \
    tar -xzf "/tmp/$f" -C /usr/local/bin databricks; rm "/tmp/$f"; databricks --version

WORKDIR /workspace

# Dependencies only (layer cache); the project itself is installed editable at container start.
COPY pyproject.toml uv.lock README.md ./
RUN uv sync --frozen --no-install-project

CMD ["sleep", "infinity"]
