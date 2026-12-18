# Dev image: Python 3.12 + Java 17 (local Spark/Delta) + uv. Mount the repo at /workspace.
FROM python:3.12-slim-bookworm

COPY --from=ghcr.io/astral-sh/uv:0.11.6 /uv /uvx /usr/local/bin/

RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless make git procps \
    && rm -rf /var/lib/apt/lists/*

ENV UV_PROJECT_ENVIRONMENT=/opt/venv \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never \
    PATH=/opt/venv/bin:$PATH

# JAVA_HOME differs per arch (arm64 on Apple Silicon, amd64 elsewhere): normalise via a symlink.
RUN ln -sfn "$(dirname "$(dirname "$(readlink -f "$(command -v java)")")")" /usr/lib/jvm/default-java
ENV JAVA_HOME=/usr/lib/jvm/default-java

WORKDIR /workspace

# Dependencies only (layer cache); the project itself is installed editable at container start.
COPY pyproject.toml uv.lock README.md ./
RUN uv sync --frozen --no-install-project

CMD ["sleep", "infinity"]
