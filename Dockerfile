FROM python:3.13-slim

WORKDIR /app

# Install uv for deterministic dependency sync
COPY --from=ghcr.io/astral-sh/uv:latest /uv /usr/local/bin/uv

COPY pyproject.toml uv.lock README.md ./
RUN uv sync --frozen --no-dev

COPY src ./src
COPY tests ./tests
COPY docs ./docs

ENV PORT=8501
EXPOSE 8501

# Auto-bootstraps the 60-day DuckDB benchmark on first start and serves
# the live Upload + DuckDB SQL Workbench + Pipeline Terminal dashboard.
CMD ["sh", "-c", "uv run --no-sync python -m src.dashboard.server --host 0.0.0.0 --port ${PORT:-8501}"]
