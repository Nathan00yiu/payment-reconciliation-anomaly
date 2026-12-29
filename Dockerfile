FROM python:3.13-slim

WORKDIR /app

# Install uv for deterministic dependency sync
COPY --from=ghcr.io/astral-sh/uv:latest /uv /usr/local/bin/uv

COPY pyproject.toml uv.lock README.md ./
RUN uv sync --frozen --no-dev

COPY src ./src
COPY tests ./tests
COPY docs ./docs

CMD ["uv", "run", "--no-sync", "python", "-m", "src.pipeline"]
