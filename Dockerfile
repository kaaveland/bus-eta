FROM python:3.12-slim-bookworm
COPY --from=ghcr.io/astral-sh/uv:0.13.12 /uv /bin/

RUN apt-get update && apt-get upgrade -y \
    && rm -rf /var/lib/apt/lists/*

ADD pyproject.toml uv.lock /app/
ADD kollektivkart /app/kollektivkart/

WORKDIR /app
RUN uv sync --no-cache --frozen --no-dev --group=scripts

# Bake in the DuckDB extensions, so containers never download them at runtime.
# buildx runs this once per target platform, so each image gets matching
# binaries, and they match the duckdb version uv just installed.
ENV DUCKDB_EXTENSION_DIRECTORY=/app/duckdb_extensions
RUN /app/.venv/bin/python -c "import duckdb, os; \
db = duckdb.connect(config={'extension_directory': os.environ['DUCKDB_EXTENSION_DIRECTORY']}); \
db.execute('install ducklake; install sqlite; install spatial')" \
    && chmod -R a+rX "$DUCKDB_EXTENSION_DIRECTORY"

EXPOSE 8000
ENTRYPOINT ["/app/.venv/bin/gunicorn"]
