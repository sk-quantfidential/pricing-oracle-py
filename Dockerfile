# syntax=docker/dockerfile:1
# Pricing Oracle image for the Dev stack (crypto-credit-dev-env). The gateways are private git dependencies, so the
# build reads a GitHub token from a BuildKit secret (id github_token); it never lands in a layer or the image.
# The full python image has git, which uv needs for git sources; the runtime stage stays slim.
FROM python:3.14 AS build
RUN pip install --no-cache-dir "uv>=0.9,<0.10"
ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy UV_PYTHON_DOWNLOADS=never UV_PROJECT_ENVIRONMENT=/app/.venv
WORKDIR /app
COPY pyproject.toml uv.lock ./
RUN --mount=type=secret,id=github_token,required=false \
    if [ -s /run/secrets/github_token ]; then \
      git config --global url."https://x-access-token:$(cat /run/secrets/github_token)@github.com/".insteadOf "https://github.com/"; \
    fi \
    && uv sync --frozen --no-dev --no-install-project \
    && rm -f /root/.gitconfig
COPY README.md ./
COPY src ./src
RUN uv sync --frozen --no-dev --no-editable

FROM python:3.14-slim
# uv checks the version in the build stage only, and this image is a separate download.
RUN python -c "import sys; sys.exit(sys.version_info < (3, 14, 11))"
RUN useradd --system --uid 10001 --home-dir /var/lib/app --create-home app \
    && install -d -o app -g app /var/lib/app/data
COPY --from=build /app/.venv /app/.venv
ENV PATH=/app/.venv/bin:$PATH PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 \
    PO_HOST=0.0.0.0 PO_CANDLE_DB_PATH=/var/lib/app/data/candles.sqlite3
WORKDIR /var/lib/app
USER app
EXPOSE 8100
CMD ["python", "-m", "pricing_oracle.main"]
