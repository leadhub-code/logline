# The uv image is a named stage, not a `COPY --from=<image>` reference, so that
# Dependabot, which only reads FROM lines, keeps it up to date.
FROM ghcr.io/astral-sh/uv:0.13.10 AS uv

FROM python:3.14-slim

COPY --from=uv /uv /uvx /bin/

WORKDIR /src

# Install dependencies first, in their own layer, so changing the source does
# not invalidate the cached dependency install.
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-dev --no-install-project --extra otel

# Then copy the source and install the project itself, as a built wheel rather
# than an editable install, so the image runs the packaged code. LICENSE is
# required because pyproject declares license-files = ["LICENSE"], which
# uv_build validates while building the project.
COPY README.md LICENSE ./
COPY src ./src
RUN uv sync --frozen --no-dev --no-editable --extra otel

ENV PATH="/src/.venv/bin:$PATH"

ENTRYPOINT ["logline-server"]
