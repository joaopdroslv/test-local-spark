# The replay producer's image: Python + the producer's package only (boto3: no Java, no
# pyspark). Built from the repo root, where the uv workspace's lock is:
#   docker compose build producer
#
# Two stages: uv builds the venv in the first; the final image gets only the venv, not uv
# nor anything used to build it.

FROM python:3.13-slim-trixie AS build

COPY --from=ghcr.io/astral-sh/uv:0.13.8 /uv /bin/uv

# The venv outside the code folder; bytecode compiled now (faster start); never download a
# Python (the base image has one, the same as the final stage's)
ENV UV_PROJECT_ENVIRONMENT=/opt/venv \
    UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never

WORKDIR /app

# 1. Dependencies first, in a layer of their own: rebuilt when the lock changes, not on every
#    code change. --frozen: install exactly what uv.lock says (the root pyproject.toml makes
#    it a workspace; the other members' files aren't needed)
COPY pyproject.toml uv.lock ./
COPY sources/producer/pyproject.toml sources/producer/
RUN uv sync --frozen --no-dev --package rees46-producer --no-install-workspace

# 2. The producer itself, as a regular (non-editable) package: the venv is self-contained
COPY sources/producer/src sources/producer/src
RUN uv sync --frozen --no-dev --package rees46-producer --no-editable


FROM python:3.13-slim-trixie

COPY --from=build /opt/venv /opt/venv
ENV PATH=/opt/venv/bin:$PATH \
    PYTHONUNBUFFERED=1

# Not root. /state is where the position volume is mounted: a new named volume copies the
# owner of the image's folder, so the producer can write there
RUN useradd --system --no-create-home producer && mkdir /state && chown producer /state
USER producer

# Exec form, the console script itself: it is PID 1 and gets docker stop's SIGTERM directly
# (behind `uv run` or a shell, the signal would go to them instead)
CMD ["rees46-producer"]
