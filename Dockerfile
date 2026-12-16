# syntax=docker/dockerfile:1
FROM python:3.12-slim AS base

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    TZ=Asia/Tehran

WORKDIR /app

# Install dependencies first so code changes don't invalidate this layer.
COPY pyproject.toml README.md ./
COPY src ./src
RUN pip install ".[gsheets,postgres,mysql]" \
 && useradd --create-home --uid 1000 flow \
 && mkdir -p /pipelines && chown flow /pipelines

USER flow
WORKDIR /pipelines

# Mount your pipeline folder at /pipelines and pass the YAML file name:
#   docker run --rm -v "$PWD:/pipelines" flowbridge run pipeline.yml
ENTRYPOINT ["flowbridge"]
CMD ["--help"]
