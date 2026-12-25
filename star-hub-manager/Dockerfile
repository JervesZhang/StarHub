# Use the bundled Dockerfile frontend; avoid a separate Docker Hub frontend pull.
ARG PYTHON_BASE=python:3.11-slim
ARG DEPENDENCIES_IMAGE=dependencies

# Install/resolve once, then publish this stage as a reusable dependency image.
FROM ${PYTHON_BASE} AS dependencies
ENV PIP_DISABLE_PIP_VERSION_CHECK=1
WORKDIR /opt/star-hub-manager-deps
ARG PIP_INDEX_URL=https://pypi.org/simple
COPY requirements.txt ./requirements.txt
RUN python -m pip install --no-cache-dir --index-url "${PIP_INDEX_URL}" -r requirements.txt \
    && python -m pip check \
    && python -m pip freeze --all > resolved-requirements.txt

# BuildKit skips the dependencies stage when an external image is supplied.
FROM ${DEPENDENCIES_IMAGE} AS runtime

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    STARHUB_MANAGER_HOST=0.0.0.0 \
    STARHUB_MANAGER_PORT=8080

WORKDIR /app

# Refuse a stale dependency image; text reads normalize Windows/Linux newlines.
COPY requirements.txt ./requirements.txt
RUN python -c "from pathlib import Path; import sys; baseline = Path('/opt/star-hub-manager-deps/requirements.txt').read_text(encoding='utf-8-sig'); current = Path('requirements.txt').read_text(encoding='utf-8-sig'); sys.exit(0 if baseline == current else 'requirements.txt changed: rebuild the dependencies image before packaging')" \
    && python -m pip check

COPY app ./app
COPY run.py ./run.py
COPY sql ./sql
COPY scripts ./scripts

# Reject binary/encrypted Python sources instead of shipping a broken image.
RUN python -m compileall -q /app/app /app/run.py /app/scripts \
    && groupadd --gid 10001 starhub \
    && useradd --uid 10001 --gid 10001 --no-create-home starhub \
    && mkdir -p /app/logs \
    && chown 10001:10001 /app/logs

USER 10001:10001
EXPOSE 8080

HEALTHCHECK --interval=30s --timeout=5s --start-period=60s --retries=3 \
    CMD python -c "import os, urllib.request; urllib.request.urlopen('http://127.0.0.1:' + os.environ.get('STARHUB_MANAGER_PORT', '8080') + '/health', timeout=3)" || exit 1

# One process only: lifespan starts scheduled background jobs.
CMD ["python", "run.py"]
