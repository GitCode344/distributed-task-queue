FROM python:3.12-slim AS base

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

RUN apt-get update \
    && apt-get install -y --no-install-recommends --only-upgrade libzstd1 libssl3t64 openssl openssl-provider-legacy libc-bin libc6 login.defs passwd \
    && rm -rf /var/lib/apt/lists/*

RUN groupadd --gid 10001 appuser \
    && useradd --uid 10001 --gid 10001 \
       --create-home --shell /usr/sbin/nologin appuser

COPY requirements.txt ./

RUN python -m pip install -r requirements.txt \
    && python -m pip check

COPY app/ ./app/
COPY worker/ ./worker/
COPY migrations/ ./migrations/
COPY alembic.ini ./

FROM base AS testing

COPY requirements-dev.txt ./

RUN python -m pip install -r requirements-dev.txt \
    && python -m pip check \
    && mkdir -p /app/test-artifacts \
    && chown appuser:appuser /app/test-artifacts

COPY tests/ ./tests/
COPY pytest.ini ./
COPY .coveragerc ./

ENV COVERAGE_FILE=/app/test-artifacts/.coverage

USER 10001:10001

CMD ["python", "-m", "pytest", "-q", "-W", "error"]

FROM base AS runtime

USER 10001:10001

EXPOSE 8000

CMD ["python", "-m", "uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
