FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app

WORKDIR /app

RUN pip install --no-cache-dir \
    "fastapi>=0.115.0,<1.0.0" \
    "uvicorn[standard]>=0.32.0,<1.0.0" \
    "pydantic>=2.9.0,<3.0.0" \
    "pydantic-settings>=2.5.0,<3.0.0" \
    "sqlalchemy[asyncio]>=2.0.35,<3.0.0" \
    "asyncpg>=0.30.0,<1.0.0" \
    "psycopg2-binary>=2.9.10,<3.0.0" \
    "alembic>=1.14.0,<2.0.0" \
    "clickhouse-connect>=0.8.0,<1.0.0" \
    "confluent-kafka>=2.6.0,<3.0.0" \
    "prometheus-client>=0.21.0,<1.0.0" \
    "slowapi>=0.1.9,<1.0.0" \
    "scipy>=1.14.0,<2.0.0" \
    "httpx>=0.27.2,<1.0.0"

COPY alembic.ini /app/alembic.ini
COPY shared/ /app/shared/
COPY engine/ /app/engine/
COPY ad_sandbox/ /app/ad_sandbox/

RUN useradd --create-home --shell /bin/bash geosurge \
    && chown -R geosurge:geosurge /app

USER geosurge

EXPOSE 8000

CMD ["sh", "-c", "alembic upgrade head && uvicorn engine.main:app --host 0.0.0.0 --port 8000"]
