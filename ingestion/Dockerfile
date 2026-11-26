FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app

WORKDIR /app

RUN pip install --no-cache-dir \
    "pydantic>=2.9.0,<3.0.0" \
    "httpx>=0.27.2,<1.0.0" \
    "confluent-kafka>=2.6.0,<3.0.0"

COPY shared/ /app/shared/
COPY ingestion/ /app/ingestion/

RUN useradd --create-home --shell /bin/bash geosurge \
    && chown -R geosurge:geosurge /app

USER geosurge

CMD ["python", "-m", "ingestion.runner"]
