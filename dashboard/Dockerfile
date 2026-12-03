FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app

WORKDIR /app

RUN pip install --no-cache-dir \
    "streamlit==1.67.0" \
    "plotly>=5.24.0,<6.0.0" \
    "pandas>=2.2.0,<3.0.0" \
    "pydeck>=0.9.1,<1.0.0" \
    "httpx>=0.27.2,<1.0.0"

COPY dashboard/ /app/dashboard/

RUN useradd --create-home --shell /bin/bash geosurge \
    && chown -R geosurge:geosurge /app

USER geosurge

EXPOSE 8501

CMD ["streamlit", "run", "dashboard/app.py", "--server.port", "8501", "--server.address", "0.0.0.0"]
