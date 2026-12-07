FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app/src \
    SRI_HOST=0.0.0.0 \
    SRI_PORT=8000 \
    SRI_DB_PATH=/app/data/subsea_rov_index.sqlite3 \
    SRI_POLICY_PATH=/app/configs/rov_deck_policy.json \
    SRI_SWELL_PATH=/app/configs/swell_thresholds.json \
    SRI_EXPORT_DIR=/app/data/exports

WORKDIR /app

COPY pyproject.toml requirements.txt README.md ./
COPY configs ./configs
COPY sample_data ./sample_data
COPY docs ./docs
COPY src ./src
COPY tests ./tests

RUN mkdir -p /app/data /app/data/exports

EXPOSE 8000

HEALTHCHECK --interval=10s --timeout=3s --start-period=3s --retries=3 \
    CMD python3 -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8000/healthz', timeout=2).read()"

CMD ["python3", "-m", "subsea_rov_index.server"]
