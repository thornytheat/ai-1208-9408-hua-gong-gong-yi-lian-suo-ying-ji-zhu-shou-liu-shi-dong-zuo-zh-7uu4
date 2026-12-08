FROM python:3.11-slim

WORKDIR /app

ENV PYTHONPATH=/app/src \
    PYTHONUNBUFFERED=1 \
    APP_DATA_DIR=/tmp/chem_interlock_stream_data

COPY pyproject.toml requirements.txt README.md ./
COPY src/ ./src/
COPY tests/ ./tests/
COPY configs/ ./configs/
COPY fixtures/ ./fixtures/
COPY docs/ ./docs/

EXPOSE 8000

CMD ["python3", "-m", "chem_interlock_stream.cli", "serve", "--host", "0.0.0.0", "--port", "8000"]
