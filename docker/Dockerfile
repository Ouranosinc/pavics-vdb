FROM python:3.12-slim

LABEL org.opencontainers.image.version="0.1.0"

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /opt/pavics-vdb
COPY . .
RUN pip install --no-cache-dir ".[eccc-datamart-sync]"

CMD ["eccc-convert"]
