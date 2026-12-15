FROM python:3.12-slim

LABEL org.opencontainers.image.version="0.2.0"
LABEL org.opencontainers.image.authors="Francis Charette-Migneault <francis.charette-migneault@luqia.ca>" \
      org.opencontainers.image.title="PAVICS Virtual Database" \
      org.opencontainers.image.description="PAVICS virtual database and climate dataset tools" \
      org.opencontainers.image.vendor="Ouranos Inc., Technologies Luqia" \
      org.opencontainers.image.source="https://github.com/Ouranosinc/pavics-vdb" \
      org.opencontainers.image.licenses="Apache-2.0"

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /opt/pavics-vdb
COPY . .
RUN pip install --no-cache-dir ".[eccc-datamart-sync]" \
    && groupadd --gid 1000 pavics \
    && useradd --uid 1000 --gid 1000 --create-home pavics \
    && chown pavics:pavics /opt/pavics-vdb

USER 1000:1000

CMD ["eccc-convert"]
