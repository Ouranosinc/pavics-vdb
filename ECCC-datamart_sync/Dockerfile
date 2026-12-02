FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /opt/eccc-datamart-sync
COPY pyproject.toml README.md eccc_rdps.py convert_grib2_to_nc.py convert_grib2_to_nc.conf ./
RUN pip install --no-cache-dir .

CMD ["eccc-rdps-convert"]
