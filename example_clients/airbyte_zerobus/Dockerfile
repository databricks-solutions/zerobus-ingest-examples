# Airbyte destination image for Zerobus Ingest. Build: docker build -t destination-zerobus:0.1.1 .
FROM python:3.12-slim@sha256:191083cdf6c7bda8c76158983163ead5d5cf7b77cf3033e805bb0f5296f51b4b

ARG PIP_INDEX_URL=https://pypi.org/simple
WORKDIR /airbyte/integration_code
COPY pyproject.toml constraints.txt main.py ./
COPY destination_zerobus ./destination_zerobus
RUN pip install --no-cache-dir --index-url "$PIP_INDEX_URL" --constraint constraints.txt . \
 && chmod -R a+rX /airbyte \
 && useradd --uid 1000 --create-home airbyte
USER airbyte

ENV PYTHONUNBUFFERED=1
ENV AIRBYTE_ENTRYPOINT="python /airbyte/integration_code/main.py"
ENTRYPOINT ["python", "/airbyte/integration_code/main.py"]
LABEL io.airbyte.name=destination-zerobus
LABEL io.airbyte.version=0.1.1
