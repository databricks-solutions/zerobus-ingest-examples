# Zerobus Mock Server image for the mock-server specs, with exact Python package versions.
# It installs the packages of ../zerobus_mock_server's default (test stage) build, from that folder's
# requirements.txt and requirements-test.txt, with spec/integration/mock-constraints.txt as pip
# constraints, and starts the mock server from that folder's src.
# Build from the plugin folder, with the parent example_clients folder as the build context:
#   docker build --network host -f spec/integration/mock-server.Dockerfile -t zerobus-mock-server:logstash-plugin ..
FROM python:3.12-slim@sha256:191083cdf6c7bda8c76158983163ead5d5cf7b77cf3033e805bb0f5296f51b4b
ARG PIP_INDEX_URL=https://pypi.org/simple
ENV PIP_NO_CACHE_DIR=1 PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app
COPY zerobus_mock_server/requirements.txt zerobus_mock_server/requirements-test.txt ./
COPY logstash_zerobus/spec/integration/mock-constraints.txt ./
RUN pip install --index-url "$PIP_INDEX_URL" -r requirements-test.txt -c mock-constraints.txt
COPY zerobus_mock_server/src ./src
RUN chmod -R a+rX /app
ENV PYTHONPATH=/app/src
EXPOSE 8443 50051
ENTRYPOINT ["python", "-m", "zerobus_mock_server"]
CMD ["--config", "/config/config.yaml"]
