FROM python:3.12-slim

WORKDIR /app

COPY pyproject.toml README.md LICENSE ./
COPY sber_mock ./sber_mock

RUN pip install --no-cache-dir .

ENV SBER_MOCK_HOST=0.0.0.0 \
    SBER_MOCK_PORT=8080 \
    SBER_MOCK_DATA_DIR=/data

EXPOSE 8080

HEALTHCHECK --interval=10s --timeout=3s --start-period=5s --retries=3 \
  CMD python3 -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8080/_mock/health', timeout=2)" || exit 1

CMD ["sber-acquiring-mock", "--host", "0.0.0.0", "--port", "8080"]
