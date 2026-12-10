FROM python:3.11-slim

WORKDIR /app

RUN pip install --no-cache-dir --upgrade pip --index-url https://pypi.org/simple/ && \
    pip install --no-cache-dir -r requirements.txt --index-url https://pypi.org/simple/ && \
    mkdir -p /app/audio && chmod -R 755 /app

COPY . .

EXPOSE 5000

ENV FLASK_ENV=production
ENV WORKERS=2

HEALTHCHECK --interval=30s --timeout=10s --start-period=5s --retries=3 \
  CMD python -c "import requests; requests.get('http://localhost:5000/api/status', timeout=5)" || exit 1

CMD ["gunicorn", "--bind", "0.0.0.0:5000", "--workers", "2", "--timeout", "120", "app:app"]