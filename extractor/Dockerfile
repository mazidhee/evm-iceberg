FROM python:3.12-slim

WORKDIR /app

COPY extractor/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY extractor/ ./extractor/
COPY shared/ ./shared/

ENV PYTHONUNBUFFERED=1
ENV PYTHONPATH=/app

CMD ["python", "-m", "extractor.main"]
