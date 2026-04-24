FROM python:3.12-slim

WORKDIR /app

COPY writer/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY writer/ ./writer/
COPY shared/ ./shared/

ENV PYTHONUNBUFFERED=1
ENV PYTHONPATH=/app

CMD ["python", "-m", "writer.main"]
