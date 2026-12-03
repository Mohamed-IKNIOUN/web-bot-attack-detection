FROM python:3.11-slim

WORKDIR /app

COPY docker/producer/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY src/ /app/src/

ENV PYTHONPATH=/app
ENTRYPOINT ["python", "-m", "src.producer.simulator"]
