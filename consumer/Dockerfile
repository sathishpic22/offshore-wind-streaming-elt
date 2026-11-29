FROM python:3.11-slim

RUN apt-get update \
  && apt-get install -y --no-install-recommends gcc librdkafka-dev \
  && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY kafka_to_snowpipe.py .

CMD ["python", "-u", "kafka_to_snowpipe.py"]
