# Producer (and CV adapter mock mode). Build context: repository root.
FROM python:3.11.9-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 TZ=UTC PYTHONPATH=/opt/eventguard
RUN useradd --uid 1000 --create-home eventguard
WORKDIR /opt/eventguard

COPY producer/requirements.txt producer/requirements.txt
RUN pip install --no-cache-dir -r producer/requirements.txt

COPY producer producer
COPY cv_adapter cv_adapter

USER eventguard
CMD ["python", "-m", "producer.producer"]
