FROM python:3.11-slim-bookworm
WORKDIR /app
RUN pip install --no-cache-dir "confluent-kafka>=2.4,<3"
COPY simulator.py validator.py ./
CMD ["python", "simulator.py"]
