# Build the CA4 producer image. The same image runs at the edge site (Docker on a laptop, the real producer) and in the cluster (the smoke-test Job).
FROM python:3.11-slim

# Use /app as the working folder inside the container.
WORKDIR /app

# Install the Python library used to send messages to Kafka.
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy the producer program (producer.py), its two parts (spool.py: the events on disk, shipper.py: sending and retrying), the probe
# (probe.py: where does the connection break?), restcall.py (one call to the REST API through the tunnel), and the CSV file that it replays.
# The file name must match DATASET_FILE (edge/docker-compose.yml and the ConfigMap pipeline-config).
ARG DATASET_FILE=Friday-Morning-5000-mixed-bot.csv
COPY producer.py spool.py shipper.py probe.py restcall.py ./
COPY ${DATASET_FILE} .

# Run as a normal user with a fixed numeric ID (1000), so Kubernetes can verify "runAsNonRoot: true".
# /data is the spool (the events that wait for Kafka). It is created here and owned by the user, so a Docker volume mounted on it starts with the
# right owner, and the producer can write to it.
RUN useradd --uid 1000 --create-home appuser && mkdir /data && chown -R appuser /app /data
USER 1000
ENV SPOOL_DIR=/data

# The port where Prometheus reads the producer's numbers (PRODUCER_METRICS_PORT).
EXPOSE 8001

# Start the producer. With --trace-id it sends one test event and stops (the smoke test).
CMD ["python", "-u", "producer.py"]
