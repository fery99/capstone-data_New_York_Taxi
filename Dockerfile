# New York Taxi ETL pipeline image.
FROM python:3.12-slim

# Working directory inside the container (matches the volume mounts in compose).
WORKDIR /app

# Install Python dependencies first so this layer is cached across rebuilds.
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy the application code and automation scripts.
COPY app/ ./app/
COPY scripts/ ./scripts/
RUN chmod +x scripts/run_pipeline.sh

# Default command: run the full automated pipeline.
CMD ["bash", "scripts/run_pipeline.sh"]
