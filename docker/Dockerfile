FROM python:3.11-slim

LABEL maintainer="durrell.gemuh.a@gmail.com"
LABEL description="PECOS ETL Pipeline - Local EMR Simulation"
LABEL version="1.0.0"

# ── System dependencies ─────────────────────────────
RUN apt-get update && apt-get install -y \
    default-jdk \
    procps \
    curl \
    wget \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

# ── Java environment ────────────────────────────────
ENV JAVA_HOME=/usr/lib/jvm/default-java
ENV PATH="${JAVA_HOME}/bin:${PATH}"

# ── Working directory ───────────────────────────────
WORKDIR /app

# ── Install Python dependencies ─────────────────────
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# ── Copy project files ──────────────────────────────
COPY . .

# ── Create output directories ───────────────────────
RUN mkdir -p \
    data/output/clinicians \
    data/output/practices \
    data/output/canonical_providers \
    data/output/detail_tables \
    logs

# ── Environment variables ───────────────────────────
ENV PYTHONPATH=/app
ENV PYSPARK_PYTHON=python3
ENV PYSPARK_DRIVER_PYTHON=python3
ENV SPARK_LOCAL_IP=127.0.0.1

# ── Default command ─────────────────────────────────
CMD ["python", "state_machine/pipeline_orchestrator.py", \
     "--input", "state_machine/sample_input.json", \
     "--config", "config/pipeline_config.yaml"]