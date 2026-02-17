# Use official Apache Spark image
FROM apache/spark:3.5.0-python3

USER root

# Install system dependencies
RUN apt-get update && \
    apt-get install -y --no-install-recommends \
      curl \
      wget \
      ca-certificates && \
    rm -rf /var/lib/apt/lists/*

# Pre-install Python packages (including API deps)
RUN pip install --no-cache-dir \
      delta-spark==3.2.0 \
      pymongo==4.10.1 \
      python-dotenv==1.0.1 \
      requests==2.32.3 \
      pydantic==2.10.6 \
      fastapi==0.124.4 \
      uvicorn==0.33.0

# Create working directory
WORKDIR /opt/project

# Copy application code
COPY spark-jobs /opt/project/spark-jobs
COPY scripts /opt/project/scripts
COPY api /opt/project/api

# Set Python path
ENV PYTHONPATH="/opt/project/spark-jobs:/opt/project/api:${PYTHONPATH}"

# Fix permissions for spark user
RUN chmod -R 777 /opt/project && \
    mkdir -p /home/spark/.ivy2 /home/spark/.m2 /home/spark/.local && \
    chmod -R 777 /home/spark/.ivy2 /home/spark/.m2 /home/spark/.local && \
    chmod -R 777 /opt/spark

USER 185

CMD ["sleep", "infinity"]
