FROM python:3.10-slim

WORKDIR /app

# Install system dependencies if needed (none strictly required for these pure python libs, but good practice)
# Install system dependencies
# River requires Rust to build from source if no wheel is found
RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc \
    build-essential \
    rustc \
    cargo \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy source code into a package directory
COPY . ./fraud_detection

# Set python path so we can resolve fraud_detection as a module
ENV PYTHONPATH=/app

# Default command (overridden in compose)
CMD ["python", "-m", "fraud_detection.scripts.run_all"]
