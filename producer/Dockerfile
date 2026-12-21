FROM python:3.10-slim

WORKDIR /app

# Copy requirements from the local producer folder to the container
COPY requirements.txt .

RUN pip install --no-cache-dir -r requirements.txt

# Copy the actual script
COPY producer.py .

# Run the script
CMD ["python", "producer.py"]