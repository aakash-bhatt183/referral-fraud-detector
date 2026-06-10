# Use official Python image
# We use the 'slim' version to keep the image size small
FROM python:3.9-slim-bullseye

# Install Java (Required for PySpark to run)
RUN apt-get update && \
    apt-get install -y default-jre-headless && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

# Set working directory
WORKDIR /app

# Copy requirements file
COPY requirements.txt .

# Install dependencies
RUN pip install --no-cache-dir -r requirements.txt

# Copy application code (your script and the data folder)
COPY . .

# Command to run the application
CMD ["sh", "-c", "python referral_script.py && python profiler.py"]