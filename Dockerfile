# Use the official Spark image as the base
FROM apache/spark:3.5.3

# Switch to root user to install system updates and python libraries
USER root

# Optional: Upgrade pip to avoid warnings
RUN pip install --upgrade pip

# Install the Python libraries we need
# We list them here directly to keep it simple, or you can COPY requirements.txt
RUN pip install numpy pandas kafka-python pyspark

# Switch back to the default user 'spark' so the container runs safely
USER spark