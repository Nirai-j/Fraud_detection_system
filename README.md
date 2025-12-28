# Fraud Detection Project

A real-time fraud detection system using Spark and streaming data.

## Project Structure

- **data/**: Drop your PaySim CSV here
- **docker-compose.yml**: Infrastructure configuration
- **producer/**: Data producer service
  - `producer.py`: Python script to replay data
  - `requirements.txt`: Producer dependencies
- **spark-job/**: Spark jobs
  - `train_model.py`: Batch training
  - `stream_detect.py`: Real-time inference

## Getting Started

TODO: Add setup instructions
