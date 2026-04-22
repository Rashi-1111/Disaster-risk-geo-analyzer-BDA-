"""
Central configuration for the Real-Time Disaster Risk Prediction project.

Keep values simple and local-friendly so the project is easy to run on a
college laptop while still following a production-style layout.
"""

import os


# Kafka settings
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "disaster-events")


# NASA EONET API endpoint
EONET_EVENTS_API = os.getenv(
    "EONET_EVENTS_API",
    "https://eonet.gsfc.nasa.gov/api/v3/events",
)


# Producer settings
POLL_INTERVAL_SECONDS = int(os.getenv("POLL_INTERVAL_SECONDS", "20"))
API_TIMEOUT_SECONDS = int(os.getenv("API_TIMEOUT_SECONDS", "15"))
SIMULATED_EVENT_COUNT = int(os.getenv("SIMULATED_EVENT_COUNT", "5"))


# Spark settings
SPARK_APP_NAME = os.getenv(
    "SPARK_APP_NAME",
    "RealTimeDisasterRiskPrediction",
)
SPARK_MASTER = os.getenv("SPARK_MASTER", "local[*]")
CHECKPOINT_DIR = os.getenv("CHECKPOINT_DIR", "./checkpoints/disaster_risk")
OUTPUT_DIR = os.getenv("OUTPUT_DIR", "./output/disaster_risk_csv")


# Streaming settings
WINDOW_DURATION = os.getenv("WINDOW_DURATION", "10 minutes")
WATERMARK_DURATION = os.getenv("WATERMARK_DURATION", "5 minutes")
TRIGGER_INTERVAL = os.getenv("TRIGGER_INTERVAL", "20 seconds")


# ML settings
KMEANS_K = int(os.getenv("KMEANS_K", "3"))
KMEANS_SEED = int(os.getenv("KMEANS_SEED", "42"))
KMEANS_MAX_ITER = int(os.getenv("KMEANS_MAX_ITER", "20"))


# Logging
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO")
