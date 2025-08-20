# Dockerfile for Building Sensor MQTT Simulator
FROM python:3.11-slim

# Install tini for proper signal handling
RUN apt-get update && apt-get install -y --no-install-recommends tini && rm -rf /var/lib/apt/lists/*

# Create non-root user
RUN useradd -m -u 10001 appuser

WORKDIR /app

# Dependencies
COPY requirements.txt /app/
RUN pip install --no-cache-dir -r /app/requirements.txt

# App code
COPY building_mqtt_sim.py /app/

# Drop privileges
USER appuser

# Optional default environment (can be overridden at runtime)
ENV MQTT_HOST=host.docker.internal         MQTT_PORT=1883         MQTT_USERNAME=         MQTT_PASSWORD=         MQTT_PREFIX=campus/buildingA         FLOORS=4         ZONES_PER_FLOOR=10         PUBLISH_INTERVAL_S=5         TZ_OFFSET_HOURS=0

ENTRYPOINT ["/usr/bin/tini","-g","--"]
CMD ["python","/app/building_mqtt_sim.py"]