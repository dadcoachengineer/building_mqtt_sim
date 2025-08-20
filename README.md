# Building Sensor MQTT Simulator (Docker)

## Quick start (with bundled Mosquitto)
```bash
cd mqtt-building-sim-docker
# Build the simulator image
docker compose build
# Copy example env and tweak if desired
cp .env.example .env
# Launch broker + simulator
docker compose up -d
# Tail simulator logs
docker compose logs -f simulator
```

The simulator publishes under `MQTT_PREFIX` (default `campus/buildingA`).

## Use an external broker
- Set `MQTT_HOST` to your broker's host/IP (e.g., `host.docker.internal` on macOS/Windows or a LAN IP).
- Optionally set `MQTT_USERNAME` and `MQTT_PASSWORD`.
- Comment out the `mqtt` service and `depends_on` line in `docker-compose.yml`.

## Environment variables
- `MQTT_HOST` / `MQTT_PORT` / `MQTT_USERNAME` / `MQTT_PASSWORD`
- `MQTT_PREFIX` topic base (e.g., `campus/buildingA`)
- `FLOORS` (default 4), `ZONES_PER_FLOOR` (default 10)
- `PUBLISH_INTERVAL_S` (publish cadence, default 5s)
- `TZ_OFFSET_HOURS` (local-hour behavior; e.g. `-6` CST, `-5` CDT)
- `SEED` (optional, make runs reproducible)

## Health & Ops
- The container uses `tini` to handle signals; stop cleanly with `docker stop`.
- Logs show MQTT connect/disconnect plus a startup banner.
- Adjust publish rate or building size via `.env` without rebuilds.

## Topics (samples)
- `campus/buildingA/floor/f2/zone/z03/environment/temperature`
- `campus/buildingA/floor/f2/zone/z03/air/co2`
- `campus/buildingA/elevator/e1/floor`

## License
MIT