#!/usr/bin/env python3
"""
Building Sensor MQTT Simulator
------------------------------
Simulates sensors for a highly connected 4-floor commercial building (25k sqft/floor)
and publishes telemetry to an MQTT broker.

Sensors per zone (defaults; adjustable):
- occupancy (count + presence)
- temperature (°C)
- humidity (%)
- tvoc (ppb)
- co2 (ppm)
- lighting status (on/off, dim %)
- hvac status (mode, cooling/heating %, fan %)
- automated shading (position %)
- noise (dBA)
- pm2_5 (µg/m³)
- door (open/closed) for key rooms
- elevator (per building, event-based states)

Topic schema (default; override with --topic-prefix):
  {prefix}/floor/{floor_id}/zone/{zone_id}/{sensor}
  {prefix}/elevator/{elevator_id}/{field}
Payloads are compact JSON including value, unit, and ISO8601 timestamp.

Requirements:
  pip install paho-mqtt

Examples:
  python building_mqtt_sim.py --host 127.0.0.1 --username test --password secret
  python building_mqtt_sim.py --host mqtt.example.com --tls --prefix campus/bldgA --zones-per-floor 12 --interval 3

Author: ChatGPT (GPT-5 Thinking)
License: MIT
"""
import argparse
import json
import math
import os
import random
import signal
import string
import sys
import threading
import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Dict, List, Optional, Tuple

try:
    import paho.mqtt.client as mqtt
except Exception as e:
    print("Error: paho-mqtt is required. Install with: pip install paho-mqtt", file=sys.stderr)
    raise

ISO8601 = "%Y-%m-%dT%H:%M:%S.%fZ"


# ---------- Helpers ----------

def now_utc() -> str:
    return datetime.utcnow().replace(tzinfo=timezone.utc).strftime(ISO8601)


def clamp(x: float, lo: float, hi: float) -> float:
    return max(lo, min(hi, x))


def lerp(a: float, b: float, t: float) -> float:
    return a + (b - a) * t


def daily_profile(hour: float, low: float, high: float, start: float, peak: float, end: float) -> float:
    """
    Simple daily bell profile between [start, peak, end] hours (24h, local-ish).
    Returns a multiplier in [low, high].
    """
    if hour < start or hour > end:
        return low
    if hour <= peak:
        t = (hour - start) / max(1e-9, (peak - start))
        return lerp(low, high, t)
    # descending
    t = (end - hour) / max(1e-9, (end - peak))
    return lerp(low, high, t)


def exp_decay(current: float, target: float, tau_s: float, dt_s: float) -> float:
    """Exponential approach to target with time constant tau_s."""
    if tau_s <= 0:
        return target
    alpha = 1 - math.exp(-dt_s / tau_s)
    return current + alpha * (target - current)


def jitter(pct: float) -> float:
    """Return a multiplicative factor ~N(1, pct)."""
    return random.normalvariate(1.0, pct)


def rand_id(n=4) -> str:
    return ''.join(random.choice(string.ascii_lowercase + string.digits) for _ in range(n))


# ---------- Models ----------

@dataclass
class ZoneConfig:
    zone_id: str
    area_sqft: float
    max_capacity: int
    has_windows: bool = True
    has_doors: bool = True


@dataclass
class ZoneState:
    occupancy: int = 0
    temp_c: float = 22.0
    rh_pct: float = 45.0
    co2_ppm: float = 450.0
    tvoc_ppb: float = 120.0
    lighting_on: bool = False
    dim_pct: int = 0
    hvac_mode: str = "auto"  # "cool", "heat", "off", "auto"
    hvac_cooling_pct: float = 0.0
    hvac_heating_pct: float = 0.0
    fan_pct: float = 0.0
    shade_pct: int = 0
    noise_dba: float = 40.0
    pm2_5_ugm3: float = 5.0
    door_open: bool = False


@dataclass
class ElevatorState:
    eid: str
    current_floor: int = 1
    target_floor: int = 1
    moving: bool = False
    direction: str = "idle"  # "up", "down", "idle"
    door_open: bool = False
    fault: Optional[str] = None


@dataclass
class BuildingConfig:
    name: str = "bldgA"
    floors: int = 4
    sqft_per_floor: int = 25000
    zones_per_floor: int = 10
    seed: Optional[int] = None
    timezone_offset_hours: int = 0  # local hour offset used for daily profiles (0 = UTC)
    # Sensor physics/behavior parameters
    base_outdoor_temp_c: float = 18.0
    outdoor_temp_day_amp: float = 9.0
    base_outdoor_rh: float = 55.0
    solar_noon: float = 12.5
    workday_start: float = 8.0
    workday_peak: float = 11.0
    workday_end: float = 18.0


class MqttClient:
    def __init__(self, host: str, port: int, username: Optional[str], password: Optional[str],
                 client_id: Optional[str], tls: bool, keepalive: int = 60):
        self.client = mqtt.Client(client_id=client_id or f"sim-{rand_id(6)}", clean_session=True, protocol=mqtt.MQTTv311)
        if username:
            self.client.username_pw_set(username=username, password=password)
        if tls:
            self.client.tls_set()  # default certs
        self.client.on_connect = self.on_connect
        self.client.on_disconnect = self.on_disconnect
        self.client.on_publish = self.on_publish
        self.host = host
        self.port = port
        self.keepalive = keepalive
        self.connected = threading.Event()

    # Callbacks
    def on_connect(self, client, userdata, flags, rc):
        if rc == 0:
            self.connected.set()
            print(f"[MQTT] Connected (rc={rc})")
        else:
            print(f"[MQTT] Connection failed (rc={rc})")

    def on_disconnect(self, client, userdata, rc):
        self.connected.clear()
        print(f"[MQTT] Disconnected (rc={rc})")

    def on_publish(self, client, userdata, mid):
        # could log if needed
        pass

    def start(self):
        self.client.connect(self.host, self.port, keepalive=self.keepalive)
        self.client.loop_start()

    def stop(self):
        try:
            self.client.loop_stop()
            self.client.disconnect()
        except Exception:
            pass

    def publish(self, topic: str, payload: dict, retain: bool = False, qos: int = 0):
        data = json.dumps(payload, separators=(",", ":"))
        self.client.publish(topic, data, qos=qos, retain=retain)


class BuildingSimulator:
    def __init__(self, cfg: BuildingConfig, mqtt_client: MqttClient, topic_prefix: str, interval_s: float):
        self.cfg = cfg
        self.mqtt = mqtt_client
        self.prefix = topic_prefix.rstrip("/")
        self.interval_s = max(0.5, interval_s)
        self.running = True
        self.zones: Dict[Tuple[int, str], ZoneState] = {}
        self.zone_cfgs: Dict[Tuple[int, str], ZoneConfig] = {}
        self.elevators: List[ElevatorState] = [ElevatorState(eid="e1")]
        self._init_building()

    # ---- Initialization ----
    def _init_building(self):
        random.seed(self.cfg.seed)
        sqft_per_zone = self.cfg.sqft_per_floor / self.cfg.zones_per_floor
        for f in range(1, self.cfg.floors + 1):
            for z in range(1, self.cfg.zones_per_floor + 1):
                zid = f"z{z:02d}"
                cap = max(4, int(sqft_per_zone // 125))  # ~1 person / 125 sqft
                has_windows = (z % 2 == 0)  # half perimeter zones
                self.zone_cfgs[(f, zid)] = ZoneConfig(zone_id=zid, area_sqft=sqft_per_zone, max_capacity=cap, has_windows=has_windows, has_doors=True)
                # varied starting temps by floor
                base_temp = 21.0 + (f - 1) * 0.2 + random.uniform(-0.5, 0.5)
                self.zones[(f, zid)] = ZoneState(temp_c=base_temp, rh_pct=45 + random.uniform(-3, 3), co2_ppm=420 + random.uniform(-20, 20))

    # ---- Environment Drivers ----
    def _local_hour(self) -> float:
        dt = datetime.utcnow() + timedelta(hours=self.cfg.timezone_offset_hours)
        return dt.hour + dt.minute / 60.0 + dt.second / 3600.0

    def _outdoor_conditions(self) -> Tuple[float, float, float]:
        """Return (temp_c, rh_pct, solar_irradiance W/m2 nominal)."""
        h = self._local_hour()
        # Diurnal outdoor temp wave
        temp = self.cfg.base_outdoor_temp_c + self.cfg.outdoor_temp_day_amp * math.sin(((h - 6) / 24) * 2 * math.pi)
        rh = clamp(self.cfg.base_outdoor_rh + 10 * math.cos(((h - 7) / 24) * 2 * math.pi), 25, 95)
        # Simple solar curve peaking at solar_noon
        width = 5.0
        solar = max(0.0, 800.0 * math.exp(-((h - self.cfg.solar_noon) ** 2) / (2 * width * width)))
        return temp, rh, solar

    def _workday_multiplier(self) -> float:
        h = self._local_hour()
        return daily_profile(h, low=0.1, high=1.0,
                             start=self.cfg.workday_start,
                             peak=self.cfg.workday_peak,
                             end=self.cfg.workday_end)

    # ---- Zone Physics ----
    def _step_zone(self, f: int, zid: str, zs: ZoneState, zc: ZoneConfig, dt: float):
        # Occupancy model: capacity scaled by workday, with stochasticity
        occ_mean = zc.max_capacity * self._workday_multiplier() * random.uniform(0.7, 1.1)
        # More people on floors 2-3 (typical core floors)
        floor_bias = 1.0 + 0.15 * (1 if f in (2, 3) else -0.3 if f in (1, 4) else 0)
        occ = int(clamp(random.gauss(occ_mean * floor_bias, max(1.0, occ_mean * 0.15)), 0, zc.max_capacity))
        # add stickiness (avoid wild jumps)
        zs.occupancy = int(0.6 * zs.occupancy + 0.4 * occ)

        # HVAC setpoints and modes
        cooling_sp = 23.0
        heating_sp = 20.0
        outdoor_t, outdoor_rh, solar = self._outdoor_conditions()

        # Lighting & shading
        daylight_lux_factor = clamp(solar / 800.0, 0.0, 1.0)
        want_light = (zs.occupancy > 0) and (daylight_lux_factor < (0.35 if zc.has_windows else 0.6))
        zs.lighting_on = want_light
        zs.dim_pct = 100 if want_light else max(0, int(40 * (1 - daylight_lux_factor)) if zc.has_windows else 0)

        # Automated shading: close more as solar increases (glare), but open when low solar
        shade_target = int(100 * clamp(daylight_lux_factor * (1.0 if zc.has_windows else 0.3), 0.0, 1.0))
        # Smooth shade movement
        zs.shade_pct = int(exp_decay(zs.shade_pct, shade_target, tau_s=120, dt_s=dt))

        # Thermal model: simple RC with internal gains (people + lights) and HVAC power
        internal_gain_w = 75 * zs.occupancy + (8 if zs.lighting_on else 0) * (zc.area_sqft / 100.0)  # rough watts
        solar_gain_w = 0.8 * solar * (0.5 if zs.shade_pct > 50 else 1.0) * (0.4 if not zc.has_windows else 1.0)
        heat_gain = (internal_gain_w + solar_gain_w) / 1000.0  # kW-equivalent
        # Effective hvac action as % power to reach setpoints
        if zs.temp_c > cooling_sp + 0.3:
            zs.hvac_mode = "cool"
            zs.hvac_cooling_pct = clamp((zs.temp_c - cooling_sp) * 12, 0, 100)
            zs.hvac_heating_pct = 0.0
        elif zs.temp_c < heating_sp - 0.3:
            zs.hvac_mode = "heat"
            zs.hvac_heating_pct = clamp((heating_sp - zs.temp_c) * 12, 0, 100)
            zs.hvac_cooling_pct = 0.0
        else:
            zs.hvac_mode = "auto"
            zs.hvac_cooling_pct = zs.hvac_heating_pct = 0.0

        zs.fan_pct = max(20.0, zs.hvac_cooling_pct, zs.hvac_heating_pct) if (zs.occupancy > 0) else 15.0

        # Update temperature: move toward equilibrium influenced by outdoor temp, gains, and HVAC
        # Base envelope conductance: more exchange for perimeter zones (with windows)
        envelope_tau = 1800 if zc.has_windows else 2400  # seconds
        # Equivalent HVAC cooling/heating effect (°C per second)
        hvac_cool_rate = -0.0035 * (zs.hvac_cooling_pct / 100.0)
        hvac_heat_rate = +0.0030 * (zs.hvac_heating_pct / 100.0)
        internal_gain_rate = 0.0004 * heat_gain  # small impact per second
        drift_target = outdoor_t if zs.occupancy == 0 else outdoor_t * 0.4 + (cooling_sp + heating_sp) * 0.3
        temp_eq = zs.temp_c + (drift_target - zs.temp_c) * 0.02  # pull slightly toward drift each step
        zs.temp_c = exp_decay(zs.temp_c, temp_eq, tau_s=envelope_tau, dt_s=dt)
        zs.temp_c += (hvac_cool_rate + hvac_heat_rate + internal_gain_rate) * dt

        # Humidity: approach supply RH when HVAC active, else toward outdoor
        supply_rh = 45.0
        rh_target = supply_rh if zs.fan_pct > 20 else outdoor_rh * 0.9 + zs.rh_pct * 0.1
        zs.rh_pct = clamp(exp_decay(zs.rh_pct, rh_target, tau_s=1800, dt_s=dt) + random.uniform(-0.1, 0.1), 20.0, 75.0)

        # CO2 and TVOC dynamics: people add, ventilation removes
        co2_outdoor = 420.0
        co2_gen_ppm_per_person_per_min = 18.0  # rough office generation
        removal = 0.06 + 0.005 * zs.fan_pct  # ventilation factor
        zs.co2_ppm = clamp(
            co2_outdoor + (zs.co2_ppm - co2_outdoor) * (1 - removal) + (co2_gen_ppm_per_person_per_min * zs.occupancy) * (dt / 60.0),
            380.0, 2500.0
        )
        tvoc_bg = 90.0
        tvoc_gen = 0.4 * zs.occupancy + (1.5 if zs.lighting_on else 0.2)
        zs.tvoc_ppb = clamp(tvoc_bg + (zs.tvoc_ppb - tvoc_bg) * (1 - (0.04 + 0.004 * zs.fan_pct)) + tvoc_gen, 50, 1500)

        # Noise: scales with occupancy and fan speed
        zs.noise_dba = clamp(38 + 0.08 * zs.occupancy + 0.05 * zs.fan_pct + random.uniform(-1.0, 1.0), 35, 75)

        # PM2.5: low indoors; spikes occasionally
        base_pm = 4 + 0.02 * zs.occupancy + 0.01 * zs.fan_pct
        if random.random() < 0.002:  # occasional spike (e.g., dust)
            base_pm += random.uniform(5, 15)
        zs.pm2_5_ugm3 = clamp(base_pm, 1, 80)

        # Door events: open/close probability based on occupancy transitions
        zs.door_open = random.random() < (0.03 if zs.occupancy > 0 else 0.005)

    # ---- Elevator Model ----
    def _step_elevator(self, ev: ElevatorState, dt: float):
        # Generate trips proportional to building occupancy proxy
        active_multiplier = self._workday_multiplier()
        # Chance to start a trip when idle
        if ev.direction == "idle" and random.random() < 0.15 * active_multiplier * (dt / 5.0):
            ev.target_floor = random.randint(1, self.cfg.floors)
            if ev.target_floor != ev.current_floor:
                ev.moving = True
                ev.direction = "up" if ev.target_floor > ev.current_floor else "down"
                ev.door_open = False

        # Move if in transit
        if ev.moving:
            # Assume 2 seconds per floor traveled
            travel_time_per_floor = 2.0
            # Accumulate progress in a simple way: move one floor per chunk of time
            # (We keep it simple without an internal clock—randomized completion)
            if random.random() < dt / travel_time_per_floor:
                if ev.direction == "up":
                    ev.current_floor += 1
                elif ev.direction == "down":
                    ev.current_floor -= 1

                if ev.current_floor == ev.target_floor:
                    ev.moving = False
                    ev.direction = "idle"
                    ev.door_open = True
        else:
            # Doors close after a short dwell
            if ev.door_open and random.random() < dt / 6.0:
                ev.door_open = False

        # Rare fault injection
        if ev.fault is None and random.random() < 1e-4:
            ev.fault = random.choice(["overheat", "door_obstruction", "controller_fault"])
        elif ev.fault and random.random() < 0.01:
            ev.fault = None

    # ---- Publishing ----
    def _pub_zone(self, f: int, zid: str, zs: ZoneState):
        base = f"{self.prefix}/floor/f{f}/zone/{zid}"
        ts = now_utc()
        pub = self.mqtt.publish
        def payload(val, unit=None, **extra):
            p = {"ts": ts, "value": val}
            if unit is not None:
                p["unit"] = unit
            if extra:
                p.update(extra)
            return p

        pub(f"{base}/occupancy/count", payload(zs.occupancy, "person"))
        pub(f"{base}/occupancy/presence", payload(zs.occupancy > 0, None))
        pub(f"{base}/environment/temperature", payload(round(zs.temp_c, 2), "°C"))
        pub(f"{base}/environment/humidity", payload(round(zs.rh_pct, 1), "%"))
        pub(f"{base}/air/co2", payload(int(zs.co2_ppm), "ppm"))
        pub(f"{base}/air/tvoc", payload(int(zs.tvoc_ppb), "ppb"))
        pub(f"{base}/air/pm2_5", payload(round(zs.pm2_5_ugm3, 1), "µg/m³"))
        pub(f"{base}/acoustics/noise", payload(round(zs.noise_dba, 1), "dBA"))
        pub(f"{base}/lighting/status", payload(zs.lighting_on, None, dim_pct=zs.dim_pct))
        pub(f"{base}/hvac/status", payload(zs.hvac_mode, None,
                                           cooling_pct=int(zs.hvac_cooling_pct),
                                           heating_pct=int(zs.hvac_heating_pct),
                                           fan_pct=int(zs.fan_pct)))
        pub(f"{base}/shading/position", payload(int(zs.shade_pct), "%"))
        pub(f"{base}/entry/door", payload(zs.door_open, None))

    def _pub_elevator(self, ev: ElevatorState):
        base = f"{self.prefix}/elevator/{ev.eid}"
        ts = now_utc()
        pub = self.mqtt.publish
        def payload(val, unit=None, **extra):
            p = {"ts": ts, "value": val}
            if unit is not None:
                p["unit"] = unit
            if extra:
                p.update(extra)
            return p
        pub(f"{base}/floor", payload(ev.current_floor, None))
        pub(f"{base}/moving", payload(ev.moving, None, direction=ev.direction))
        pub(f"{base}/door_open", payload(ev.door_open, None))
        pub(f"{base}/fault", payload(ev.fault or "", None))

    # ---- Loop ----
    def run(self):
        print(f"Starting simulation: {self.cfg.floors} floors, {self.cfg.zones_per_floor} zones/floor")
        last = time.time()
        while self.running:
            t = time.time()
            dt = max(0.5, t - last)
            last = t

            # Step zones
            for (f, zid), zs in self.zones.items():
                zc = self.zone_cfgs[(f, zid)]
                self._step_zone(f, zid, zs, zc, dt)
                self._pub_zone(f, zid, zs)

            # Step elevators (shared)
            for ev in self.elevators:
                self._step_elevator(ev, dt)
                self._pub_elevator(ev)

            time.sleep(self.interval_s)

    def stop(self):
        self.running = False


# ---------- CLI ----------

def parse_args() -> argparse.Namespace:
    env = os.environ
    p = argparse.ArgumentParser(description="Building Sensor MQTT Simulator")
    p.add_argument("--host", default=env.get("MQTT_HOST", "127.0.0.1"), help="MQTT broker host")
    p.add_argument("--port", type=int, default=int(env.get("MQTT_PORT", "1883")), help="MQTT broker port")
    p.add_argument("--username", default=env.get("MQTT_USERNAME"), help="MQTT username")
    p.add_argument("--password", default=env.get("MQTT_PASSWORD"), help="MQTT password")
    p.add_argument("--client-id", default=env.get("MQTT_CLIENT_ID"), help="MQTT client id (optional)")
    p.add_argument("--tls", action="store_true", default=env.get("MQTT_TLS", "false").lower() in ("1", "true", "yes"),
                   help="Enable TLS")
    p.add_argument("--prefix", default=env.get("MQTT_PREFIX", "campus/buildingA"), help="Topic prefix base")
    p.add_argument("--floors", type=int, default=int(env.get("FLOORS", "4")), help="Number of floors")
    p.add_argument("--zones-per-floor", type=int, default=int(env.get("ZONES_PER_FLOOR", "10")), help="Zones per floor")
    p.add_argument("--interval", type=float, default=float(env.get("PUBLISH_INTERVAL_S", "5")), help="Publish interval (s)")
    p.add_argument("--seed", type=int, default=int(env.get("SEED", "0")) if env.get("SEED") else None, help="Random seed for reproducibility")
    p.add_argument("--tz-offset", type=int, default=int(env.get("TZ_OFFSET_HOURS", "0")), help="Local hour offset for profiles")
    return p.parse_args()


def main():
    args = parse_args()
    cfg = BuildingConfig(
        floors=args.floors,
        zones_per_floor=args.zones_per_floor,
        seed=args.seed,
        timezone_offset_hours=args.tz_offset,
    )
    mqtt_client = MqttClient(
        host=args.host, port=args.port,
        username=args.username, password=args.password,
        client_id=args.client_id,
        tls=args.tls, keepalive=60,
    )
    mqtt_client.start()

    # Wait briefly for connection (non-fatal if not connected yet)
    mqtt_client.connected.wait(timeout=5)

    sim = BuildingSimulator(cfg=cfg, mqtt_client=mqtt_client, topic_prefix=args.prefix, interval_s=args.interval)

    # Graceful shutdown
    def handle_sig(sig, frame):
        print("Stopping...")
        sim.stop()
    signal.signal(signal.SIGINT, handle_sig)
    signal.signal(signal.SIGTERM, handle_sig)

    try:
        sim.run()
    finally:
        mqtt_client.stop()


if __name__ == "__main__":
    main()
