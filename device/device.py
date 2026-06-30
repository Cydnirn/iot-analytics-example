#!/usr/bin/env python3
"""
Dummy IoT Device Simulator

Publishes simulated temperature and humidity sensor readings
to AWS IoT Core via MQTT at a configurable interval.

Usage:
    python device.py
"""

import argparse
import configparser
import datetime
import json
import logging
import random
import signal
import sys
import time

from awscrt import mqtt
from awsiot import mqtt_connection_builder

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%S",
)
log = logging.getLogger("device")

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
DEFAULT_CONFIG = "device_config.json"


def load_config(path: str) -> dict:
    """Load and validate device configuration from an INI-style JSON file."""
    config = configparser.ConfigParser()
    config.read(path)

    section = config["DEFAULT"]
    required = [
        "endpoint",
        "cert_path",
        "private_key_path",
        "root_ca_path",
        "topic",
    ]

    for key in required:
        if key not in section:
            log.error("Missing required config key: %s", key)
            sys.exit(1)

    return {
        "thing_name": section.get("thing_name", "DummyDevice"),
        "client_id": section.get("client_id", "dummyDevice"),
        "endpoint": section["endpoint"],
        "cert_path": section["cert_path"],
        "private_key_path": section["private_key_path"],
        "root_ca_path": section["root_ca_path"],
        "topic": section["topic"],
        "interval_seconds": int(section.get("interval_seconds", "10")),
        "temperature_range": (
            float(section.get("temp_min", "20.0")),
            float(section.get("temp_max", "40.0")),
        ),
        "humidity_range": (
            float(section.get("humidity_min", "50.0")),
            float(section.get("humidity_max", "90.0")),
        ),
    }


# ---------------------------------------------------------------------------
# Signal handling for graceful shutdown
# ---------------------------------------------------------------------------
_shutdown = False


def _handle_signal(signum, frame):
    global _shutdown
    log.info("Received signal %s, shutting down...", signum)
    _shutdown = True


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
def main():
    parser = argparse.ArgumentParser(description="Dummy IoT Device Simulator")
    parser.add_argument(
        "-c",
        "--config",
        default=DEFAULT_CONFIG,
        help=f"Path to config file (default: {DEFAULT_CONFIG})",
    )
    args = parser.parse_args()

    cfg = load_config(args.config)

    # Register signal handlers
    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    # Build MQTT connection
    log.info("Connecting to IoT endpoint: %s", cfg["endpoint"])
    mqtt_connection = mqtt_connection_builder.mtls_from_path(
        endpoint=cfg["endpoint"],
        cert_filepath=cfg["cert_path"],
        pri_key_filepath=cfg["private_key_path"],
        ca_filepath=cfg["root_ca_path"],
        client_id=cfg["client_id"],
        clean_session=False,
        keep_alive_secs=30,
    )

    connect_future = mqtt_connection.connect()
    connect_future.result()
    log.info("Connected successfully. Publishing to topic: %s", cfg["topic"])

    # Publish loop
    while not _shutdown:
        temp_min, temp_max = cfg["temperature_range"]
        hum_min, hum_max = cfg["humidity_range"]

        payload = {
            "device_id": cfg["thing_name"],
            "timestamp": datetime.datetime.utcnow().isoformat() + "Z",
            "temperature": round(random.uniform(temp_min, temp_max), 2),
            "humidity": round(random.uniform(hum_min, hum_max), 2),
        }

        mqtt_connection.publish(
            topic=cfg["topic"],
            payload=json.dumps(payload),
            qos=mqtt.QoS.AT_LEAST_ONCE,
        )
        log.info(
            "Published | temp=%.2f°C | humidity=%.2f%%",
            payload["temperature"],
            payload["humidity"],
        )

        # Sleep in small increments so we can respond to shutdown signals quickly
        for _ in range(cfg["interval_seconds"]):
            if _shutdown:
                break
            time.sleep(1)

    log.info("Disconnecting...")
    disconnect_future = mqtt_connection.disconnect()
    disconnect_future.result()
    log.info("Shutdown complete.")


if __name__ == "__main__":
    main()
