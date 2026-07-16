#!/usr/bin/env python3
"""
ble_mqtt_bridge.py

Bridges the ESP32-C3 health monitor's BLE peripheral to the local
Mosquitto broker, so everything downstream of MQTT (the "vitals" topic)
keeps working exactly as it did when the ESP32 published directly over
WiFi/MQTT.

Role in the system:
    ESP32 (BLE peripheral) --notify--> this script (BLE central)
                                              |
                                        json.loads() / validate
                                              |
                                        paho-mqtt publish
                                              |
                                     Mosquitto (localhost:1883)
                                              |
                                        topic "vitals" (unchanged)

Chunk protocol (must match task_ble.cpp on the ESP32 exactly):
    Each BLE notification carries a 2-byte header followed by a UTF-8
    JSON fragment:
        byte 0: chunk index (0-based)
        byte 1: total chunk count
        byte 2..: fragment of the JSON payload

    A full JSON payload is often split across several notifications
    because it's larger than a single BLE ATT MTU. This script
    reassembles fragments by index until it has all of them, then
    parses the result as JSON.
"""

import asyncio
import json
import logging
import sys

from bleak import BleakClient, BleakScanner
import paho.mqtt.client as mqtt

# ═════════════════════════════════════════════════════════════
#  Configuration — MUST match include/config.h on the ESP32
# ═════════════════════════════════════════════════════════════
BLE_DEVICE_NAME = "MON-OXI-001"
BLE_CHARACTERISTIC_UUID = "7a5f1000-0002-4a2e-9c3f-1e2d3c4b5a69"

MQTT_BROKER = "localhost"
MQTT_PORT = 1883
MQTT_TOPIC_BASE = "vitals"   # backend subscribes to "vitals/#", expecting vitals/{device_id}
MQTT_CLIENT_ID = "ble_mqtt_bridge"

BLE_SCAN_TIMEOUT_S = 15.0
RECONNECT_DELAY_S = 5.0

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    stream=sys.stdout,
)
log = logging.getLogger("ble_mqtt_bridge")


# ═════════════════════════════════════════════════════════════
#  Chunk reassembly
# ═════════════════════════════════════════════════════════════
class Reassembler:
    """Reassembles indexed BLE notification fragments into one message.

    Defensive against a dropped/duplicate notification: if a chunk with
    index 0 arrives, that's treated as the start of a new batch and any
    incomplete previous batch is discarded (matches the ESP32 side,
    which only ever has one batch in flight at a time on its 10s
    notify cadence).
    """

    def __init__(self):
        self.chunks = {}
        self.total = None

    def add_chunk(self, data: bytes):
        if len(data) < 2:
            log.warning("Dropped notification: too short to contain a chunk header")
            return None

        idx, total = data[0], data[1]
        fragment = data[2:]

        if idx == 0 or self.total != total:
            # New batch starting, or a total-count mismatch mid-batch
            # (e.g. we missed the idx==0 chunk) — reset and start fresh.
            self.chunks = {}
            self.total = total

        self.chunks[idx] = fragment

        if len(self.chunks) == self.total:
            complete = b"".join(self.chunks[i] for i in range(self.total))
            self.chunks = {}
            self.total = None
            return complete

        return None


# ═════════════════════════════════════════════════════════════
#  MQTT
# ═════════════════════════════════════════════════════════════
def setup_mqtt() -> mqtt.Client:
    # paho-mqtt 2.x requires an explicit callback API version — this is a
    # breaking change from 1.x that a lot of older tutorials miss.
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=MQTT_CLIENT_ID)
    client.connect(MQTT_BROKER, MQTT_PORT, keepalive=60)
    client.loop_start()   # background thread handles reconnects/keepalive
    log.info("Connected to local MQTT broker at %s:%d", MQTT_BROKER, MQTT_PORT)
    return client


def process_message(raw: bytes, mqtt_client: mqtt.Client):
    try:
        parsed = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as e:
        log.warning("Discarding malformed reassembled message: %s", e)
        return

    device_id = parsed.get("device_id")
    if not device_id:
        log.warning("Discarding message with no device_id: %s", parsed)
        return

    # Backend (EdgeMed-AI / vitalwatch-backend) subscribes to "vitals/#"
    # and expects per-device sub-topics — see config.py's MQTT_TOPIC.
    topic = f"{MQTT_TOPIC_BASE}/{device_id}"
    payload = json.dumps(parsed)
    mqtt_client.publish(topic, payload)
    log.info("Published to '%s': %s", topic, payload)


# ═════════════════════════════════════════════════════════════
#  BLE central: scan, connect, subscribe, auto-reconnect forever
# ═════════════════════════════════════════════════════════════
async def run(mqtt_client: mqtt.Client):
    reassembler = Reassembler()

    def notification_handler(_sender, data: bytearray):
        complete = reassembler.add_chunk(bytes(data))
        if complete is not None:
            process_message(complete, mqtt_client)

    while True:
        try:
            log.info("Scanning for BLE device '%s'...", BLE_DEVICE_NAME)
            device = await BleakScanner.find_device_by_name(
                BLE_DEVICE_NAME, timeout=BLE_SCAN_TIMEOUT_S
            )

            if device is None:
                log.warning("Device not found, retrying in %.0fs...", RECONNECT_DELAY_S)
                await asyncio.sleep(RECONNECT_DELAY_S)
                continue

            log.info("Found device at %s, connecting...", device.address)
            async with BleakClient(device) as client:
                await client.start_notify(BLE_CHARACTERISTIC_UUID, notification_handler)
                log.info("Connected and subscribed to notifications.")

                while client.is_connected:
                    await asyncio.sleep(2.0)

                log.warning("BLE connection dropped.")

        except Exception as e:
            log.error("BLE error: %s", e)

        log.info("Reconnecting in %.0fs...", RECONNECT_DELAY_S)
        await asyncio.sleep(RECONNECT_DELAY_S)


def main():
    mqtt_client = setup_mqtt()
    try:
        asyncio.run(run(mqtt_client))
    except KeyboardInterrupt:
        log.info("Shutting down.")
    finally:
        mqtt_client.loop_stop()
        mqtt_client.disconnect()


if __name__ == "__main__":
    main()
