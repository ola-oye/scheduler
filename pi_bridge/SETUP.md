# BLE-to-MQTT Bridge — Setup on the Raspberry Pi

This assumes Mosquitto is already installed and running locally on the
Pi (as it was for the original WiFi/MQTT setup — nothing about the
broker itself needs to change).

## 1. Copy the files onto the Pi

Copy this whole `pi_bridge` folder to `/home/pi/pi_bridge` on the Pi
(via `scp`, a USB drive, `git`, whatever's convenient).

```bash
scp -r pi_bridge pi@<pi_ip>:/home/pi/pi_bridge
```

## 2. Install system-level Bluetooth dependencies

```bash
sudo apt update
sudo apt install -y python3-venv python3-pip bluetooth bluez
```

**Do NOT install the `mosquitto` package on the host.** It's easy to
reach for it out of habit when you want the `mosquitto_sub`/`mosquitto_pub`
command-line tools for testing — but `mosquitto` is the full **broker**
package, and it auto-starts a systemd service that binds port 1883
directly on the host. Since Mosquitto is already running *inside*
Docker (mapped to the same host port via `docker-compose.yml`'s
`ports: ["1883:1883"]`), installing the host package creates two
processes fighting over one port, and one of them silently loses.

If you just want the command-line test tools, install the separate,
broker-free package instead:
```bash
sudo apt install -y mosquitto-clients
```
This gives you `mosquitto_sub`/`mosquitto_pub` with no broker attached
at all — safe to have alongside the Docker container.

If you've already installed the full `mosquitto` package by mistake:
```bash
sudo systemctl stop mosquitto
sudo systemctl disable mosquitto
sudo systemctl mask mosquitto
sudo apt remove mosquitto
sudo apt install mosquitto-clients
cd ~/EdgeMed-AI-main && docker compose restart mosquitto
```

## 3. Create a virtual environment and install Python dependencies

```bash
cd /home/pi/pi_bridge
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
deactivate
```

## 4. Grant BLE scanning permission (important — common stumbling block)

`bleak` on Linux talks to `bluetoothd` over D-Bus, and BLE scanning
normally requires elevated privileges. Rather than running the whole
service as root, grant the specific capabilities it needs to the
venv's Python binary:

```bash
sudo setcap 'cap_net_raw,cap_net_admin+eip' /home/pi/pi_bridge/venv/bin/python3.*
```

(Use the exact interpreter binary in your venv — check with
`ls /home/pi/pi_bridge/venv/bin/python3*` if the wildcard above
doesn't match anything.)

## 5. Test it manually first, before wiring up systemd

```bash
cd /home/pi/pi_bridge
source venv/bin/activate
python3 ble_mqtt_bridge.py
```

You should see:
```
... Connected to local MQTT broker at localhost:1883
... Scanning for BLE device 'MON-OXI-001'...
... Found device at AA:BB:CC:DD:EE:FF, connecting...
... Connected and subscribed to notifications.
... Published to 'vitals': {"device_id": "MON-OXI-001", ...}
```

Confirm it's actually reaching Mosquitto, from another terminal:
```bash
mosquitto_sub -h localhost -t "vitals"
```

Once this works, `Ctrl+C` to stop the manual run before moving to the
systemd service (so they're not both trying to connect to the same BLE
device at once).

## 6. Install as a systemd service

```bash
sudo cp /home/pi/pi_bridge/ble-mqtt-bridge.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable ble-mqtt-bridge.service
sudo systemctl start ble-mqtt-bridge.service
```

## 7. Check it's running and view logs

```bash
sudo systemctl status ble-mqtt-bridge.service
sudo journalctl -u ble-mqtt-bridge.service -f
```

`-f` follows the log live — you should see the same connect/publish
lines as the manual test in step 5, now running unattended and
restarting automatically (`Restart=always` in the service file) if it
ever crashes or the Pi reboots.

## Troubleshooting

| Symptom | Likely cause |
|---|---|
| `PermissionError` / D-Bus access denied on scan | Step 4 (setcap) wasn't applied, or was applied to a different Python binary than the one systemd is actually running |
| Service starts then immediately exits | Check `journalctl -u ble-mqtt-bridge -n 50` for the actual Python traceback |
| "Device not found" repeating forever | ESP32 isn't advertising — check its own serial log for `[BLE] Advertising as "MON-OXI-001"`; also confirm the Pi's Bluetooth adapter is up with `hciconfig` or `bluetoothctl show` |
| Connects, but nothing appears on `mosquitto_sub` | Confirm Mosquitto is actually listening on `localhost:1883` — `sudo ss -tlnp \| grep 1883` |
