#!/bin/sh
set -e
MQTT_USER="${MQTT_USER:-user}"
MQTT_PASS="${MQTT_PASS:-pass}"
mosquitto_passwd -c -b /tmp/passwd "$MQTT_USER" "$MQTT_PASS"
chown mosquitto:mosquitto /tmp/passwd
chmod 600 /tmp/passwd
exec mosquitto -c /mosquitto/config/mosquitto.conf
