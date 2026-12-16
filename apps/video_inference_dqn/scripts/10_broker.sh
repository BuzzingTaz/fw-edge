#!/usr/bin/env bash
# MQTT broker (Mosquitto) on nvidia1 (node1), port 1884. Usage: bash scripts/10_broker.sh start|stop|status
# Uses the mosquitto binary if installed (sudo apt-get install -y mosquitto),
# otherwise the eclipse-mosquitto:2 Docker image.
cd "$(dirname "$0")/.."
CONF="$PWD/scripts/mosquitto.conf"
case ${1:-status} in
  start)
    if command -v mosquitto >/dev/null; then
      pgrep -f "mosquitto -c $CONF" >/dev/null || nohup mosquitto -c "$CONF" > mosquitto.log 2>&1 &
    else
      docker rm -f aset-mosquitto >/dev/null 2>&1
      docker run -d --name aset-mosquitto --network host -v "$CONF":/mosquitto/config/mosquitto.conf:ro eclipse-mosquitto:2 >/dev/null
    fi
    sleep 1; bash "$0" status ;;
  stop)
    pkill -f "mosquitto -c $CONF"; docker rm -f aset-mosquitto >/dev/null 2>&1; echo "broker stopped" ;;
  status)
    if (ss -ltn 2>/dev/null || netstat -ltn) | grep -q ":1884 "; then echo "broker listening on :1884"; else echo "broker NOT running"; fi ;;
esac
