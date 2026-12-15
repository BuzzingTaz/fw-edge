#!/usr/bin/env bash
# Run on EACH Orin. Prints what the paper needs to report and checks dependencies.
echo "== $(hostname) =="
cat /etc/nv_tegra_release 2>/dev/null | head -1
dpkg-query -W -f='jetpack ${Version}\n' nvidia-jetpack 2>/dev/null
grep -m1 -i "model" /proc/device-tree/model 2>/dev/null; echo
free -h | awk 'NR==2{print "RAM:",$2}'
sudo -n nvpmodel -q 2>/dev/null || nvpmodel -q 2>/dev/null
echo "-- available power modes:"; grep -E "POWER_MODEL ID" /etc/nvpmodel.conf
echo "-- INA3221:"; ls /sys/bus/i2c/drivers/ina3221/*/hwmon/hwmon*/in1_input 2>/dev/null || echo "NOT FOUND"
echo "-- go: $(go version 2>&1)"
echo "-- trtexec: $(ls /usr/src/tensorrt/bin/trtexec 2>&1)"
python3 - <<'PY'
for m in ["tensorrt","ultralytics","grpc","cv2","numpy","torch"]:
    try:
        mod=__import__(m); print(f"-- py {m}: {getattr(mod,'__version__','ok')}")
    except Exception as e: print(f"-- py {m}: MISSING ({e.__class__.__name__})")
PY
echo "-- clock offset:"; timedatectl | grep -i -E "synchronized|NTP"
echo "-- sudo without password for nvpmodel/tc: $(sudo -n true 2>/dev/null && echo yes || echo NO)"
