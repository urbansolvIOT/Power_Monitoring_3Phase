#!/usr/bin/env python3
import time
import json
import os

from datetime import datetime
from pathlib import Path

from pymodbus.client import ModbusSerialClient
from pymodbus.payload import BinaryPayloadDecoder
from pymodbus.constants import Endian

from influxdb import InfluxDBClient
import paho.mqtt.client as mqtt

# =========================
# MODBUS CONFIG
# =========================
PORT = "/dev/ttyUSB0"
SLAVE_IDS = [1, 2]            # test satu slave: [1] atau [2]
BAUDRATE = 9600
PARITY = "N"                  # kalau meter kamu EVEN: "E"
STOPBITS = 1
BYTESIZE = 8
TIMEOUT = 1.0

# delay antar slave (start aman)
INTER_SLAVE_DELAY_SEC = 0.25  # kalau masih error naikkan 0.35

# warmup setelah connect port
WARMUP_AFTER_CONNECT_SEC = 0.5

# =========================
# SCALING (boleh beda per slave)
# =========================
V_SCALE = 100.0
PF_SCALE = 1000.0
P_SCALE = 1.0
I_SCALE = 1000.0


# =========================
# REGISTER BLOCK
# =========================
BASE_START = 50514
BASE_END   = 50542
BASE_COUNT_16 = (BASE_END - BASE_START + 2)

# =========================
# KWH PERSIST
# =========================
STATE_FILE = "kwh_state_dual.json"
COUNT_EXPORT_AS_NEGATIVE = False

# =========================
# INFLUXDB 1.x CONFIG
# =========================
INFLUX_HOST = "localhost"
INFLUX_PORT = 8086
INFLUX_DB   = "power3phase"
MEASUREMENT = "socomec"

# =========================
# MQTT CONFIG
# =========================
MQTT_HOST = "206.237.97.19"
MQTT_PORT = 1883
MQTT_USER = "urbansolv"
MQTT_PASS = "letsgosolv"

MQTT_BASE_TOPICS = {
    1: "powermeter-3fasa/device-1/data",
    2: "powermeter-3fasa/device-2/data",
    3: "powermeter-3fasa/device-3/data",
    4: "powermeter-3fasa/device-4/data",
}

# =========================
# TIMING
# =========================
SAMPLE_PERIOD_SEC = 1.0       # loop cepat supaya kWh akurat (dt-based)
INFLUX_PERIOD_SEC = 60.0
STATE_SAVE_SEC    = 10.0

# =========================
# HEARTBEAT (watchdog)
# =========================
HEARTBEAT = Path("/tmp/socomec_mqtt_heartbeat")


# =========================
# HELPERS
# =========================
def decode_u32(regs):
    d = BinaryPayloadDecoder.fromRegisters(regs, Endian.BIG, Endian.BIG)
    return d.decode_32bit_uint()

def decode_s32(regs):
    d = BinaryPayloadDecoder.fromRegisters(regs, Endian.BIG, Endian.BIG)
    return d.decode_32bit_int()

def get2(r, addr):
    i = addr - BASE_START
    return [r[i], r[i + 1]]

def load_state():
    if os.path.exists(STATE_FILE):
        try:
            with open(STATE_FILE, "r") as f:
                s = json.load(f)
            k = s.get("kwh_total", {})
            # normalize keys to int
            return {int(sid): float(val) for sid, val in k.items()}
        except Exception:
            pass
    return {}

def save_state(kwh_total_by_slave: dict):
    tmp = STATE_FILE + ".tmp"
    payload = {"kwh_total": {str(k): float(v) for k, v in kwh_total_by_slave.items()}}
    with open(tmp, "w") as f:
        json.dump(payload, f)
    os.replace(tmp, STATE_FILE)

def ensure_influx_db(influx: InfluxDBClient, dbname: str):
    try:
        dbs = influx.get_list_database()
        if not any(d.get("name") == dbname for d in dbs):
            influx.create_database(dbname)
            print(f"[Influx] Database created: {dbname}")
        influx.switch_database(dbname)
    except Exception as e:
        print(f"[Influx] WARNING ensure db gagal: {e}")

def pub_num(mqttc: mqtt.Client, topic: str, value: float, prec: int = 2, retain: bool = True):
    payload = f"{value:.{prec}f}"
    info = mqttc.publish(topic, payload, qos=1, retain=retain)
    if info.rc != mqtt.MQTT_ERR_SUCCESS:
        print(f"[MQTT] PUBLISH FAIL rc={info.rc} topic={topic}")
    else:
        info.wait_for_publish(timeout=2.0)

def serial_flush(modbus: ModbusSerialClient):
    """
    Flush buffer serial supaya switching slave tidak nyangkut oleh sisa bytes.
    Ini sering jadi penyebab 'expected at least 4 bytes (0 received)' di mode multi-slave.
    """
    try:
        ser = getattr(modbus, "socket", None)
        if ser is None:
            return
        if hasattr(ser, "reset_input_buffer"):
            ser.reset_input_buffer()
        if hasattr(ser, "reset_output_buffer"):
            ser.reset_output_buffer()
    except Exception:
        pass

def mark_heartbeat():
    try:
        HEARTBEAT.write_text(datetime.utcnow().isoformat())
    except Exception as e:
        print(f"[HB] gagal tulis heartbeat: {e}")


# =========================
# MQTT CALLBACKS
# =========================
mqtt_connected = False

def on_connect(client, userdata, flags, reason_code, properties=None):
    global mqtt_connected
    mqtt_connected = (reason_code == 0)
    print(f"[MQTT] on_connect rc={reason_code}")

    if mqtt_connected:
        for sid in SLAVE_IDS:
            base = MQTT_BASE_TOPICS.get(sid, f"powermeter-3fasa/device-{sid}/data")
            client.publish(f"{base}/test", "online", qos=1, retain=True)
            print(f"[MQTT] test publish -> {base}/test = online")

def on_disconnect(client, userdata, reason_code, properties=None):
    global mqtt_connected
    mqtt_connected = False
    print(f"[MQTT] on_disconnect rc={reason_code}")

def main():
    # ===== state per slave =====
    kwh_total = load_state()
    for sid in SLAVE_IDS:
        kwh_total.setdefault(sid, 0.0)

    # ===== influx =====
    influx = InfluxDBClient(host=INFLUX_HOST, port=INFLUX_PORT)
    ensure_influx_db(influx, INFLUX_DB)

    # ===== mqtt =====
    mqttc = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="powermeter-3fasa-dual-final")
    mqttc.username_pw_set(MQTT_USER, MQTT_PASS)
    mqttc.on_connect = on_connect
    mqttc.on_disconnect = on_disconnect
    mqttc.reconnect_delay_set(min_delay=1, max_delay=10)

    try:
        mqttc.connect(MQTT_HOST, MQTT_PORT, keepalive=60)
        mqttc.loop_start()
    except Exception as e:
        print(f"[MQTT] WARNING gagal connect awal: {e}")

    # ===== modbus =====
    modbus = ModbusSerialClient(
        port=PORT,
        baudrate=BAUDRATE,
        parity=PARITY,
        stopbits=STOPBITS,
        bytesize=BYTESIZE,
        timeout=TIMEOUT,
    )

    if not modbus.connect():
        print(f"[Modbus] Gagal connect di {PORT}")
        return

    time.sleep(WARMUP_AFTER_CONNECT_SEC)
    serial_flush(modbus)

    print("Running... Ctrl+C to stop")
    for sid in SLAVE_IDS:
        print(f"Start kWh slave {sid} (saved) = {kwh_total[sid]:.6f}")

    last_t = {sid: time.time() for sid in SLAVE_IDS}
    last_state_save = time.time()
    last_influx = time.time()

    kwh_inc_1m = {sid: 0.0 for sid in SLAVE_IDS}
    last_vals = {sid: {} for sid in SLAVE_IDS}

    try:
        while True:
            loop_start = time.time()
            now = time.time()

            for idx, sid in enumerate(SLAVE_IDS):
                # flush sebelum request (penting untuk multi-slave)
                serial_flush(modbus)

                try:
                    rr = modbus.read_holding_registers(address=BASE_START, count=BASE_COUNT_16, slave=sid)
                except Exception as e:
                    print(f"[Modbus] slave={sid} exception: {e}")
                    time.sleep(INTER_SLAVE_DELAY_SEC)
                    continue

                t_read = time.time()

                if rr is None or rr.isError():
                    print(f"[Modbus] slave={sid} fail: {rr}")
                    time.sleep(INTER_SLAVE_DELAY_SEC)
                    continue

                r = rr.registers

                # decode 
                V12 = decode_u32(get2(r, 50514)) / V_SCALE
                V23 = decode_u32(get2(r, 50516)) / V_SCALE
                V31 = decode_u32(get2(r, 50518)) / V_SCALE

                V1  = decode_u32(get2(r, 50520)) / V_SCALE
                V2  = decode_u32(get2(r, 50522)) / V_SCALE
                V3  = decode_u32(get2(r, 50524)) / V_SCALE

                I1  = decode_u32(get2(r, 50528)) / I_SCALE
                I2  = decode_u32(get2(r, 50530)) / I_SCALE
                I3  = decode_u32(get2(r, 50532)) / I_SCALE
                In  = decode_u32(get2(r, 50534)) / I_SCALE

                P_w = decode_s32(get2(r, 50536)) / P_SCALE
                Q   = decode_s32(get2(r, 50538)) / P_SCALE
                S   = decode_u32(get2(r, 50540)) / P_SCALE
                PF  = decode_s32(get2(r, 50542)) / PF_SCALE

                vals = {
                    "v12": float(V12), "v23": float(V23), "v31": float(V31),
                    "v1":  float(V1),  "v2":  float(V2),  "v3":  float(V3),
                    "i1":  float(I1),  "i2":  float(I2),  "i3":  float(I3), "in": float(In),
                    "p_w": float(P_w), "q_var": float(Q), "s_va": float(S),
                    "pf":  float(PF),
                }
                last_vals[sid] = vals

                # kWh (dt-based, akurat walau loop delay)
                dt = max(0.0, t_read - last_t[sid])
                last_t[sid] = t_read

                p_for_energy = P_w if COUNT_EXPORT_AS_NEGATIVE else max(0.0, P_w)
                kwh_inc = (p_for_energy / 1000.0) * (dt / 3600.0)
                kwh_total[sid] += kwh_inc
                kwh_inc_1m[sid] += kwh_inc

                # MQTT publish
                if mqtt_connected:
                    base = MQTT_BASE_TOPICS.get(sid, f"powermeter-3fasa/device-{sid}/data")

                    pub_num(mqttc, f"{base}/v12", vals["v12"], 2)
                    pub_num(mqttc, f"{base}/v23", vals["v23"], 2)
                    pub_num(mqttc, f"{base}/v31", vals["v31"], 2)
                    pub_num(mqttc, f"{base}/v1",  vals["v1"],  2)
                    pub_num(mqttc, f"{base}/v2",  vals["v2"],  2)
                    pub_num(mqttc, f"{base}/v3",  vals["v3"],  2)

                    pub_num(mqttc, f"{base}/i1", vals["i1"], 2)
                    pub_num(mqttc, f"{base}/i2", vals["i2"], 2)
                    pub_num(mqttc, f"{base}/i3", vals["i3"], 2)
                    pub_num(mqttc, f"{base}/in", vals["in"], 2)

                    pub_num(mqttc, f"{base}/power",          vals["p_w"],   1)
                    pub_num(mqttc, f"{base}/reactive_power", vals["q_var"], 1)
                    pub_num(mqttc, f"{base}/apparent_power", vals["s_va"],  1)
                    pub_num(mqttc, f"{base}/power_factor",   vals["pf"],    3)

                    pub_num(mqttc, f"{base}/energy_total_kwh",  kwh_total[sid],  6)
                    pub_num(mqttc, f"{base}/energy_inc_1m_kwh", kwh_inc_1m[sid], 6)

    		    mark_heartbeat()

                print(
                    f"[SLAVE {sid}] "
                    f"V12={V12:.2f} V | V23={V23:.2f} V | V31={V31:.2f} V | "
                    f"V1={V1:.2f} V | V2={V2:.2f} V | V3={V3:.2f} V | "
                    f"I1={I1:.2f} A | I2={I2:.2f} A | I3={I3:.2f} A | In={In:.2f} A | "
                    f"P={P_w:.1f} W | Q={Q:.1f} var | S={S:.1f} VA | PF={PF:.3f} | "
                    f"+{kwh_inc:.6f} kWh | TOTAL={kwh_total[sid]:.3f}"
                )

                # delay antar slave
                if idx < len(SLAVE_IDS) - 1:
                    time.sleep(INTER_SLAVE_DELAY_SEC)

            # save state
            if now - last_state_save >= STATE_SAVE_SEC:
                save_state(kwh_total)
                last_state_save = now

            # Influx write tiap 60 detik (1 point per slave)
            if now - last_influx >= INFLUX_PERIOD_SEC:
                points = []
                for sid in SLAVE_IDS:
                    vals = last_vals.get(sid) or {}
                    if not vals:
                        continue
                    fields = dict(vals)
                    fields.update({
                        "kwh_inc_1m": float(kwh_inc_1m[sid]),
                        "kwh_total":  float(kwh_total[sid]),
                    })
                    points.append({
                        "measurement": MEASUREMENT,
                        "tags": {"device": f"device-{sid}", "slave": int(sid)},
                        "time": int(now * 1e9),
                        "fields": fields
                    })

                if points:
                    try:
                        influx.write_points(points, time_precision="n")
                        print(f"[Influx] wrote {len(points)} points (1m snapshot)")
                    except Exception as e:
                        print(f"[Influx] WARNING gagal write: {e}")

                for sid in SLAVE_IDS:
                    kwh_inc_1m[sid] = 0.0
                last_influx = now

            # loop pacing
            elapsed = time.time() - loop_start
            time.sleep(max(0.0, SAMPLE_PERIOD_SEC - elapsed))

    except KeyboardInterrupt:
        print("\nStop")

    finally:
        save_state(kwh_total)
        try:
            mqttc.loop_stop()
            mqttc.disconnect()
        except Exception:
            pass
        try:
            modbus.close()
        except Exception:
            pass
        print("Saved kWh:", kwh_total)

if __name__ == "__main__":
    main()
