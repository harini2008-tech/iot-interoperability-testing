"""Smart-home IoT interoperability simulation over MQTT.
Run: pip install amqtt paho-mqtt ; python iot_sim.py
"""
import asyncio, json, random, statistics, threading, time, queue, logging
import paho.mqtt.client as mqtt
from amqtt.broker import Broker

HOST, PORT = "127.0.0.1", 18830
T0 = time.time()
logging.disable(logging.CRITICAL)

def log(src, msg):
    print(f"[{time.time()-T0:7.3f}s] {src:<9} {msg}", flush=True)

def start_broker():
    ready = threading.Event()
    def run():
        async def main():
            b = Broker({"listeners": {"default": {"type": "tcp", "bind": f"{HOST}:{PORT}"}},
                        "plugins": {"amqtt.plugins.authentication.AnonymousAuthPlugin": {"allow_anonymous": True}}})
            await b.start(); ready.set()
            await asyncio.Event().wait()
        asyncio.run(main())
    threading.Thread(target=run, daemon=True).start()
    ready.wait(10)

def client(name, on_msg=None, subs=(), will=None):
    c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=name)
    if will: c.will_set(*will)
    ok = threading.Event()
    def on_connect(cl, *a):
        for s in subs: cl.subscribe(s, qos=1)
        ok.set()
    c.on_connect = on_connect
    if on_msg: c.on_message = lambda cl, u, m: on_msg(m)
    c.connect(HOST, PORT, keepalive=5); c.loop_start(); ok.wait(5); time.sleep(0.2)
    return c

# ---------- heterogeneous device payloads ----------
def temp_payload(v):  return json.dumps({"temp_c": v, "ts": time.time()})          # JSON, Celsius
def hum_payload(v):   return f"HUM,{v},{time.time()}"                              # legacy CSV
def therm_payload(v): return json.dumps({"temperature": str(round(v*9/5+32,1)), "unit": "F", "ts": time.time()})

def naive_parse(raw):
    d = json.loads(raw); return "temperature", d["temp_c"], d["ts"]

def adapter_parse(raw):
    """Convert every vendor format into (quantity, value, timestamp)."""
    if raw.startswith("HUM,"):
        _, v, ts = raw.split(","); return "humidity", float(v), float(ts)
    d = json.loads(raw)
    if "temp_c" in d: return "temperature", float(d["temp_c"]), d["ts"]
    v = float(d["temperature"])
    if d.get("unit") == "F": v = (v - 32) * 5 / 9
    return "temperature", round(v, 1), d["ts"]

def format_test(label, parser):
    stats = {"ok": 0, "fail": 0}
    def on(m):
        raw = m.payload.decode()
        try:
            q, v, _ = parser(raw); stats["ok"] += 1
            log("GATEWAY", f"OK   {m.topic:<22} -> {q}={v}")
        except Exception as e:
            stats["fail"] += 1
            log("GATEWAY", f"FAIL {m.topic:<22} {type(e).__name__}: {e}")
    gw = client(f"gw-{label}", on, ["home/sensor/#"])
    s = client(f"sn-{label}")
    for i in range(10):
        for topic, fn, v in (("home/sensor/temp", temp_payload, 29.5),
                             ("home/sensor/humidity", hum_payload, 64),
                             ("home/sensor/thermostat", therm_payload, 31.0)):
            s.publish(topic, fn(v), qos=1); time.sleep(0.03)
    time.sleep(1); gw.disconnect(); s.disconnect()
    total = stats["ok"] + stats["fail"]
    log("RESULT", f"{label}: {stats['ok']}/{total} messages understood")
    return stats

def latency_test(label, use_queue, n=40):
    """Edge gateway does a 60 ms 'cloud upload' per reading; measure sensor->fan delay."""
    lat, q = [], queue.Queue()
    def upload(): time.sleep(0.06)
    def worker():
        while True: q.get(); upload()
    if use_queue: threading.Thread(target=worker, daemon=True).start()
    gw_out = client(f"gwo-{label}")
    def gw_on(m):
        d = json.loads(m.payload)
        if use_queue: q.put(d)
        else: upload()
        gw_out.publish("home/actuator/fan/set", json.dumps({"cmd": "ON", "ts": d["ts"]}), qos=1)
    def fan_on(m): lat.append((time.time() - json.loads(m.payload)["ts"]) * 1000)
    fan = client(f"fan-{label}", fan_on, ["home/actuator/fan/set"])
    gw = client(f"gwl-{label}", gw_on, ["home/sensor/temp"])
    s = client(f"sl-{label}")
    for i in range(n):
        s.publish("home/sensor/temp", temp_payload(31), qos=1); time.sleep(0.03)
    end = time.time() + 15
    while len(lat) < n and time.time() < end: time.sleep(0.05)
    for c in (fan, gw, s, gw_out): c.disconnect()
    r = {"received": len(lat), "avg": statistics.mean(lat), "max": max(lat), "series": lat}
    log("RESULT", f"{label}: {len(lat)}/{n} commands, avg {r['avg']:.1f} ms, max {r['max']:.1f} ms")
    return r

def late_join_test(retain):
    got = []
    topic = f"home/actuator/light{int(retain)}/set"
    p = client(f"ctl{int(retain)}"); p.publish(topic, "ON", qos=1, retain=retain).wait_for_publish(3)
    time.sleep(0.5)
    l = client(f"light{int(retain)}", lambda m: got.append(m.payload.decode()), [topic]); time.sleep(1)
    log("RESULT", f"retain={retain}: late-joining light received {got or 'NOTHING'}")
    p.disconnect(); l.disconnect()
    return bool(got)

def failure_test():
    got = []
    def on(m):
        # ignore anything that is not the Last Will on the status topic
        if m.topic == "home/status/motion" and m.payload == b"OFFLINE":
            got.append(time.time()); log("GATEWAY", "ALERT motion sensor OFFLINE")
        else:
            log("GATEWAY", f"ignored {m.topic} {m.payload.decode()}")
    w = client("watch", on, ["home/status/motion"])
    d = client("motion", will=("home/status/motion", "OFFLINE", 1, False))
    d.publish("home/sensor/motion", "1", qos=1); time.sleep(0.5)
    log("MOTION", "simulating crash (socket closed without DISCONNECT)")
    t = time.time(); d.loop_stop(); d.socket().close()
    time.sleep(10)
    dt = (got[0] - t) if got else None
    log("RESULT", f"Last Will detection: {'%.2f s' % dt if dt is not None else 'not detected'}")
    w.disconnect()
    return dt

if __name__ == "__main__":
    start_broker(); log("BROKER", f"MQTT broker listening on {HOST}:{PORT}")
    R = {}
    print("\n=== TEST 1: data formats, naive gateway ==="); R["f1"] = format_test("before-fix", naive_parse)
    print("\n=== TEST 2: data formats, adapter gateway ==="); R["f2"] = format_test("after-fix", adapter_parse)
    print("\n=== TEST 3: latency ==="); R["l1"] = latency_test("blocking", False); R["l2"] = latency_test("queued", True)
    print("\n=== TEST 4: late-joining actuator ==="); R["r0"] = late_join_test(False); R["r1"] = late_join_test(True)
    print("\n=== TEST 5: device failure ==="); R["lwt"] = failure_test()
    json.dump(R, open("results.json", "w"))
