"""Simulador de sensores viales (Quito). Publica eventos JSON en RabbitMQ."""
import os, json, time, random, uuid
from datetime import datetime, timezone
from common import pg_connect, rabbit_connect

QUEUE = "eventos_trafico"
SENSORS_PER_ROAD = int(os.getenv("SENSORS_PER_ROAD", "5"))
INTERVAL = float(os.getenv("INTERVAL", "1.0"))
DURATION = float(os.getenv("DURATION", "60"))
P_CONG = float(os.getenv("P_CONGESTION", "0.01"))
P_ACC = float(os.getenv("P_ACCIDENT", "0.003"))
DUP_PROB = float(os.getenv("DUP_PROB", "0.01"))
SEED = os.getenv("SEED")
if SEED:
    random.seed(int(SEED))  # misma carga para ambos modelos => pruebas comparables

ROADS = {"Av. Amazonas": "AMZ", "Av. 10 de Agosto": "DAG", "Av. Naciones Unidas": "NNU"}

# progreso de la corrida actual (lo lee el panel en la nube)
STATUS = {"running": False, "generated": 0, "t0": 0.0, "duration": 0.0, "sensors": 0,
          "interval": 0.0, "p_cong": 0.0, "p_acc": 0.0}


def retry(fn, what):
    for _ in range(30):
        try:
            return fn()
        except Exception as ex:
            print(f"esperando {what}: {ex}")
            time.sleep(2)
    raise SystemExit(f"no se pudo conectar a {what}")


def rabbit():
    return rabbit_connect()


def make_sensors():
    return [{"id": f"{code}-{i:02d}", "road": road, "state": "normal", "left": 0}
            for road, code in ROADS.items() for i in range(1, SENSORS_PER_ROAD + 1)]


def clamp(x, lo, hi):
    return max(lo, min(hi, x))


def step(s):
    """Devuelve (vehiculos, velocidad) y actualiza el estado del sensor."""
    if s["state"] != "normal":
        s["left"] -= 1
        if s["left"] <= 0:
            s["state"] = "normal"
    else:
        r = random.random()
        if r < P_ACC:
            s["state"], s["left"] = "accidente", random.randint(6, 10)
        elif r < P_ACC + P_CONG:
            s["state"], s["left"] = "congestion", random.randint(8, 15)
    if s["state"] == "congestion":
        return random.randint(40, 60), round(random.uniform(6, 16), 1)
    if s["state"] == "accidente":
        return random.randint(0, 3), round(random.uniform(0, 3), 1)
    return (int(clamp(random.gauss(22, 6), 5, 35)),
            round(clamp(random.gauss(45, 5), 30, 60), 1))


def main(sensors_per_road=None, interval=None, duration=None, seed=None,
         p_cong=None, p_acc=None):
    global SENSORS_PER_ROAD, INTERVAL, DURATION, P_CONG, P_ACC
    if sensors_per_road:
        SENSORS_PER_ROAD = int(sensors_per_road)
    if interval:
        INTERVAL = float(interval)
    if duration:
        DURATION = float(duration)
    if p_cong is not None:
        P_CONG = float(p_cong)
    if p_acc is not None:
        P_ACC = float(p_acc)
    if seed not in (None, ""):
        random.seed(int(seed))
    sensors = make_sensors()
    conn = retry(rabbit, "RabbitMQ")
    ch = conn.channel()
    ch.queue_declare(queue=QUEUE, durable=True)
    ch.confirm_delivery()  # confirmaciones del broker (evita perdida silenciosa)
    import pika
    props = pika.BasicProperties(delivery_mode=2, content_type="application/json")

    started = datetime.now(timezone.utc)
    t0 = time.time()
    next_tick = t0
    generated = dups = 0
    STATUS.update(running=True, generated=0, t0=t0, duration=DURATION, sensors=len(sensors),
                  interval=INTERVAL, p_cong=P_CONG, p_acc=P_ACC)
    print(f"{len(sensors)} sensores, intervalo {INTERVAL}s, duracion {DURATION}s")
    while time.time() - t0 < DURATION:
        for s in sensors:
            count, speed = step(s)
            ev = {"event_id": str(uuid.uuid4()), "sensor_id": s["id"], "road": s["road"],
                  "timestamp": datetime.now(timezone.utc).isoformat(),
                  "vehicle_count": count, "avg_speed": speed}
            body = json.dumps(ev)
            ch.basic_publish("", QUEUE, body, props)
            generated += 1
            STATUS["generated"] = generated
            if random.random() < DUP_PROB:  # duplicado a proposito
                ch.basic_publish("", QUEUE, body, props)
                dups += 1
        next_tick += INTERVAL
        time.sleep(max(0, next_tick - time.time()))
    finished = datetime.now(timezone.utc)
    STATUS["running"] = False
    conn.close()

    def save():
        db = pg_connect()
        with db, db.cursor() as cur:
            cur.execute("""INSERT INTO sim_runs(generated,duplicates_sent,sensors,interval_s,
                           duration_s,started_at,finished_at) VALUES (%s,%s,%s,%s,%s,%s,%s)""",
                        (generated, dups, len(sensors), INTERVAL, DURATION, started, finished))
        db.close()
    retry(save, "PostgreSQL")
    print(f"listo: {generated} eventos unicos, {dups} duplicados enviados")


if __name__ == "__main__":
    main()
