"""Nodo trabajador: consume eventos, calcula indicadores y detecta incidentes."""
import os, json, time, socket, threading
from datetime import datetime, timezone
from common import pg_connect, rabbit_connect

QUEUE = "eventos_trafico"
_local = threading.local()


def _wid():
    """Id del worker: hostname en Docker; en la nube cada hilo tiene el suyo."""
    return getattr(_local, "wid", socket.gethostname())


WORK_MS = float(os.getenv("WORK_MS", "15"))
PREFETCH = int(os.getenv("PREFETCH", "10"))
WINDOW = int(os.getenv("WINDOW", "3"))                 # ultimos N eventos por sensor
V_ALTO = float(os.getenv("UMBRAL_VEL_ALTO", "15"))     # km/h
V_MOD = float(os.getenv("UMBRAL_VEL_MOD", "25"))
CONT_MIN = float(os.getenv("UMBRAL_CONTEO", "35"))     # vehiculos
ACC_VEL = float(os.getenv("ACC_VEL", "5"))             # caida brusca: velocidad <=
ACC_PREV = float(os.getenv("ACC_PREV", "30"))          # ...desde velocidad previa >=

ENTIDAD = {"congestion": "Agentes Civiles de Transito / CGM (simulado)",
           "accidente": "ECU 911 / AMT (simulado)"}


def retry(fn, what):
    for _ in range(60):
        try:
            return fn()
        except Exception as ex:
            print(f"[{_wid()}] esperando {what}: {ex}", flush=True)
            time.sleep(2)
    raise SystemExit(1)


def pg():
    return pg_connect()


def nivel_congestion(vel, cnt):
    if cnt < CONT_MIN:
        return "normal"
    if vel < V_ALTO:
        return "alto"
    if vel < V_MOD:
        return "moderado"
    return "normal"


def abrir_alerta(cur, e, ts, now, tipo, nivel, desc):
    cur.execute("""
        INSERT INTO alerts(sensor_id,road,type,level,status,event_ts,detected_at,detection_ms,
                           description,entity,worker_id)
        VALUES (%s,%s,%s,%s,'abierta',%s,%s,%s,%s,%s,%s)
        ON CONFLICT (sensor_id, type) WHERE status = 'abierta'
        DO UPDATE SET level = EXCLUDED.level, description = EXCLUDED.description
        RETURNING (xmax = 0)""",
        (e["sensor_id"], e["road"], tipo, nivel, ts, now,
         (now - ts).total_seconds() * 1000, desc, ENTIDAD[tipo], _wid()))
    if cur.fetchone()[0]:
        print(f"[ALERTA] {tipo.upper()} {nivel} en {e['road']} / nodo {e['sensor_id']} "
              f"-> notificar a {ENTIDAD[tipo]}", flush=True)


def cerrar_alerta(cur, sensor_id, tipo, now):
    cur.execute("""UPDATE alerts SET status='resuelta', closed_at=%s
                   WHERE sensor_id=%s AND type=%s AND status='abierta'""", (now, sensor_id, tipo))


def process(cur, e):
    ts = datetime.fromisoformat(e["timestamp"])
    cur.execute("""INSERT INTO events(event_id,sensor_id,road,event_ts,vehicle_count,avg_speed)
                   VALUES (%s,%s,%s,%s,%s,%s) ON CONFLICT (event_id) DO NOTHING""",
                (e["event_id"], e["sensor_id"], e["road"], ts, e["vehicle_count"], e["avg_speed"]))
    if cur.rowcount == 0:
        return                                     # duplicado: ya procesado
    if WORK_MS:
        time.sleep(WORK_MS / 1000)                 # costo de procesamiento simulado

    # ventana por marca de tiempo del evento (no por orden de llegada)
    cur.execute("""SELECT event_ts, avg_speed, vehicle_count FROM events
                   WHERE sensor_id=%s AND event_ts<=%s ORDER BY event_ts DESC LIMIT %s""",
                (e["sensor_id"], ts, WINDOW + 1))
    rows = cur.fetchall()
    win = rows[:WINDOW]
    v_win = sum(r[1] for r in win) / len(win)
    c_win = sum(r[2] for r in win) / len(win)
    nivel = nivel_congestion(v_win, c_win)

    # posible accidente: caida brusca de velocidad respecto al evento anterior
    accidente = (len(rows) > 1 and rows[1][1] >= ACC_PREV and e["avg_speed"] <= ACC_VEL)
    now = datetime.now(timezone.utc)

    if accidente:
        nivel = "critico"
        abrir_alerta(cur, e, ts, now, "accidente", "critico",
                     f"Caida brusca: {rows[1][1]:.0f} -> {e['avg_speed']:.0f} km/h")
    elif e["avg_speed"] >= V_MOD:
        cerrar_alerta(cur, e["sensor_id"], "accidente", now)

    if nivel in ("moderado", "alto"):
        abrir_alerta(cur, e, ts, now, "congestion", nivel,
                     f"Vel. media {v_win:.0f} km/h, {c_win:.0f} veh. (ventana {len(win)})")
    elif nivel == "normal":
        cerrar_alerta(cur, e["sensor_id"], "congestion", now)

    cur.execute("""INSERT INTO results(event_id,sensor_id,road,window_start,window_end,avg_speed_win,
                   avg_count_win,level,worker_id,processed_at,latency_ms)
                   VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                (e["event_id"], e["sensor_id"], e["road"], win[-1][0], ts, v_win, c_win, nivel,
                 _wid(), now, (now - ts).total_seconds() * 1000))


def main(worker_id=None):
    if worker_id:
        _local.wid = worker_id
    db = retry(pg, "PostgreSQL")

    conn = retry(rabbit_connect, "RabbitMQ")
    ch = conn.channel()
    ch.queue_declare(queue=QUEUE, durable=True)
    ch.basic_qos(prefetch_count=PREFETCH)

    def on_msg(ch_, method, _props, body):
        nonlocal db
        try:
            with db.cursor() as cur:
                process(cur, json.loads(body))
            db.commit()
            ch_.basic_ack(method.delivery_tag)     # ack solo tras guardar
        except Exception as ex:
            print(f"[{_wid()}] error: {ex}", flush=True)
            try:
                db.rollback()
            except Exception:
                db = retry(pg, "PostgreSQL")
            time.sleep(1)
            ch_.basic_nack(method.delivery_tag, requeue=True)

    ch.basic_consume(QUEUE, on_msg)
    print(f"[{_wid()}] listo, esperando eventos", flush=True)
    ch.start_consuming()


if __name__ == "__main__":
    main()


def run_forever(worker_id):
    """Punto de entrada de un proceso worker (despliegue en la nube): se reconecta si cae."""
    while True:
        try:
            main(worker_id)
        except BaseException as ex:
            if isinstance(ex, KeyboardInterrupt):
                raise
            print(f"[{worker_id}] reiniciando tras error: {ex!r}", flush=True)
            time.sleep(3)
