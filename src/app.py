"""Despliegue en la nube (un solo servicio web).

Levanta el panel web y N workers como PROCESOS independientes del sistema operativo (cada uno
puede ejecutarse en un nucleo distinto). Cada worker tiene su propia conexion a RabbitMQ
(CloudAMQP) y a PostgreSQL (Neon), consume de la misma cola y se identifica con su propio
worker_id, igual que los contenedores en docker compose. El numero de workers (nucleos) se
cambia en caliente desde el panel: 1 = modelo centralizado, N = modelo distribuido.
Desde el panel se lanza el simulador y se consultan las metricas de la ultima corrida.

Variables: DATABASE_URL, RABBIT_URL, NUM_WORKERS (3), PORT, WORK_MS, PREFETCH.
"""
import os, sys, socket, subprocess, threading, time, random
import multiprocessing as mp
from flask import redirect, request, Response

from common import pg_connect
from dashboard import app, render_index
import worker
import simulator

HERE = os.path.dirname(os.path.abspath(__file__))
NUM_WORKERS = int(os.getenv("NUM_WORKERS", "3"))
MAX_WORKERS = int(os.getenv("MAX_WORKERS", "8"))
_ctx = mp.get_context("spawn")
_procs = {}              # worker_id -> Process
_next_id = [0]
_pool_lock = threading.Lock()
_sim_lock = threading.Lock()


def ensure_schema():
    """Crea las tablas en Neon la primera vez (mismo init.sql que en Docker)."""
    for path in (os.path.join(HERE, "..", "db", "init.sql"), os.path.join(HERE, "init.sql")):
        if os.path.exists(path):
            break
    else:
        print("init.sql no encontrado", flush=True)
        return
    for _ in range(30):
        try:
            conn = pg_connect()
            break
        except Exception as ex:
            print("esperando PostgreSQL:", ex, flush=True)
            time.sleep(2)
    with conn, conn.cursor() as cur:
        cur.execute("SELECT to_regclass('public.events')")
        if cur.fetchone()[0] is None:
            cur.execute(open(path, encoding="utf-8").read())
            print("Esquema creado", flush=True)
    conn.close()


def set_workers(n):
    """Escala el numero de procesos worker (nucleos) a n."""
    n = min(max(int(n), 1), MAX_WORKERS)
    with _pool_lock:
        for wid in [w for w, p in _procs.items() if not p.is_alive()]:
            _procs.pop(wid)
        while len(_procs) < n:
            _next_id[0] += 1
            wid = f"worker-{_next_id[0]}"
            p = _ctx.Process(target=worker.run_forever, args=(wid,), daemon=True, name=wid)
            p.start()
            _procs[wid] = p
            print(f"[pool] iniciado {wid} (pid {p.pid})", flush=True)
        while len(_procs) > n:
            wid, p = _procs.popitem()
            p.terminate()                 # mensajes sin ack vuelven a la cola
            print(f"[pool] detenido {wid}", flush=True)
    return n


def pool_info():
    with _pool_lock:
        alive = [(w, p.pid) for w, p in _procs.items() if p.is_alive()]
    return {"configured": len(_procs), "alive": alive, "cpus": os.cpu_count(), "max": MAX_WORKERS}


def run_sim(sensors, interval, duration, seed):
    try:
        simulator.main(sensors, interval, duration, seed)
    except BaseException as ex:
        print("simulador fallo:", repr(ex), flush=True)
    finally:
        _sim_lock.release()


def home():
    return render_index(controls=True, sim_running=_sim_lock.locked(), pool=pool_info())


app.view_functions["index"] = home  # en la nube, "/" muestra tambien los controles


@app.route("/simular", methods=["POST"])
def simular():
    if _sim_lock.acquire(blocking=False):
        f = request.form
        sensors = min(max(int(f.get("sensors", 5) or 5), 1), 40)
        interval = min(max(float(f.get("interval", 1) or 1), 0.2), 10)
        duration = min(max(float(f.get("duration", 60) or 60), 5), 300)
        threading.Thread(target=run_sim, args=(sensors, interval, duration, f.get("seed")),
                         daemon=True).start()
    return redirect("/")


@app.route("/workers", methods=["POST"])
def workers():
    set_workers(request.form.get("n", NUM_WORKERS))
    return redirect("/")


@app.route("/falla", methods=["POST"])
def falla():
    """Prueba de tolerancia: mata un worker al azar sin aviso (como docker kill)."""
    with _pool_lock:
        vivos = [p for p in _procs.values() if p.is_alive()]
        if vivos:
            p = random.choice(vivos)
            p.kill()
            print(f"[pool] FALLA simulada: {p.name} (pid {p.pid}) eliminado", flush=True)
    return redirect("/")


@app.route("/reset", methods=["POST"])
def reset():
    if _sim_lock.locked():          # no borrar datos con una simulacion en curso
        return redirect("/")
    conn = pg_connect()
    with conn, conn.cursor() as cur:
        cur.execute("TRUNCATE alerts, results, events, sim_runs RESTART IDENTITY CASCADE")
    conn.close()
    return redirect("/")


@app.route("/metricas")
def metricas():
    out = subprocess.run([sys.executable, os.path.join(HERE, "metrics.py")], cwd=HERE,
                         capture_output=True, text=True, timeout=60)
    body = (out.stdout + out.stderr).replace("&", "&amp;").replace("<", "&lt;")
    return Response(f"""<!doctype html><meta charset="utf-8"><title>Metricas</title>
<body style="font-family:system-ui;margin:24px"><h1 style="font-size:20px">Metricas de la ultima corrida</h1>
<pre style="background:#fff;padding:16px;border:1px solid #ddd">{body}</pre><a href="/">Volver al panel</a>""",
                    mimetype="text/html")


@app.route("/health")
def health():
    return "ok"


if __name__ == "__main__":
    ensure_schema()
    set_workers(NUM_WORKERS)
    app.run(host="0.0.0.0", port=int(os.getenv("PORT", "8000")), threaded=True)
