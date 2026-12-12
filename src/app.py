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
from flask import request, Response, jsonify

from common import pg_connect, rabbit_connect
from dashboard import app, CONTROLS, QUEUE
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


_dead = []               # workers eliminados por una falla simulada (para mostrarlos)
_sim_info = {"kill_at": 0}


def pool_info():
    with _pool_lock:
        alive = [{"id": w, "pid": p.pid} for w, p in _procs.items() if p.is_alive()]
    return {"configured": len(_procs), "alive": alive, "dead": list(_dead), "max": MAX_WORKERS}


def kill_one():
    """Prueba de tolerancia: mata un worker al azar sin aviso (como docker kill)."""
    with _pool_lock:
        vivos = [p for p in _procs.values() if p.is_alive()]
        if not vivos:
            return None
        p = random.choice(vivos)
        p.kill()
        _dead.append(p.name)
        print(f"[pool] FALLA simulada: {p.name} (pid {p.pid}) eliminado", flush=True)
        return p.name


def sim_info():
    st = simulator.STATUS
    running = _sim_lock.locked()
    return {"running": running, "generated": st["generated"], "sensors": st["sensors"],
            "interval": st["interval"] or 1, "duration": st["duration"] or 1,
            "elapsed": (time.time() - st["t0"]) if running and st["t0"] else 0,
            "kill_at": _sim_info["kill_at"] if running else 0}


def run_sim(sensors, interval, duration, seed, p_cong, p_acc, kill_at):
    try:
        if kill_at:
            def killer():
                t0 = time.time()
                while _sim_lock.locked() and time.time() - t0 < kill_at:
                    time.sleep(0.2)
                if _sim_lock.locked():
                    kill_one()
            threading.Thread(target=killer, daemon=True).start()
        simulator.main(sensors, interval, duration, seed, p_cong, p_acc)
    except BaseException as ex:
        print("simulador fallo:", repr(ex), flush=True)
    finally:
        simulator.STATUS["running"] = False
        _sim_lock.release()


CONTROLS["enabled"] = True
CONTROLS["extra"] = lambda: {"sim": sim_info(), "pool": pool_info()}


def num(f, key, default, lo, hi, cast=float):
    try:
        v = cast(f.get(key, default) or default)
    except (TypeError, ValueError):
        v = default
    return min(max(v, lo), hi)


@app.route("/simular", methods=["POST"])
def simular():
    if not _sim_lock.acquire(blocking=False):
        return jsonify(msg="Ya hay una simulacion en curso.")
    f = request.form
    sensors = num(f, "sensors", 5, 1, 40, int)
    interval = num(f, "interval", 1.0, 0.2, 10)
    duration = num(f, "duration", 60, 5, 300)
    p_cong = num(f, "p_cong", 0.01, 0, 0.5)
    p_acc = num(f, "p_acc", 0.003, 0, 0.2)
    kill_at = num(f, "kill_at", 0, 0, 300)
    if f.get("workers"):
        set_workers(num(f, "workers", NUM_WORKERS, 1, MAX_WORKERS, int))
    _sim_info["kill_at"] = kill_at
    simulator.STATUS.update(running=True, generated=0, t0=time.time(), duration=duration,
                            sensors=sensors * 3, interval=interval)
    threading.Thread(target=run_sim, daemon=True,
                     args=(sensors, interval, duration, f.get("seed"), p_cong, p_acc, kill_at)).start()
    return jsonify(msg=f"Simulacion iniciada: {sensors * 3} nodos, {duration:.0f} s.")


@app.route("/workers", methods=["POST"])
def workers():
    n = set_workers(num(request.form, "n", NUM_WORKERS, 1, MAX_WORKERS, int))
    _dead.clear()
    return jsonify(msg=f"Workers activos: {n}.")


@app.route("/falla", methods=["POST"])
def falla():
    name = kill_one()
    return jsonify(msg=f"Falla simulada: {name} eliminado. Sus eventos sin confirmar vuelven a la cola."
                   if name else "No hay workers vivos.")


@app.route("/reset", methods=["POST"])
def reset():
    if _sim_lock.locked():          # no borrar datos con una simulacion en curso
        return jsonify(msg="Espera a que termine la simulacion.")
    try:                            # vaciar eventos atrasados para no mezclar corridas
        conn = rabbit_connect()
        conn.channel().queue_purge(QUEUE)
        conn.close()
    except Exception as ex:
        print("no se pudo vaciar la cola:", ex, flush=True)
    conn = pg_connect()
    with conn, conn.cursor() as cur:
        cur.execute("TRUNCATE alerts, results, events, sim_runs RESTART IDENTITY CASCADE")
    conn.close()
    _dead.clear()
    return jsonify(msg="Datos reiniciados y cola vaciada.")


def _metrics_text():
    out = subprocess.run([sys.executable, os.path.join(HERE, "metrics.py")], cwd=HERE,
                         capture_output=True, text=True, timeout=60)
    return out.stdout + out.stderr


@app.route("/api/metricas")
def api_metricas():
    return Response(_metrics_text(), mimetype="text/plain; charset=utf-8")


@app.route("/metricas")
def metricas():
    body = _metrics_text().replace("&", "&amp;").replace("<", "&lt;")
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
