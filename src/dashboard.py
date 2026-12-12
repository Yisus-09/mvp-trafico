"""Panel de monitoreo sencillo (se actualiza cada 3 s)."""
import os
from common import pg_connect
from psycopg2.extras import RealDictCursor
from flask import Flask, render_template_string

app = Flask(__name__)
HHMMSS = "to_char({c} AT TIME ZONE 'America/Guayaquil','HH24:MI:SS')"

PAGE = """<!doctype html><html lang="es"><head><meta charset="utf-8">
<meta http-equiv="refresh" content="3"><title>Incidentes de transito - Quito (simulado)</title>
<style>
body{font-family:system-ui,sans-serif;margin:24px;background:#f6f7f9;color:#1b1f23}
h1{font-size:20px} h2{font-size:16px;margin-top:28px}
table{border-collapse:collapse;width:100%;background:#fff}
th,td{padding:6px 10px;border-bottom:1px solid #e3e6ea;text-align:left;font-size:14px}
th{background:#eef0f3}
.normal{background:#e8f6ec}.moderado{background:#fff4d6}.alto{background:#ffd9c7}.critico{background:#ffb8b8}
.kpi{display:inline-block;background:#fff;padding:10px 16px;margin-right:10px;border-radius:6px}
.ctl{background:#fff;padding:12px 16px;border-radius:6px;margin:14px 0;font-size:14px}
.ctl input{width:70px} .ctl button{padding:5px 12px;cursor:pointer} .ctl a{margin-left:12px}
</style></head><body>
<h1>Plataforma distribuida de incidentes de transito (datos simulados, Quito)</h1>
<div><span class="kpi">Eventos procesados: <b>{{k.events}}</b></span>
<span class="kpi">Alertas abiertas: <b>{{k.open}}</b></span>
<span class="kpi">Workers activos (ultimos 10 s): <b>{{k.workers}}</b></span></div>
{% if controls %}<div class="ctl">
{% if sim_running %}<b>Simulacion en curso...</b>
{% else %}<form method="post" action="/simular" style="display:inline">
Sensores por via <input name="sensors" value="5"> Intervalo (s) <input name="interval" value="1.0">
Duracion (s) <input name="duration" value="60"> Seed <input name="seed" value="42">
<button>Iniciar simulacion</button></form>{% endif %}
<a href="/metricas">Ver metricas de la ultima corrida</a>
<form method="post" action="/reset" style="display:inline;margin-left:12px"
 onsubmit="return confirm('Borrar todos los datos de las corridas?')"><button>Reiniciar datos</button></form>
<div style="margin-top:10px">
<form method="post" action="/workers" style="display:inline">
<b>Workers (nucleos/procesos):</b> <input name="n" type="number" min="1" max="{{pool.max}}" value="{{pool.configured}}">
<button>Aplicar</button></form>
<span style="margin-left:8px">1 = centralizado, 2+ = distribuido &middot; vivos: <b>{{pool.alive|length}}</b>
&middot; CPU del servidor: {{pool.cpus}}</span>
<form method="post" action="/falla" style="display:inline;margin-left:12px"
 onsubmit="return confirm('Matar un worker al azar para probar tolerancia a fallas?')"><button>Simular falla de un worker</button></form>
<div style="color:#555;margin-top:4px">{% for w, pid in pool.alive %}{{w}} (pid {{pid}}){% if not loop.last %}, {% endif %}{% endfor %}</div>
</div>
</div>{% endif %}

<h2>Alertas abiertas</h2>
<table><tr><th>Via</th><th>Nodo</th><th>Tipo</th><th>Nivel</th><th>Hora evento</th>
<th>Deteccion (ms)</th><th>Entidad sugerida</th><th>Detalle</th><th>Worker</th></tr>
{% for a in open %}<tr class="{{a.level if a.level in ['moderado','alto','critico'] else 'alto'}}">
<td>{{a.road}}</td><td>{{a.sensor_id}}</td><td>{{a.type}}</td><td>{{a.level}}</td><td>{{a.t}}</td>
<td>{{'%.0f'|format(a.detection_ms)}}</td><td>{{a.entity}}</td><td>{{a.description}}</td>
<td>{{a.worker_id}}</td></tr>{% else %}<tr><td colspan="9">Sin alertas abiertas</td></tr>{% endfor %}
</table>

<h2>Estado por nodo (sensor)</h2>
<table><tr><th>Via</th><th>Nodo</th><th>Nivel</th><th>Vel. ventana (km/h)</th><th>Veh. ventana</th><th>Ultimo dato</th></tr>
{% for s in sensors %}<tr class="{{s.level}}"><td>{{s.road}}</td><td>{{s.sensor_id}}</td><td>{{s.level}}</td>
<td>{{'%.1f'|format(s.avg_speed_win)}}</td><td>{{'%.1f'|format(s.avg_count_win)}}</td><td>{{s.t}}</td></tr>
{% endfor %}</table>

<h2>Ultimas alertas resueltas</h2>
<table><tr><th>Via</th><th>Nodo</th><th>Tipo</th><th>Nivel</th><th>Hora evento</th></tr>
{% for a in closed %}<tr><td>{{a.road}}</td><td>{{a.sensor_id}}</td><td>{{a.type}}</td><td>{{a.level}}</td><td>{{a.t}}</td></tr>
{% else %}<tr><td colspan="5">Aun no hay</td></tr>{% endfor %}</table>
</body></html>"""


def q_all(*sqls):
    """Ejecuta varias consultas con una sola conexion (importante con BD remota)."""
    conn = pg_connect()
    try:
        out = []
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            for sql in sqls:
                cur.execute(sql)
                out.append(cur.fetchall())
        return out
    finally:
        conn.close()


def render_index(controls=False, sim_running=False, pool=None):
    t = HHMMSS
    open_, closed, sensors, k = q_all(f"""SELECT *, {t.format(c='event_ts')} AS t FROM alerts
                  WHERE status='abierta' ORDER BY event_ts DESC LIMIT 50""",
                  f"""SELECT *, {t.format(c='event_ts')} AS t FROM alerts
                   WHERE status='resuelta' ORDER BY closed_at DESC LIMIT 10""",
                  f"""SELECT DISTINCT ON (sensor_id) sensor_id, road, level, avg_speed_win,
                    avg_count_win, {t.format(c='window_end')} AS t FROM results
                    ORDER BY sensor_id, window_end DESC""",
                  """SELECT (SELECT count(*) FROM events) AS events,
                    (SELECT count(*) FROM alerts WHERE status='abierta') AS open,
                    (SELECT count(DISTINCT worker_id) FROM results
                       WHERE processed_at > now() - interval '10 seconds') AS workers""")
    return render_template_string(PAGE, open=open_, closed=closed, sensors=sensors, k=k[0],
                                  controls=controls, sim_running=sim_running, pool=pool)


@app.route("/")
def index():
    return render_index()


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=8000)
