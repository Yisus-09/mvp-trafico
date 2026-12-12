"""Panel de monitoreo. La pagina se dibuja una vez y los datos llegan cada 2 s por /api/estado
(asi los formularios no se borran). En local (docker compose) solo muestra el monitoreo; en la
nube (app.py) se activan los controles de simulacion, nodos y workers."""
import os, time
from psycopg2.extras import RealDictCursor
from flask import Flask, jsonify, Response
from common import pg_connect, rabbit_connect

app = Flask(__name__)
QUEUE = "eventos_trafico"
ROAD_ORDER = ["Av. Amazonas", "Av. 10 de Agosto", "Av. Naciones Unidas"]
HHMMSS = "to_char({c} AT TIME ZONE 'America/Guayaquil','HH24:MI:SS')"
CONTROLS = {"enabled": False, "extra": lambda: {}}   # app.py lo activa en la nube
_q_cache = {"t": 0.0, "n": None}


def q_all(*sqls):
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


def queue_pending():
    """Mensajes esperando en la cola de RabbitMQ (cache de 2 s)."""
    if time.time() - _q_cache["t"] < 2:
        return _q_cache["n"]
    n = None
    try:
        conn = rabbit_connect()
        ch = conn.channel()
        n = ch.queue_declare(queue=QUEUE, durable=True, passive=True).method.message_count
        conn.close()
    except Exception:
        pass
    _q_cache.update(t=time.time(), n=n)
    return n


def estado():
    t = HHMMSS
    open_, closed, sensors, k, per_worker = q_all(
        f"""SELECT sensor_id, road, type, level, description, entity, worker_id,
                   detection_ms, {t.format(c='event_ts')} AS t
            FROM alerts WHERE status='abierta' ORDER BY event_ts DESC LIMIT 50""",
        f"""SELECT sensor_id, road, type, level, {t.format(c='event_ts')} AS t,
                   {t.format(c='closed_at')} AS tc
            FROM alerts WHERE status='resuelta' ORDER BY closed_at DESC LIMIT 8""",
        f"""SELECT DISTINCT ON (sensor_id) sensor_id, road, level, avg_speed_win, avg_count_win,
                   {t.format(c='window_end')} AS t
            FROM results ORDER BY sensor_id, window_end DESC""",
        """SELECT (SELECT count(*) FROM events) AS events,
                  (SELECT count(*) FROM alerts WHERE status='abierta') AS open,
                  (SELECT count(*) FROM alerts) AS alerts_total,
                  (SELECT count(DISTINCT worker_id) FROM results
                     WHERE processed_at > now() - interval '10 seconds') AS workers,
                  (SELECT round(avg(latency_ms)) FROM results
                     WHERE processed_at > now() - interval '10 seconds') AS lat10""",
        """SELECT worker_id, count(*) AS n FROM results GROUP BY worker_id ORDER BY worker_id""")
    roads = {r: [] for r in ROAD_ORDER}
    for s in sorted(sensors, key=lambda x: x["sensor_id"]):
        roads.setdefault(s["road"], []).append(
            {"id": s["sensor_id"], "level": s["level"], "speed": round(s["avg_speed_win"], 1),
             "count": round(s["avg_count_win"], 1), "t": s["t"]})
    for a in open_:
        a["detection_ms"] = round(a["detection_ms"])
    k = k[0]
    return {"kpis": {"events": k["events"], "open": k["open"], "alerts_total": k["alerts_total"],
                     "workers_active": k["workers"],
                     "lat10": int(k["lat10"]) if k["lat10"] is not None else None},
            "queue": queue_pending(),
            "roads": [{"name": r, "sensors": v} for r, v in roads.items()], "open": open_, "closed": closed,
            "per_worker": [{"id": w["worker_id"], "n": w["n"]} for w in per_worker],
            "controls": CONTROLS["enabled"], **CONTROLS["extra"]()}


@app.route("/api/estado")
def api_estado():
    return jsonify(estado())


@app.route("/")
def index():
    return Response(PAGE, mimetype="text/html")


PAGE = r"""<!doctype html><html lang="es"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Incidentes de transito - Quito (simulado)</title>
<style>
:root{--bg:#f4f6f9;--card:#fff;--ink:#1b2430;--mut:#5f6b7a;--line:#e2e6ec;--acc:#0b6bcb;
--ok:#1f9d55;--okb:#e5f6ec;--mod:#b7791f;--modb:#fff3d6;--alt:#d4572b;--altb:#ffe3d6;--cri:#c53030;--crib:#ffd6d6}
*{box-sizing:border-box}body{margin:0;font-family:system-ui,-apple-system,Segoe UI,Roboto,sans-serif;background:var(--bg);color:var(--ink)}
header{padding:18px 28px 6px}h1{font-size:21px;margin:0}header p{margin:4px 0 0;color:var(--mut);font-size:14px}
main{padding:10px 28px 40px;max-width:1400px}
h2{font-size:16px;margin:0 0 4px}.sub{color:var(--mut);font-size:13px;margin:0 0 12px;line-height:1.45}
.card{background:var(--card);border:1px solid var(--line);border-radius:10px;padding:16px 18px}
.flow{display:flex;align-items:stretch;gap:6px;flex-wrap:wrap;margin:8px 0 16px}
.fbox{flex:1;min-width:150px;background:var(--card);border:1px solid var(--line);border-radius:10px;padding:10px 12px}
.fbox b{display:block;font-size:22px}.fbox span{font-size:12px;color:var(--mut)}.fbox .ttl{font-size:13px;font-weight:600;color:var(--ink)}
.arrow{align-self:center;color:var(--mut);font-size:20px}
.presets{display:grid;grid-template-columns:repeat(4,1fr);gap:10px;margin-bottom:14px}
.preset{text-align:left;background:var(--card);border:1px solid var(--line);border-radius:10px;padding:10px 12px;cursor:pointer;font:inherit}
.preset:hover{border-color:var(--acc)}.preset b{display:block;font-size:14px}.preset span{font-size:12px;color:var(--mut)}
.grid3{display:grid;grid-template-columns:repeat(3,1fr);gap:14px}
label{display:block;font-size:13px;margin:8px 0 3px;color:var(--mut)}
input,select{width:100%;padding:7px 9px;border:1px solid var(--line);border-radius:7px;font:inherit;background:#fff}
.row2{display:grid;grid-template-columns:1fr 1fr;gap:10px}
.calc{margin-top:10px;background:#f1f5fb;border-radius:8px;padding:8px 10px;font-size:13px;line-height:1.5}
.btn{padding:8px 14px;border-radius:8px;border:1px solid var(--line);background:#fff;cursor:pointer;font:inherit;font-size:14px}
.btn.pri{background:var(--acc);color:#fff;border-color:var(--acc);font-weight:600;padding:10px 20px}
.btn.warn{color:var(--cri);border-color:#f0b4b4}.btn:disabled{opacity:.5;cursor:not-allowed}
.actions{display:flex;gap:10px;align-items:center;flex-wrap:wrap;margin:14px 0 6px}
.bar{height:8px;background:var(--line);border-radius:4px;overflow:hidden;flex:1;min-width:160px}.bar i{display:block;height:100%;background:var(--acc);width:0}
.wk{display:flex;align-items:center;gap:8px;font-size:12px;margin:4px 0}.wk .bar{height:7px;min-width:60px}
.wk .dot{width:8px;height:8px;border-radius:50%;background:var(--ok)}.wk .dot.dead{background:#bbb}
.road{margin:10px 0}.road h3{font-size:14px;margin:0 0 6px}
.chips{display:flex;flex-wrap:wrap;gap:6px}
.chip{border-radius:8px;padding:6px 8px;font-size:12px;min-width:92px;border:1px solid transparent}
.chip b{display:block;font-size:12px}
.normal{background:var(--okb);border-color:#bfe6cf}.moderado{background:var(--modb);border-color:#f3d48a}
.alto{background:var(--altb);border-color:#f3b49a}.critico{background:var(--crib);border-color:#eda0a0}
.legend{display:flex;gap:12px;font-size:12px;color:var(--mut);flex-wrap:wrap}.legend i{display:inline-block;width:10px;height:10px;border-radius:3px;margin-right:4px;vertical-align:-1px}
table{border-collapse:collapse;width:100%;font-size:13px}th,td{text-align:left;padding:6px 8px;border-bottom:1px solid var(--line)}th{color:var(--mut);font-weight:600}
.two{display:grid;grid-template-columns:2fr 1fr;gap:14px;margin-top:14px}
pre{background:#0f1720;color:#d9e2ec;border-radius:8px;padding:12px;font-size:12.5px;white-space:pre-wrap;margin:8px 0 0}
.hide{display:none}.muted{color:var(--mut)}.msg{font-size:13px;color:var(--cri)}
@media(max-width:1000px){.grid3,.presets,.two{grid-template-columns:1fr}}
</style></head><body>
<header><h1>Plataforma distribuida de incidentes de transito</h1>
<p>Quito · datos simulados · Grupo G_DIST_8 (UDLA) · Sistemas Distribuidos</p></header>
<main>

<div class="flow">
 <div class="fbox"><div class="ttl">1. Nodos (sensores)</div><b id="f-nodes">-</b><span id="f-rate">generando eventos</span></div><div class="arrow">&rarr;</div>
 <div class="fbox"><div class="ttl">2. RabbitMQ (cola)</div><b id="f-queue">-</b><span>eventos esperando</span></div><div class="arrow">&rarr;</div>
 <div class="fbox"><div class="ttl">3. Workers (nucleos)</div><b id="f-workers">-</b><span id="f-lat">procesando</span></div><div class="arrow">&rarr;</div>
 <div class="fbox"><div class="ttl">4. PostgreSQL</div><b id="f-events">-</b><span>eventos guardados</span></div><div class="arrow">&rarr;</div>
 <div class="fbox"><div class="ttl">5. Alertas</div><b id="f-open">-</b><span id="f-alerts">abiertas ahora</span></div>
</div>

<section id="controls" class="hide">
 <h2>Escenarios rapidos</h2><p class="sub">Un clic llena los tres apartados; luego pulsa <b>Iniciar simulacion</b>. Usa el mismo seed para comparar escenarios con la misma carga.</p>
 <div class="presets">
  <button class="preset" data-p="sano"><b>Sistema sano</b><span>15 nodos, trafico normal, 3 workers: todo se procesa a tiempo.</span></button>
  <button class="preset" data-p="saturado"><b>Centralizado saturado</b><span>30 nodos cada 0,5 s con 1 worker: la cola crece y la latencia sube.</span></button>
  <button class="preset" data-p="falla"><b>Falla de un nodo</b><span>3 workers; a los 20 s muere uno sin aviso. No se pierden eventos.</span></button>
  <button class="preset" data-p="pico"><b>Hora pico</b><span>Muchos atascos y accidentes en las 3 avenidas, 4 workers.</span></button>
 </div>

 <div class="grid3">
  <div class="card"><h2>1. Trafico en las vias</h2>
   <p class="sub">Simula los carros: que tan seguido aparece un atasco o un accidente en cada sensor.</p>
   <label>Escenario de trafico</label>
   <select id="scen"><option value="fluido">Fluido (sin incidentes)</option><option value="normal" selected>Normal (1 % atasco, 0,3 % accidente)</option>
    <option value="pico">Hora pico (8 % atasco, 2 % accidente)</option><option value="custom">Personalizado</option></select>
   <div class="row2"><div><label>Prob. atasco (%)</label><input id="pc" type="number" step="0.1" min="0" max="50" value="1"></div>
   <div><label>Prob. accidente (%)</label><input id="pa" type="number" step="0.1" min="0" max="20" value="0.3"></div></div>
   <div class="row2"><div><label>Duracion (s)</label><input id="dur" type="number" min="5" max="300" value="60"></div>
   <div><label>Seed (repetible)</label><input id="seed" type="number" value="42"></div></div>
   <div class="calc">Atasco: 40-60 vehiculos a 6-16 km/h. Accidente: 0-3 vehiculos a 0-3 km/h. Normal: ~22 vehiculos a ~45 km/h.</div>
  </div>

  <div class="card"><h2>2. Nodos (sensores)</h2>
   <p class="sub">Cada nodo es un sensor simulado en una avenida que envia un evento (conteo y velocidad) cada intervalo.</p>
   <div class="row2"><div><label>Sensores por via (x3 vias)</label><input id="sens" type="number" min="1" max="40" value="5"></div>
   <div><label>Intervalo entre lecturas (s)</label><input id="intv" type="number" step="0.1" min="0.2" max="10" value="1"></div></div>
   <div class="calc" id="nodecalc">-</div>
  </div>

  <div class="card"><h2>3. Workers (nucleos)</h2>
   <p class="sub">Cada worker es un proceso independiente que toma eventos de la cola, calcula el nivel y abre alertas. <b>1 = modelo centralizado; 2 o mas = distribuido.</b></p>
   <div class="row2"><div><label>Numero de workers (1-8)</label><input id="nw" type="number" min="1" max="8" value="3"></div>
   <div><label>Falla automatica a los (s), 0 = no</label><input id="kill" type="number" min="0" max="300" value="0"></div></div>
   <div class="actions" style="margin:10px 0 4px"><button class="btn" id="b-apply">Aplicar ahora</button><button class="btn warn" id="b-kill">Matar un worker ahora</button></div>
   <div id="wlist" class="muted" style="font-size:12px">-</div>
  </div>
 </div>

 <div class="actions">
  <button class="btn pri" id="b-start">Iniciar simulacion</button>
  <div class="bar"><i id="prog"></i></div><span id="progtxt" class="muted" style="font-size:13px">Sin simulacion en curso</span>
  <button class="btn" id="b-met">Ver metricas</button><button class="btn" id="b-reset">Reiniciar datos</button>
 </div>
 <div id="msg" class="msg"></div>
 <pre id="met" class="hide"></pre>
</section>

<div class="card" style="margin-top:14px">
 <div style="display:flex;justify-content:space-between;align-items:center;gap:10px;flex-wrap:wrap">
  <h2>Estado de las vias (ultimas 3 lecturas de cada nodo)</h2>
  <div class="legend"><span><i style="background:var(--okb);border:1px solid #bfe6cf"></i>normal</span><span><i style="background:var(--modb);border:1px solid #f3d48a"></i>moderado</span><span><i style="background:var(--altb);border:1px solid #f3b49a"></i>alto</span><span><i style="background:var(--crib);border:1px solid #eda0a0"></i>critico (posible accidente)</span></div>
 </div>
 <div id="roads"><p class="muted">Aun no hay datos: inicia una simulacion.</p></div>
</div>

<div class="two">
 <div class="card"><h2>Alertas abiertas</h2><p class="sub">Se abre al detectar el incidente y se cierra sola cuando el nodo vuelve a normal.</p>
  <table><thead><tr><th>Via / nodo</th><th>Tipo</th><th>Nivel</th><th>Hora</th><th>Deteccion</th><th>Avisar a (simulado)</th><th>Worker</th></tr></thead><tbody id="open"></tbody></table></div>
 <div class="card"><h2>Ultimas resueltas</h2><p class="sub">Alertas que ya se cerraron.</p>
  <table><thead><tr><th>Nodo</th><th>Tipo</th><th>Inicio</th><th>Fin</th></tr></thead><tbody id="closed"></tbody></table></div>
</div>
</main>
<script>
const $=id=>document.getElementById(id);
const esc=s=>String(s??'').replace(/[&<>"]/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]));
const SCEN={fluido:[0,0],normal:[1,0.3],pico:[8,2]};
const PRESETS={sano:{scen:'normal',sens:5,intv:1,dur:60,nw:3,kill:0},
 saturado:{scen:'normal',sens:10,intv:0.5,dur:20,nw:1,kill:0},
 falla:{scen:'normal',sens:5,intv:1,dur:60,nw:3,kill:20},
 pico:{scen:'pico',sens:5,intv:1,dur:60,nw:4,kill:0}};
let editing=false;
function setScen(v){ if(SCEN[v]){$('pc').value=SCEN[v][0];$('pa').value=SCEN[v][1];} }
$('scen').onchange=e=>{setScen(e.target.value);calc();};
['pc','pa'].forEach(i=>$(i).oninput=()=>{$('scen').value='custom';});
function calc(){
 const s=+$('sens').value||0,i=+$('intv').value||1,d=+$('dur').value||0,n=s*3,r=n/i;
 $('nodecalc').innerHTML=`<b>${n} nodos</b> (AMZ-01..${String(s).padStart(2,'0')}, DAG, NNU) · <b>${r.toFixed(1)} eventos/s</b> · ~${Math.round(r*d)} eventos en ${d} s.<br>`+
 `Cada worker procesa ~${(1000/15).toFixed(0)} ev/s como maximo teorico (15 ms por evento + base de datos).`;
}
['sens','intv','dur'].forEach(i=>$(i).oninput=calc);
document.querySelectorAll('.preset').forEach(b=>b.onclick=()=>{const p=PRESETS[b.dataset.p];
 $('scen').value=p.scen;setScen(p.scen);$('sens').value=p.sens;$('intv').value=p.intv;$('dur').value=p.dur;$('nw').value=p.nw;$('kill').value=p.kill;calc();
 $('msg').textContent='Escenario cargado: revisa los valores y pulsa Iniciar simulacion.';});
async function post(url,body){const r=await fetch(url,{method:'POST',headers:{'Content-Type':'application/x-www-form-urlencoded'},body:new URLSearchParams(body||{})});
 const j=await r.json().catch(()=>({}));$('msg').textContent=j.msg||'';refresh();return j;}
$('b-start').onclick=()=>post('/simular',{sensors:$('sens').value,interval:$('intv').value,duration:$('dur').value,seed:$('seed').value,
 p_cong:(+$('pc').value)/100,p_acc:(+$('pa').value)/100,workers:$('nw').value,kill_at:$('kill').value});
$('b-apply').onclick=()=>post('/workers',{n:$('nw').value});
$('b-kill').onclick=()=>{if(confirm('Matar un worker al azar para probar la tolerancia a fallas?'))post('/falla');};
$('b-reset').onclick=()=>{if(confirm('Borrar los datos de las corridas y vaciar la cola?'))post('/reset');};
$('b-met').onclick=async()=>{$('met').classList.remove('hide');$('met').textContent='Calculando...';
 const r=await fetch('/api/metricas');$('met').textContent=await r.text();};
const RANK={normal:0,moderado:1,alto:2,critico:3};
function renderRoads(roads,open){const al={};for(const a of open){if((RANK[a.level]||0)>(RANK[al[a.sensor_id]]||0))al[a.sensor_id]=a.level;}
 let h='';for(const r of roads){const list=r.sensors;if(!list.length)continue;
 h+=`<div class="road"><h3>${esc(r.name)}</h3><div class="chips">`+list.map(s=>{const lv=(RANK[al[s.id]]||0)>(RANK[s.level]||0)?al[s.id]:s.level;
  return `<div class="chip ${esc(lv)}" title="Ultimo dato ${esc(s.t)}"><b>${esc(s.id)}${lv!=='normal'?' · '+esc(lv):''}</b>${s.speed} km/h · ${s.count} veh</div>`;}).join('')+`</div></div>`;}
 $('roads').innerHTML=h||'<p class="muted">Aun no hay datos: inicia una simulacion.</p>';}
async function refresh(){
 let d;try{d=await (await fetch('/api/estado')).json();}catch(e){return;}
 const k=d.kpis;$('f-events').textContent=k.events;$('f-open').textContent=k.open;$('f-alerts').textContent=`abiertas ahora · ${k.alerts_total} en total`;
 $('f-queue').textContent=d.queue==null?'n/d':d.queue;
 $('f-lat').textContent=k.lat10!=null?`latencia media ${k.lat10} ms (10 s)`:'esperando eventos';
 renderRoads(d.roads,d.open);
 $('open').innerHTML=d.open.length?d.open.map(a=>`<tr class="${esc(a.level)}"><td>${esc(a.road)}<br><b>${esc(a.sensor_id)}</b></td><td>${esc(a.type)}</td><td>${esc(a.level)}</td><td>${esc(a.t)}</td><td>${a.detection_ms} ms</td><td>${esc(a.entity)}</td><td>${esc(a.worker_id)}</td></tr>`).join(''):'<tr><td colspan="7" class="muted">Sin alertas abiertas</td></tr>';
 $('closed').innerHTML=d.closed.length?d.closed.map(a=>`<tr><td>${esc(a.sensor_id)}</td><td>${esc(a.type)}</td><td>${esc(a.t)}</td><td>${esc(a.tc)}</td></tr>`).join(''):'<tr><td colspan="4" class="muted">Aun no hay</td></tr>';
 if(!d.controls){$('f-nodes').textContent='-';$('f-workers').textContent=k.workers_active;return;}
 $('controls').classList.remove('hide');
 const sim=d.sim||{},pool=d.pool||{alive:[]};
 $('f-nodes').textContent=sim.running?sim.sensors:'-';
 $('f-rate').textContent=sim.running?`${(sim.sensors/sim.interval).toFixed(1)} eventos/s`:'detenidos';
 $('f-workers').textContent=`${pool.alive.length} vivos`;
 const pw=Object.fromEntries((d.per_worker||[]).map(w=>[w.id,w.n]));const mx=Math.max(1,...Object.values(pw));
 $('wlist').innerHTML=(pool.alive.length?pool.alive.map(w=>`<div class="wk"><span class="dot"></span><span style="min-width:120px">${esc(w.id)} (pid ${w.pid})</span><div class="bar"><i style="width:${100*(pw[w.id]||0)/mx}%"></i></div><span>${pw[w.id]||0} ev</span></div>`).join(''):'Sin workers vivos')+
  (pool.dead&&pool.dead.length?pool.dead.map(w=>`<div class="wk"><span class="dot dead"></span><span style="min-width:120px">${esc(w)} (caido)</span><div class="bar"><i style="width:${100*(pw[w]||0)/mx}%;background:#bbb"></i></div><span>${pw[w]||0} ev</span></div>`).join(''):'');
 $('b-start').disabled=!!sim.running;$('b-reset').disabled=!!sim.running;
 if(sim.running){const pct=Math.min(100,100*sim.elapsed/sim.duration);$('prog').style.width=pct+'%';
  $('progtxt').textContent=`Simulando: ${Math.floor(sim.elapsed)} / ${sim.duration} s · ${sim.generated} eventos generados`+(sim.kill_at?` · falla a los ${sim.kill_at} s`:'');}
 else{$('prog').style.width=d.queue>0?'100%':'0';$('progtxt').textContent=d.queue>0?`Simulacion terminada · procesando ${d.queue} eventos atrasados en la cola`:'Sin simulacion en curso';}
}
calc();refresh();setInterval(refresh,2000);
</script></body></html>"""


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=8000)
