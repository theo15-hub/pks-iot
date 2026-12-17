"""Generator flows.json Node-RED. Jalankan: python tools/gen_flows.py
Menghasilkan nodered/flows.json (satu tab 'PKS Monitoring' + dashboard)."""
import json
import os

Z = "tab_pks"
DEV = [
    ("temp-01", "sterilizer", "temperature", "°C"),
    ("temp-02", "sterilizer", "temperature", "°C"),
    ("press-01", "sterilizer", "pressure", "bar"),
    ("press-02", "sterilizer", "pressure", "bar"),
    ("weight-01", "conveyor", "weight", "kg"),
    ("weight-02", "conveyor", "weight", "kg"),
    ("level-01", "cpo_tank", "level", "%"),
    ("level-02", "cpo_tank", "level", "%"),
]
TYPES = [
    # (sensor, judul, satuan, ymin, ymax, gmin, gmax, seg1, seg2)
    ("temperature", "Suhu sterilizer (°C)", "°C", "100", "150", 100, 160, "135", "140"),
    ("pressure", "Tekanan sterilizer (bar)", "bar", "1", "4", 0, 4, "3", "3.3"),
    ("weight", "Berat TBS conveyor (kg)", "kg", "0", "3500", 0, 3500, "", ""),
    ("level", "Level tangki CPO (%)", "%", "0", "100", 0, 100, "90", "95"),
]

nodes = {}
order = {"i": 0}


def add(id_, type_, nout=1, **kw):
    n = {"id": id_, "type": type_}
    n.update(kw)
    if nout is not None:
        n["wires"] = [[] for _ in range(nout)]
    nodes[id_] = n
    return n


def connect(src, dst, port=0):
    nodes[src]["wires"][port].append(dst)


def nxt():
    order["i"] += 1
    return order["i"]


# ---------------------------------------------------------------- config nodes
add("broker", "mqtt-broker", None, name="Mosquitto", broker="mosquitto", port="1883",
    clientid="nodered-pks", autoConnect=True, usetls=False, protocolVersion="4", keepalive="60",
    cleansession=True, autoUnsubscribe=True, birthTopic="", birthQos="0", birthPayload="",
    birthMsg={}, closeTopic="", closeQos="0", closePayload="", closeMsg={}, willTopic="",
    willQos="0", willPayload="", willMsg={}, userProps="", sessionExpiry="")
add("cfg_ui_base", "ui_base", None,
    theme={"name": "theme-light",
           "lightTheme": {"default": "#0094CE", "baseColor": "#0094CE",
                          "baseFont": "-apple-system,BlinkMacSystemFont,Segoe UI,Roboto,Helvetica Neue,sans-serif",
                          "edited": False, "reset": False},
           "darkTheme": {"default": "#097479", "baseColor": "#097479",
                         "baseFont": "-apple-system,BlinkMacSystemFont,Segoe UI,Roboto,Helvetica Neue,sans-serif",
                         "edited": False, "reset": False},
           "customTheme": {"name": "Untitled Theme 1", "default": "#4B7930", "baseColor": "#4B7930",
                           "baseFont": "-apple-system,BlinkMacSystemFont,Segoe UI,Roboto,Helvetica Neue,sans-serif"},
           "themeState": {
               "base-color": {"default": "#0094CE", "value": "#0094CE", "edited": False},
               "page-titlebar-backgroundColor": {"value": "#0094CE", "edited": False},
               "page-backgroundColor": {"value": "#fafafa", "edited": False},
               "page-sidebar-backgroundColor": {"value": "#ffffff", "edited": False},
               "group-textColor": {"value": "#1bbfff", "edited": False},
               "group-borderColor": {"value": "#ffffff", "edited": False},
               "group-backgroundColor": {"value": "#ffffff", "edited": False},
               "widget-textColor": {"value": "#111111", "edited": False},
               "widget-backgroundColor": {"value": "#0094ce", "edited": False},
               "widget-borderColor": {"value": "#ffffff", "edited": False},
               "base-font": {"value": "-apple-system,BlinkMacSystemFont,Segoe UI,Roboto,Helvetica Neue,sans-serif"}},
           "angularTheme": {"primary": "indigo", "accents": "blue", "warn": "red", "background": "grey", "palette": "light"}},
    site={"name": "PKS Monitoring", "hideToolbar": "false", "allowSwipe": "false", "lockMenu": "false",
          "allowTempTheme": "true", "dateFormat": "DD/MM/YYYY", "sizes": {"sx": 48, "sy": 48, "gx": 6, "gy": 6, "cx": 6, "cy": 6, "px": 0, "py": 0}})
add("cfg_ui_tab", "ui_tab", None, name="PKS Monitoring", icon="dashboard", disabled=False, hidden=False)


def group(id_, name, width, o):
    add(id_, "ui_group", None, name=name, tab="cfg_ui_tab", order=o, disp=True, width=str(width), collapse=False, className="")


group("g_trend", "Tren sensor (real-time)", 12, 1)
group("g_gauge", "Nilai terkini", 12, 2)
group("g_dev", "Status perangkat (online/offline)", 6, 3)
group("g_act", "Status aktuator virtual", 6, 4)
group("g_alert", "Alert terbaru", 12, 5)
group("g_ctrl", "Kontrol manual aktuator", 12, 6)

add(Z, "tab", None, label="PKS Monitoring", disabled=False, info="Flow utama: ingest MQTT, dashboard, aturan, aktuator virtual")


def pos(n, x, y):
    n["z"] = Z
    n["x"] = x
    n["y"] = y
    return n


# ---------------------------------------------------------------- JS helpers
INFLUX_HDR = r"""
const influxMsg = (bucket, line) => ({
  url: 'http://influxdb:8086/api/v2/write?org=pks&bucket=' + bucket + '&precision=ms',
  headers: { 'Authorization': 'Token ' + (env.get('INFLUX_TOKEN') || ''), 'Content-Type': 'text/plain; charset=utf-8' },
  payload: line
});
const esc = s => String(s).replace(/([ ,=])/g, '\\$1');
const q = s => '"' + String(s).replace(/\\/g, '\\\\').replace(/"/g, '\\"') + '"';
"""

F_ROUTE = r"""
// Parse payload sensor, catat last-seen, lalu sebar ke chart, gauge, dan mesin aturan
const DEVICES = __DEVICES__;
const TYPES = ['temperature', 'pressure', 'weight', 'level'];
let p = msg.payload;
if (typeof p === 'string') { try { p = JSON.parse(p); } catch (e) { return null; } }
if (!p || typeof p.value !== 'number' || !p.device_id) { return null; }
const parts = msg.topic.split('/');
const sensor = parts[3];
const seen = flow.get('lastSeen') || {};
seen[p.device_id] = { ts: Date.now(), sensor: sensor, location: parts[1], value: p.value, unit: p.unit };
flow.set('lastSeen', seen);
const out = new Array(13).fill(null);
const ti = TYPES.indexOf(sensor);
if (ti >= 0) { out[ti] = { topic: p.device_id, payload: p.value }; }
const di = DEVICES.indexOf(p.device_id);
if (di >= 0) { out[4 + di] = { topic: p.device_id, payload: p.value }; }
out[12] = { payload: { device_id: p.device_id, sensor: sensor, location: parts[1], value: p.value, unit: p.unit, ts: p.timestamp } };
return out;
"""

F_RULES = r"""
// Mesin aturan threshold (F5) + aksi otomatis ke aktuator (F6 mode otomatis).
// Hysteresis + hold time: alert 'triggered' hanya saat transisi normal->langgar; 'resolved' saat kembali normal
// DAN sudah bertahan minimal 'hold' ms (mencegah katup buka-tutup berulang / chattering).
const RULES = [
  { id: 'R1_TEMP_HIGH', sensor: 'temperature', sev: 'critical', trig: v => v > 135, clr: v => v <= 132, hold: 20000,
    thr: '> 135 C', text: 'Suhu sterilizer melebihi 135 C',
    on: [['steam_valve', 'OFF'], ['cooling_pump', 'ON']], off: [['steam_valve', 'ON'], ['cooling_pump', 'OFF']] },
  { id: 'R2_PRESS_HIGH', sensor: 'pressure', sev: 'critical', trig: v => v > 3.0, clr: v => v <= 2.9, hold: 20000,
    thr: '> 3.0 bar', text: 'Tekanan sterilizer di atas 3,0 bar',
    on: [['steam_valve', 'OFF'], ['alarm', 'ON']], off: [['steam_valve', 'ON'], ['alarm', 'OFF']] },
  { id: 'R3_PRESS_LOW', sensor: 'pressure', sev: 'warning', trig: v => v < 2.5, clr: v => v >= 2.6,
    thr: '< 2.5 bar', text: 'Tekanan sterilizer di bawah 2,5 bar', on: [], off: [] },
  { id: 'R4_LEVEL_HIGH', sensor: 'level', sev: 'critical', trig: v => v > 90, clr: v => v <= 88,
    thr: '> 90 %', text: 'Level tangki CPO melebihi 90 %', on: [['alarm', 'ON']], off: [['alarm', 'OFF']] }
];
const d = msg.payload;
const active = flow.get('activeAlerts') || {};
const act = flow.get('act') || {};
const auto = flow.get('autoMode') !== false;
const alerts = [];
const cmds = [];
const heldByOther = (actuator, exceptKey) => Object.keys(active).some(k => {
  if (k === exceptKey) { return false; }
  const r = RULES.find(x => x.id === k.split('|')[0]);
  return r && r.on.some(a => a[0] === actuator);
});
const pushCmd = (a, state, rule) => {
  if (!auto) { return; }
  if (act[a] && act[a].state === state) { return; }
  cmds.push({ topic: 'pks/cmd/' + a, qos: 1, retain: false,
    payload: { command: state, source: 'auto', reason: rule.id, timestamp: new Date().toISOString() } });
};
for (const r of RULES) {
  if (r.sensor !== d.sensor) { continue; }
  const key = r.id + '|' + d.device_id;
  const isActive = !!active[key];
  if (!isActive && r.trig(d.value)) {
    active[key] = Date.now();
    alerts.push({ payload: { rule: r.id, device_id: d.device_id, severity: r.sev, state: 'triggered', value: d.value,
      threshold: r.thr, message: r.text + ((auto || !r.on.length) ? '' : ' (mode manual: aksi otomatis ditahan)'), ts: Date.now() } });
    r.on.forEach(x => pushCmd(x[0], x[1], r));
  } else if (isActive && r.clr(d.value) && (Date.now() - active[key] >= (r.hold || 0))) {
    delete active[key];
    alerts.push({ payload: { rule: r.id, device_id: d.device_id, severity: 'info', state: 'resolved', value: d.value,
      threshold: r.thr, message: r.id + ' kembali normal', ts: Date.now() } });
    r.off.forEach(x => { if (!heldByOther(x[0], key)) { pushCmd(x[0], x[1], r); } });
  }
}
flow.set('activeAlerts', active);
return [alerts, cmds];
"""

F_ALERT_INFLUX = INFLUX_HDR + r"""
const a = msg.payload;
const line = 'alert_event,rule=' + esc(a.rule) + ',device_id=' + esc(a.device_id) + ',severity=' + a.severity +
  ',state=' + a.state + ' value=' + a.value + ',threshold=' + q(a.threshold) + ',message=' + q(a.message) + ' ' + a.ts;
return influxMsg('pks_events', line);
"""

F_ALERT_HTML = r"""
const list = flow.get('alertList') || [];
list.unshift(msg.payload);
if (list.length > 15) { list.length = 15; }
flow.set('alertList', list);
const col = { critical: '#c62828', warning: '#ef6c00', info: '#2e7d32' };
let h = '<table style="width:100%;font-size:12px;border-collapse:collapse"><tr style="text-align:left"><th>Waktu</th><th>Level</th><th>Status</th><th>Perangkat</th><th>Nilai</th><th>Pesan</th></tr>';
list.forEach(a => {
  const t = new Date(a.ts).toLocaleTimeString('id-ID', { timeZone: 'Asia/Jakarta' });
  h += '<tr style="border-top:1px solid #ddd"><td>' + t + '</td><td style="color:' + col[a.severity] + ';font-weight:bold">' + a.severity +
    '</td><td>' + a.state + '</td><td>' + a.device_id + '</td><td>' + a.value + '</td><td>' + a.message + '</td></tr>';
});
h += '</table>';
return { payload: h };
"""

F_ACTUATOR = INFLUX_HDR + r"""
// Aktuator virtual: terima perintah (otomatis/manual), ubah state, publikasikan status (retained).
const names = ['steam_valve', 'cooling_pump', 'alarm'];
const name = msg.topic.split('/')[2];
if (!names.includes(name)) { return null; }
let c = msg.payload;
if (typeof c === 'string') { try { c = JSON.parse(c); } catch (e) { return null; } }
if (!c || !c.command) { return null; }
const act = flow.get('act') || {
  steam_valve: { state: 'ON', setpoint: 100 }, cooling_pump: { state: 'OFF' }, alarm: { state: 'OFF' } };
const cur = act[name] || { state: 'OFF' };
if (c.command === 'ON' || c.command === 'OFF') {
  cur.state = c.command;
} else if (c.command === 'SETPOINT' && name === 'steam_valve' && typeof c.value === 'number') {
  cur.setpoint = Math.max(0, Math.min(100, c.value));
} else { return null; }
cur.source = c.source || 'manual';
cur.reason = c.reason || '';
act[name] = cur;
flow.set('act', act);
const status = { topic: 'pks/status/' + name, qos: 1, retain: true,
  payload: { actuator: name, state: cur.state, setpoint: name === 'steam_valve' ? cur.setpoint : undefined,
             source: cur.source, reason: cur.reason, timestamp: new Date().toISOString() } };
const line = 'actuator_event,actuator=' + esc(name) + ',source=' + esc(cur.source) + ',state=' + cur.state +
  ' setpoint=' + (cur.setpoint === undefined ? 0 : cur.setpoint) + ',reason=' + q(cur.reason) + ' ' + Date.now();
return [status, influxMsg('pks_events', line)];
"""

F_STATUS_VIEW = r"""
const NAMES = ['steam_valve', 'cooling_pump', 'alarm'];
const LABEL = { steam_valve: 'Katup uap sterilizer', cooling_pump: 'Pompa pendingin', alarm: 'Alarm' };
let p = msg.payload;
if (typeof p === 'string') { try { p = JSON.parse(p); } catch (e) { return null; } }
if (!p || !p.actuator) { return null; }
const view = flow.get('statusView') || {};
view[p.actuator] = p;
flow.set('statusView', view);
let h = '<table style="width:100%;font-size:13px;border-collapse:collapse"><tr style="text-align:left"><th>Aktuator</th><th>Status</th><th>Sumber</th><th>Alasan</th></tr>';
NAMES.forEach(n => {
  const s = view[n];
  if (!s) { h += '<tr><td>' + LABEL[n] + '</td><td colspan="3">-</td></tr>'; return; }
  const on = s.state === 'ON';
  let txt;
  if (n === 'steam_valve') { txt = on ? 'TERBUKA (' + s.setpoint + '%)' : 'TERTUTUP'; } else { txt = on ? 'MENYALA' : 'MATI'; }
  const col = (n === 'alarm' && on) ? '#c62828' : (on ? '#2e7d32' : '#757575');
  h += '<tr style="border-top:1px solid #ddd"><td>' + LABEL[n] + '</td><td style="color:' + col + ';font-weight:bold">' + txt +
    '</td><td>' + (s.source || '') + '</td><td>' + (s.reason || '') + '</td></tr>';
});
h += '</table>';
const out = [{ payload: h }, null];
if (p.actuator === 'steam_valve' && typeof p.setpoint === 'number') { out[1] = { payload: p.setpoint }; }
return out;
"""

F_MANUAL = r"""
// Dashboard (switch/slider) -> perintah MQTT. msg.topic = nama aktuator.
let c;
if (typeof msg.payload === 'boolean') { c = { command: msg.payload ? 'ON' : 'OFF' }; }
else if (typeof msg.payload === 'number') { c = { command: 'SETPOINT', value: msg.payload }; }
else { return null; }
c.source = 'manual';
c.reason = 'dashboard';
c.timestamp = new Date().toISOString();
return { topic: 'pks/cmd/' + msg.topic, qos: 1, retain: false, payload: c };
"""

F_MODE = r"""
const on = !!msg.payload;
flow.set('autoMode', on);
node.status({ fill: on ? 'green' : 'yellow', shape: 'dot', text: on ? 'AUTO' : 'MANUAL' });
return { payload: on
  ? '<b>Mode kendali: <span style="color:#2e7d32">OTOMATIS</span></b> (aturan F5 mengendalikan aktuator)'
  : '<b>Mode kendali: <span style="color:#ef6c00">MANUAL</span></b> (aturan hanya mencatat alert; aktuator dikendalikan tombol)' };
"""

F_ONLINE = r"""
const DEV = __DEVFULL__;
const seen = flow.get('lastSeen') || {};
const now = Date.now();
let h = '<table style="width:100%;font-size:12px;border-collapse:collapse"><tr style="text-align:left"><th>Perangkat</th><th>Lokasi</th><th>Status</th><th>Terakhir</th><th>Nilai</th></tr>';
DEV.forEach(d => {
  const s = seen[d[0]];
  const age = s ? (now - s.ts) : null;
  const on = s && age < 10000;
  h += '<tr style="border-top:1px solid #ddd"><td>' + d[0] + '</td><td>' + d[1] + '</td><td style="font-weight:bold;color:' + (on ? '#2e7d32' : '#c62828') + '">' +
    (on ? 'ONLINE' : 'OFFLINE') + '</td><td>' + (s ? Math.round(age / 1000) + ' dtk lalu' : '-') + '</td><td>' + (s ? s.value + ' ' + (s.unit || '') : '-') + '</td></tr>';
});
h += '</table>';
return { payload: h };
"""

F_INIT = r"""
// Inisialisasi state saat deploy/start: aktuator default, mode otomatis, status retained.
const act = {
  steam_valve: { state: 'ON', setpoint: 100, source: 'init', reason: '' },
  cooling_pump: { state: 'OFF', source: 'init', reason: '' },
  alarm: { state: 'OFF', source: 'init', reason: '' } };
flow.set('act', act);
flow.set('autoMode', true);
flow.set('activeAlerts', {});
const msgs = Object.keys(act).map(n => ({ topic: 'pks/status/' + n, qos: 1, retain: true,
  payload: { actuator: n, state: act[n].state, setpoint: n === 'steam_valve' ? 100 : undefined,
             source: 'init', reason: '', timestamp: new Date().toISOString() } }));
return [msgs, { payload: true }];
"""


F_MODESYNC = r"""
return { payload: flow.get('autoMode') !== false };
"""

dev_ids = json.dumps([d[0] for d in DEV])
dev_full = json.dumps([[d[0], d[1], d[2]] for d in DEV])


def fn(id_, name, code, outputs, x, y):
    return pos(add(id_, "function", outputs, name=name, func=code.strip() + "\n", outputs=outputs,
                   timeout=0, noerr=0, initialize="", finalize="", libs=[]), x, y)


def comment(id_, name, x, y):
    pos(add(id_, "comment", 0, name=name, info=""), x, y)
    nodes[id_]["wires"] = []


# ---------------------------------------------------------------- Flow 1: ingest + dashboard
comment("c1", "Flow 1 - MQTT sensor -> chart, gauge, status perangkat, mesin aturan", 330, 20)
pos(add("in_sensor", "mqtt in", 1, name="pks/+/+/+", topic="pks/+/+/+", qos="1", datatype="json",
        broker="broker", nl=False, rap=True, rh=0, inputs=0), 130, 80)
fn("f_route", "Parse + route", F_ROUTE.replace("__DEVICES__", dev_ids), 13, 340, 80)
connect("in_sensor", "f_route")

for i, (sensor, title, unit, ymin, ymax, gmin, gmax, s1, s2) in enumerate(TYPES):
    cid = f"chart_{sensor}"
    pos(add(cid, "ui_chart", 1, name=title, group="g_trend", order=nxt(), width=6, height=5, label=title,
            chartType="line", legend="true", xformat="HH:mm:ss", interpolate="linear", nodata="Menunggu data...",
            dot=False, ymin=ymin, ymax=ymax, removeOlder=15, removeOlderPoints="", removeOlderUnit="60",
            cutout=0, useOneColor=False, useUTC=False,
            colors=["#1f77b4", "#ff7f0e", "#2ca02c", "#d62728", "#9467bd", "#8c564b", "#e377c2", "#7f7f7f", "#bcbd22", "#17becf"],
            outputs=1, useDifferentColor=False, className=""), 640, 80 + i * 50)
    connect("f_route", cid, i)

for j, (dev, loc, sensor, unit) in enumerate(DEV):
    t = next(x for x in TYPES if x[0] == sensor)
    gid = f"gauge_{dev}"
    pos(add(gid, "ui_gauge", 0, name=dev, group="g_gauge", order=nxt(), width=3, height=3, gtype="gage",
            title=dev, label=unit, format="{{value | number:1}}", min=t[5], max=t[6],
            colors=["#00b500", "#e6e600", "#ca3838"], seg1=t[7], seg2=t[8], diff=False, className=""),
        640, 300 + j * 40)
    nodes[gid]["wires"] = []
    connect("f_route", gid, 4 + j)

pos(add("inj_online", "inject", 1, name="tiap 5 detik", props=[{"p": "payload"}], repeat="5", crontab="",
        once=True, onceDelay="2", topic="", payload="", payloadType="date"), 130, 700)
fn("f_online", "Status online/offline", F_ONLINE.replace("__DEVFULL__", dev_full), 1, 340, 700)
pos(add("ui_dev", "ui_template", 1, name="Tabel perangkat", group="g_dev", order=nxt(), width=6, height=9,
        format='<div ng-bind-html="msg.payload | trusted"></div>', storeOutMessages=True, fwdInMessages=True,
        resendOnRefresh=True, templateScope="local", className=""), 640, 700)
connect("inj_online", "f_online")
connect("f_online", "ui_dev")

# ---------------------------------------------------------------- Flow 2: rules, alerts, influx events
comment("c2", "Flow 2 - Aturan threshold (F5) -> alert (InfluxDB + dashboard) + perintah otomatis", 330, 780)
fn("f_rules", "Aturan threshold", F_RULES, 2, 340, 840)
connect("f_route", "f_rules", 12)
fn("f_alert_influx", "Alert -> Influx (pks_events)", F_ALERT_INFLUX, 1, 640, 800)
fn("f_alert_html", "Alert -> daftar dashboard", F_ALERT_HTML, 1, 640, 860)
connect("f_rules", "f_alert_influx", 0)
connect("f_rules", "f_alert_html", 0)
pos(add("ui_alerts", "ui_template", 1, name="Daftar alert", group="g_alert", order=nxt(), width=12, height=7,
        format='<div ng-bind-html="msg.payload | trusted"></div>', storeOutMessages=True, fwdInMessages=True,
        resendOnRefresh=True, templateScope="local", className=""), 920, 860)
connect("f_alert_html", "ui_alerts")
pos(add("http_influx", "http request", 1, name="Tulis ke InfluxDB", method="POST", ret="txt", paytoqs="ignore",
        url="", tls="", persist=False, proxy="", insecureHTTPParser=False, authType="", senderr=False,
        headers=[]), 920, 800)
pos(add("dbg_influx", "debug", 0, name="Hasil tulis Influx (statusCode)", active=False, tosidebar=True, console=False,
        tostatus=True, complete="statusCode", targetType="msg", statusVal="statusCode", statusType="msg"), 1170, 800)
nodes["dbg_influx"]["wires"] = []
connect("f_alert_influx", "http_influx")
connect("http_influx", "dbg_influx")

# ---------------------------------------------------------------- Flow 3: aktuator virtual
comment("c3", "Flow 3 - Aktuator virtual: perintah pks/cmd/# -> status pks/status/# (retained)", 330, 940)
pos(add("in_cmd", "mqtt in", 1, name="pks/cmd/+", topic="pks/cmd/+", qos="1", datatype="json", broker="broker",
        nl=False, rap=True, rh=0, inputs=0), 130, 1000)
fn("f_actuator", "Aktuator virtual", F_ACTUATOR, 2, 340, 1000)
connect("in_cmd", "f_actuator")
pos(add("out_status", "mqtt out", 0, name="pks/status/#", topic="", qos="", retain="", respTopic="",
        contentType="", userProps="", correl="", expiry="", broker="broker"), 640, 1000)
nodes["out_status"]["wires"] = []
connect("f_actuator", "out_status", 0)
connect("f_actuator", "http_influx", 1)
pos(add("out_cmd", "mqtt out", 0, name="pks/cmd/#", topic="", qos="", retain="", respTopic="",
        contentType="", userProps="", correl="", expiry="", broker="broker"), 640, 1060)
nodes["out_cmd"]["wires"] = []
connect("f_rules", "out_cmd", 1)

# ---------------------------------------------------------------- Flow 4: status view + kontrol manual + init
comment("c4", "Flow 4 - Tampilan status aktuator, kontrol manual, mode AUTO/MANUAL, inisialisasi", 330, 1120)
pos(add("in_status", "mqtt in", 1, name="pks/status/+", topic="pks/status/+", qos="1", datatype="json",
        broker="broker", nl=False, rap=True, rh=0, inputs=0), 130, 1180)
fn("f_status_view", "Tampilan status + sinkron switch", F_STATUS_VIEW, 2, 340, 1180)
connect("in_status", "f_status_view")
pos(add("ui_actstatus", "ui_template", 1, name="Status aktuator", group="g_act", order=nxt(), width=6, height=4,
        format='<div ng-bind-html="msg.payload | trusted"></div>', storeOutMessages=True, fwdInMessages=True,
        resendOnRefresh=True, templateScope="local", className=""), 640, 1180)
connect("f_status_view", "ui_actstatus", 0)

fn("f_manual", "Perintah manual", F_MANUAL, 1, 640, 1300)
connect("f_manual", "out_cmd")

pos(add("ui_modetxt", "ui_template", 1, name="Mode kendali", group="g_ctrl", order=nxt(), width=12, height=1,
        format='<div ng-bind-html="msg.payload | trusted"></div>', storeOutMessages=True, fwdInMessages=True,
        resendOnRefresh=True, templateScope="local", className=""), 640, 1640)

BTN = [
    ("steam_valve", "Buka katup uap", True, "#2e7d32"),
    ("steam_valve", "Tutup katup uap", False, "#c62828"),
    ("cooling_pump", "Nyalakan pompa", True, "#2e7d32"),
    ("cooling_pump", "Matikan pompa", False, "#c62828"),
    ("alarm", "Nyalakan alarm", True, "#2e7d32"),
    ("alarm", "Matikan alarm", False, "#c62828"),
]
for k, (act, label, val, col) in enumerate(BTN):
    bid = "btn_%s_%s" % (act, "on" if val else "off")
    pos(add(bid, "ui_button", 1, name=label, group="g_ctrl", order=nxt(), width=3, height=1, passthru=False,
            label=label, tooltip="", color="#ffffff", bgcolor=col, className="", icon="",
            payload="true" if val else "false", payloadType="bool", topic=act, topicType="str"), 340, 1300 + k * 40)
    connect(bid, "f_manual")

fn("f_mode", "Set mode", F_MODE, 1, 640, 1580)
for label, val, col in [("Mode OTOMATIS", True, "#1565c0"), ("Mode MANUAL", False, "#ef6c00")]:
    bid = "btn_mode_auto" if val else "btn_mode_manual"
    pos(add(bid, "ui_button", 1, name=label, group="g_ctrl", order=nxt(), width=3, height=1, passthru=False,
            label=label, tooltip="", color="#ffffff", bgcolor=col, className="", icon="",
            payload="true" if val else "false", payloadType="bool", topic="mode", topicType="str"),
        340, 1560 + (0 if val else 40))
    connect(bid, "f_mode")
connect("f_mode", "ui_modetxt")

pos(add("sl_valve", "ui_slider", 1, name="Setpoint katup uap", label="Bukaan katup uap (%)", tooltip="", group="g_ctrl",
        order=nxt(), width=12, height=1, passthru=False, outs="end", topic="steam_valve", topicType="str",
        min=0, max=100, step=5, className=""), 340, 1460)
connect("sl_valve", "f_manual")
connect("f_status_view", "sl_valve", 1)

pos(add("inj_init", "inject", 1, name="inisialisasi saat start", props=[{"p": "payload"}], repeat="", crontab="",
        once=True, onceDelay="3", topic="", payload="", payloadType="date"), 130, 1600)
fn("f_init", "Init aktuator + mode", F_INIT, 2, 340, 1600)
connect("inj_init", "f_init")
connect("f_init", "out_status", 0)
connect("f_init", "f_mode", 1)

# ---------------------------------------------------------------- tulis file
flows = list(nodes.values())
# urutan output ui_group order mengikuti: ui_base, tab, groups
out = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "nodered", "flows.json")
with open(out, "w", encoding="utf-8") as f:
    json.dump(flows, f, ensure_ascii=False, indent=2)
print(f"OK: {len(flows)} node -> {os.path.normpath(out)}")
