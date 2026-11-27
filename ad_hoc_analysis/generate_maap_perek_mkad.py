import pandas as pd, json, re
from pathlib import Path

src = "data/perekrestok_tt.xlsx"
df = pd.read_excel(src)

def clean(v):
    if pd.isna(v): return ""
    if isinstance(v, (int, float)) and float(v).is_integer(): return str(int(v))
    return str(v).strip()

points, bad = [], []
for i, row in df.iterrows():
    coord = clean(row.get("Координаты", ""))
    m = re.match(r'^\s*(-?\d+(?:\.\d+)?)\s*,\s*(-?\d+(?:\.\d+)?)\s*$', coord)
    if not m:
        bad.append(i + 2); continue
    lat, lon = map(float, m.groups())
    if not (-90 <= lat <= 90 and -180 <= lon <= 180):
        bad.append(i + 2); continue
    d = {str(c): clean(row[c]) for c in df.columns if c != "Координаты"}
    d["lat"] = lat; d["lon"] = lon; d["id"] = str(i + 1)
    points.append(d)

payload = json.dumps(points, ensure_ascii=False, separators=(',', ':'))

html_doc = r'''<!doctype html>
<html lang="ru">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<meta name="color-scheme" content="light">
<title>Перекрёсток — карта торговых точек</title>
<link rel="preconnect" href="https://fonts.googleapis.com">
<link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
<link href="https://fonts.googleapis.com/css2?family=Manrope:wght@600;700;800&family=Inter:wght@400;500;600;700&display=swap" rel="stylesheet">
<link rel="stylesheet" href="https://unpkg.com/leaflet@1.9.4/dist/leaflet.css">
<link rel="stylesheet" href="https://unpkg.com/leaflet.markercluster@1.5.3/dist/MarkerCluster.css">
<style>
:root{
  --brand:#009B4E;--brand-600:#00813F;--brand-soft:#E9F7F0;--brand-line:#CDEBDC;
  --ink:#0B1220;--ink-2:#1E293B;--muted:#64748B;--faint:#94A3B8;
  --line:#E7EBF1;--bg:#F6F8FA;--card:#FFFFFF;
  --shadow-md:0 8px 24px -8px rgba(15,23,42,.18),0 2px 6px rgba(15,23,42,.05);
  --shadow-lg:0 28px 56px -18px rgba(15,23,42,.30);
}
*{box-sizing:border-box}
html,body{height:100%;margin:0}
body{font-family:Inter,system-ui,-apple-system,"Segoe UI",sans-serif;color:var(--ink);background:var(--bg);-webkit-font-smoothing:antialiased}
.app{height:100dvh;display:grid;grid-template-columns:376px 1fr;overflow:hidden}

.sidebar{background:var(--card);border-right:1px solid var(--line);display:flex;flex-direction:column;min-height:0;z-index:500}
.brand{display:flex;align-items:center;gap:12px;padding:18px 20px 14px}
.logo{width:40px;height:40px;border-radius:12px;flex:none;background:linear-gradient(150deg,#12B863,#00793C);color:#fff;display:grid;place-items:center;font-family:Manrope;font-weight:800;font-size:20px;box-shadow:0 8px 18px -8px rgba(0,155,78,.9),inset 0 1px 0 rgba(255,255,255,.35)}
h1{font-family:Manrope;font-size:15.5px;font-weight:800;letter-spacing:-.01em;margin:0;line-height:1.2}
.eyebrow{font-size:9px;font-weight:800;letter-spacing:.16em;text-transform:uppercase;color:var(--faint);margin-bottom:4px}

.stats{display:grid;grid-template-columns:repeat(3,1fr);gap:8px;padding:0 20px 16px}
.stat{border:1px solid var(--line);border-radius:12px;padding:10px 11px;background:linear-gradient(180deg,#FCFDFE,#F6F8FA);min-width:0}
.stat b{display:block;font-family:Manrope;font-size:18px;font-weight:800;letter-spacing:-.03em;line-height:1.15;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
.stat span{display:block;margin-top:3px;font-size:9px;font-weight:800;letter-spacing:.07em;text-transform:uppercase;color:var(--faint);white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
.stat:first-child{background:var(--brand-soft);border-color:var(--brand-line)}
.stat:first-child b{color:var(--brand-600)}
.stat:first-child span{color:#3F8A67}

.filters{flex:1;min-height:0;overflow-y:auto;overscroll-behavior:contain;padding:0 20px 16px}
.filters::-webkit-scrollbar{width:9px}
.filters::-webkit-scrollbar-thumb{background:#DCE3EC;border-radius:99px;border:3px solid #fff}
.filters::-webkit-scrollbar-thumb:hover{background:#C3CDDA}
.section{padding:14px 0;border-top:1px solid var(--line)}
.section:first-child{border-top:0;padding-top:2px}
.sec-title{display:flex;align-items:center;gap:8px;font-size:9.5px;font-weight:800;letter-spacing:.11em;text-transform:uppercase;color:var(--faint);margin:0 0 10px}
.sec-title::after{content:'';flex:1;height:1px;background:var(--line)}
label.fld{display:block;font-size:10.5px;font-weight:700;color:#475569;margin:10px 0 5px}
.search{position:relative}
.search svg{position:absolute;left:11px;top:50%;transform:translateY(-50%);width:14px;height:14px;color:var(--faint);pointer-events:none}
.search input{padding-left:32px!important;padding-right:32px!important}
.clr{position:absolute;right:5px;top:50%;transform:translateY(-50%);width:24px;height:24px;border:0;border-radius:7px;background:#F1F5F9;color:var(--muted);font-size:15px;line-height:1;cursor:pointer;display:none;padding:0}
.clr.show{display:block}
.clr:hover{background:#E2E8F0;color:var(--ink)}

input[type=text],select{width:100%;height:37px;border:1px solid #E1E7EF;background:#fff;border-radius:10px;padding:0 11px;font-family:inherit;font-size:12px;font-weight:500;color:var(--ink-2);outline:none;transition:border-color .15s,box-shadow .15s}
input[type=text]::placeholder{color:#AEB9C7;font-weight:400}
input[type=text]:hover,select:hover{border-color:#D2DAE4}
input[type=text]:focus,select:focus{border-color:#7ED0A5;box-shadow:0 0 0 3.5px rgba(0,155,78,.12)}
select{appearance:none;-webkit-appearance:none;background-image:url("data:image/svg+xml;utf8,<svg xmlns='http://www.w3.org/2000/svg' width='12' height='12' viewBox='0 0 24 24' fill='none' stroke='%2394A3B8' stroke-width='2.6' stroke-linecap='round' stroke-linejoin='round'><polyline points='6 9 12 15 18 9'/></svg>");background-repeat:no-repeat;background-position:right 10px center;padding-right:28px;cursor:pointer}


.multi-select{position:relative;width:100%;font-size:12px}
.multi-trigger{width:100%;height:37px;border:1px solid #E1E7EF;background:#fff;
  border-radius:10px;padding:0 11px;font-family:inherit;font-size:12px;
  font-weight:500;color:var(--ink-2);display:flex;align-items:center;
  justify-content:space-between;gap:8px;cursor:pointer;text-align:left}
.multi-trigger:hover{border-color:#D2DAE4}
.multi-select.open .multi-trigger{border-color:#7ED0A5;box-shadow:0 0 0 3px rgba(0,155,78,.10)}
.multi-caption{overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.multi-arrow{color:#94A3B8;flex:none}
.multi-panel{display:none;margin-top:5px;padding:8px;border:1px solid #E1E7EF;
  border-radius:10px;background:#fff;box-shadow:0 5px 16px rgba(15,23,42,.08)}
.multi-select.open .multi-panel{display:block}
.multi-search{width:100%;height:32px!important;margin-bottom:7px;padding:0 9px!important}
.multi-options{max-height:180px;overflow-y:auto;display:grid;gap:2px}
.multi-option{display:flex;align-items:center;gap:8px;padding:6px 5px;
  border-radius:6px;font-size:11.5px;color:#334155;cursor:pointer;min-width:0}
.multi-option:hover{background:#F1F5F9}
.multi-option span{overflow-wrap:anywhere}
.multi-option input{margin:0;accent-color:#009B4E;flex:none}
.multi-empty{padding:8px 5px;color:#94A3B8;font-size:11px}

.grid2{display:grid;grid-template-columns:1fr 1fr;gap:9px}
.switches{display:grid;gap:7px}
.switch{display:flex;align-items:center;justify-content:space-between;gap:10px;padding:9px 11px;border:1px solid #E7EBF1;border-radius:10px;background:#FCFDFE;font-size:11.5px;font-weight:600;color:#334155;cursor:pointer;transition:background .15s,border-color .15s;margin:0}
.switch:hover{background:#F6F8FA;border-color:#DCE3EC}
.switch input{appearance:none;-webkit-appearance:none;width:34px;height:20px;border-radius:999px;background:#DDE4ED;position:relative;cursor:pointer;transition:background .18s;flex:none;margin:0}
.switch input::after{content:'';position:absolute;top:2px;left:2px;width:16px;height:16px;border-radius:50%;background:#fff;transition:transform .18s cubic-bezier(.4,0,.2,1);box-shadow:0 1px 3px rgba(15,23,42,.28)}
.switch input:checked{background:var(--brand)}
.switch input:checked::after{transform:translateX(14px)}
.switch input:focus-visible{box-shadow:0 0 0 3.5px rgba(0,155,78,.18)}

.btnrow{display:grid;grid-template-columns:1fr 1fr;gap:8px;margin-top:11px}
.btn{height:37px;border:1px solid #E1E7EF;background:#fff;border-radius:10px;font-family:inherit;font-size:11.5px;font-weight:700;color:var(--ink-2);cursor:pointer;transition:.15s;display:inline-flex;align-items:center;justify-content:center;gap:6px;padding:0 10px}
.btn:hover{background:#F8FAFC;border-color:#CBD5E1}
.btn.primary{background:var(--ink);border-color:var(--ink);color:#fff}
.btn.primary:hover{background:#1E293B;border-color:#1E293B}
.btn.full{width:100%;margin-top:2px}

.sidefoot{padding:11px 20px 13px;border-top:1px solid var(--line);font-size:10.5px;line-height:1.5;color:var(--faint);background:#FCFDFE}
.sidefoot b{color:var(--muted);font-weight:700}

.mapwrap{position:relative;min-width:0;overflow:hidden}
#map{height:100%;width:100%;background:#EDF1F5}

.topbar{position:absolute;z-index:450;top:16px;left:16px;right:16px;display:flex;justify-content:space-between;align-items:flex-start;gap:10px;pointer-events:none}
.chip{pointer-events:auto;display:inline-flex;align-items:center;gap:8px;background:rgba(255,255,255,.93);backdrop-filter:blur(12px) saturate(160%);-webkit-backdrop-filter:blur(12px) saturate(160%);border:1px solid rgba(226,232,240,.9);border-radius:12px;padding:9px 13px;box-shadow:var(--shadow-md);font-size:11.5px;font-weight:700;color:var(--ink-2);white-space:nowrap}
.chip .pin{width:8px;height:8px;border-radius:50%;background:var(--brand);box-shadow:0 0 0 3px rgba(0,155,78,.16)}
.seg{pointer-events:auto;display:flex;gap:2px;background:rgba(255,255,255,.93);backdrop-filter:blur(12px) saturate(160%);-webkit-backdrop-filter:blur(12px) saturate(160%);border:1px solid rgba(226,232,240,.9);border-radius:12px;padding:3px;box-shadow:var(--shadow-md)}
.seg button{border:0;background:none;font-family:inherit;font-size:11px;font-weight:700;color:var(--muted);padding:6px 11px;border-radius:9px;cursor:pointer;transition:.15s}
.seg button:hover{color:var(--ink)}
.seg button.on{background:var(--ink);color:#fff}

.legend{position:absolute;z-index:450;left:16px;bottom:34px;background:rgba(255,255,255,.94);backdrop-filter:blur(12px) saturate(160%);-webkit-backdrop-filter:blur(12px) saturate(160%);border:1px solid rgba(226,232,240,.9);border-radius:12px;padding:11px 13px 12px;box-shadow:var(--shadow-md);font-size:10.5px;color:#475569;display:grid;gap:8px;width:212px}
.legend .lt{font-size:9px;font-weight:800;letter-spacing:.11em;text-transform:uppercase;color:var(--faint)}
.lg{display:flex;align-items:center;gap:8px;font-weight:600}
.dot{width:10px;height:10px;border-radius:50%;background:var(--brand);border:2px solid #fff;box-shadow:0 1px 3px rgba(11,18,32,.3);flex:none}
.ring{width:10px;height:10px;border-radius:50%;background:#fff;border:2px solid #0F172A;flex:none}
.grad{height:7px;border-radius:99px;background:linear-gradient(90deg,rgba(0,155,78,.06),rgba(0,155,78,.46));border:1px solid #E1E7EF;width:100%}
.grad-row{display:grid;gap:4px;font-size:9.5px;color:var(--faint);font-weight:600}
.grad-row .lbl{display:flex;justify-content:space-between}

.empty{position:absolute;inset:0;z-index:440;display:none;place-items:center;pointer-events:none}
.empty.show{display:grid}
.empty .box{background:rgba(255,255,255,.97);border:1px solid var(--line);border-radius:14px;padding:16px 22px;box-shadow:var(--shadow-md);text-align:center;font-size:12.5px;color:var(--muted);font-weight:600;pointer-events:auto}
.empty .box b{display:block;color:var(--ink);font-family:Manrope;font-size:13.5px;margin-bottom:4px}

.loading{position:absolute;inset:0;z-index:600;display:grid;place-items:center;background:rgba(246,248,250,.86);backdrop-filter:blur(4px);transition:opacity .4s ease,visibility .4s}
.loading.hidden{opacity:0;visibility:hidden}
.loading .in{text-align:center}
.spinner{width:32px;height:32px;margin:0 auto 12px;border-radius:50%;border:3px solid #DCE5EE;border-top-color:var(--brand);animation:spin .85s linear infinite}
@keyframes spin{to{transform:rotate(360deg)}}
.loading .tx{font-size:11.5px;font-weight:700;color:var(--muted)}
.leaflet-container{font-family:Inter,sans-serif;background:#EDF1F5}
.leaflet-control-zoom{border:1px solid rgba(226,232,240,.9)!important;border-radius:12px!important;overflow:hidden;box-shadow:var(--shadow-md)!important;margin-bottom:12px!important}
.leaflet-control-zoom a{width:34px!important;height:34px!important;line-height:32px!important;font-size:17px!important;font-weight:500!important;color:var(--ink-2)!important;background:#fff!important;transition:background .15s}
.leaflet-control-zoom a:hover{background:#F1F5F9!important}
.leaflet-control-zoom a:first-child{border-bottom:1px solid var(--line)!important}
.leaflet-control-scale-line{background:rgba(255,255,255,.88)!important;border:1px solid #CBD5E1!important;border-top:none!important;border-radius:0 0 6px 6px!important;font-size:9.5px!important;font-weight:700;color:var(--muted)!important;padding:1px 6px!important;box-shadow:none!important}
.leaflet-control-attribution{background:rgba(255,255,255,.82)!important;border-radius:8px 8px 0 0!important;padding:1px 7px!important;font-size:9.5px!important;color:#94A3B8!important;border:1px solid rgba(226,232,240,.8);border-bottom:0}
.leaflet-control-attribution a{color:#64748B!important;text-decoration:none}

.pt-wrap{background:none!important;border:0!important;display:flex;align-items:center;justify-content:center}
.pt{width:12px;height:12px;border-radius:50%;background:#079455;border:1.5px solid #fff;box-shadow:0 0 0 1px rgba(0,90,50,.22);transition:transform .15s ease,box-shadow .15s ease;cursor:pointer}
.pt:hover{transform:scale(1.55);box-shadow:0 0 0 4px rgba(0,148,85,.18)}


.metro-icon{background:none!important;border:0!important}
.metro-marker{width:19px;height:19px;border-radius:50%;display:flex;align-items:center;justify-content:center;background:#fff;border:2px solid #e53935;color:#e53935;font-family:Arial,sans-serif;font-size:11px;font-weight:800;line-height:1;box-shadow:0 1px 4px rgba(0,0,0,.25)}

.cluster-icon{background:none!important;border:0!important}
.cl{width:100%;height:100%;border-radius:50%;display:grid;place-items:center;background:#087f50;color:#fff;font-family:Manrope;font-weight:700;border:2px solid #fff;box-shadow:0 1px 5px rgba(0,0,0,.22);transition:transform .15s ease}
.cluster-icon:hover .cl{transform:scale(1.08)}

.leaflet-popup-content-wrapper{border-radius:14px!important;padding:0!important;overflow:hidden;box-shadow:var(--shadow-lg)!important;border:1px solid rgba(226,232,240,.9)}
.leaflet-popup-content{margin:0!important;width:auto!important;font-family:Inter,sans-serif;font-size:12px;line-height:1.5;color:var(--ink-2)}
.leaflet-popup-tip{box-shadow:none!important;border:1px solid rgba(226,232,240,.9)}
.leaflet-container a.leaflet-popup-close-button{top:7px!important;right:7px!important;width:24px!important;height:24px!important;border-radius:8px;color:#94A3B8!important;font-size:16px!important;line-height:22px!important;transition:.15s}
.leaflet-container a.leaflet-popup-close-button:hover{background:#F1F5F9!important;color:var(--ink)!important}

.pop-head{padding:12px 36px 11px 15px;background:linear-gradient(135deg,#F1FAF5,#F8FAFC 70%);border-bottom:1px solid var(--line)}
.pop-title{font-family:Manrope;font-weight:800;font-size:13.5px;line-height:1.25;letter-spacing:-.01em;color:var(--ink)}
.pop-sub{font-size:11px;color:var(--muted);margin-top:3px;font-weight:500}
.pop-body{padding:11px 15px 12px;display:grid;gap:6px}
.row{display:grid;grid-template-columns:76px 1fr;gap:9px;align-items:start}
.row span{color:var(--faint);font-size:9.5px;font-weight:800;letter-spacing:.06em;text-transform:uppercase;padding-top:2px}
.row b{font-weight:600;color:var(--ink-2);font-size:12px;word-break:break-word}
.pop-foot{display:flex;align-items:center;justify-content:space-between;gap:8px;padding:8px 15px;border-top:1px solid var(--line);background:#FBFCFD}
.coords{font-family:ui-monospace,SFMono-Regular,Menlo,monospace;font-size:10px;color:var(--muted);letter-spacing:-.02em}
.pop-btn{border:1px solid #E1E7EF;background:#fff;border-radius:8px;padding:5px 10px;font-family:inherit;font-size:10.5px;font-weight:700;color:var(--ink-2);cursor:pointer;transition:.15s;white-space:nowrap}
.pop-btn:hover{background:var(--ink);color:#fff;border-color:var(--ink)}

.leaflet-tooltip.tt{background:rgba(11,18,32,.93);color:#fff;border:0!important;border-radius:8px;padding:5px 9px;font-size:11px;font-weight:600;box-shadow:0 8px 20px -8px rgba(11,18,32,.7);font-family:Inter,sans-serif}
.leaflet-tooltip.tt::before{display:none!important}

.toast{position:fixed;left:50%;bottom:26px;transform:translate(-50%,14px);background:var(--ink);color:#fff;font-size:11.5px;font-weight:700;padding:10px 16px;border-radius:11px;box-shadow:var(--shadow-lg);opacity:0;pointer-events:none;transition:.25s ease;z-index:2000}
.toast.show{opacity:1;transform:translate(-50%,0)}

@media (max-width:880px){
  .app{grid-template-columns:1fr;grid-template-rows:50% 50%}
  .mapwrap{grid-row:1}
  .sidebar{grid-row:2;border-right:0;border-top:1px solid var(--line)}
  .brand{padding:12px 15px 8px}
  .logo{width:34px;height:34px;border-radius:10px;font-size:17px}
  h1{font-size:14px}
  .stats{padding:0 15px 10px}
  .filters{padding:0 15px 12px}
  .legend{display:none}
  .topbar{top:12px;left:12px;right:12px}
  .seg button{padding:6px 9px;font-size:10.5px}
}
@media (prefers-reduced-motion:reduce){*{animation-duration:.001ms!important;transition-duration:.001ms!important}}
</style>
</head>
<body>
<div class="app">
<aside class="sidebar">
  <div class="brand">
    <div class="logo">П</div>
    <div><div class="eyebrow">Retail Intelligence</div><h1>Перекрёсток — торговые точки</h1></div>
  </div>

  <div class="stats">
    <div class="stat"><b id="shown">—</b><span>На карте</span></div>
    <div class="stat"><b id="total">—</b><span>Всего</span></div>
    <div class="stat"><b id="cities">—</b><span>Городов</span></div>
  </div>

  <div class="filters">
    <div class="section">
      <div class="sec-title">Поиск</div>
      <div class="search">
        <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.4" stroke-linecap="round"><circle cx="11" cy="11" r="7"></circle><path d="M20 20l-3.5-3.5"></path></svg>
        <input type="text" id="search" placeholder="Адрес, город, GLN, филиал…" autocomplete="off">
        <button class="clr" id="clearSearch" type="button" aria-label="Очистить">×</button>
      </div>
    </div>

    <div class="section">
      <div class="sec-title">География</div>
      <label class="fld">Регион</label><div id="region" class="multi-select"></div>
      <label class="fld">Город</label><div id="city" class="multi-select"></div>
      <label class="fld">Район Москвы</label><div id="district" class="multi-select"></div>
    </div>

    <div class="section">
      <div class="sec-title">Параметры точки</div>
      <div class="grid2">
        <div><label class="fld">Формат</label><div id="format" class="multi-select"></div></div>
        <div><label class="fld">Статус</label><div id="status" class="multi-select"></div></div>
      </div>
      <label class="fld">Дивизион</label><div id="division" class="multi-select"></div>
      <label class="fld">Филиал</label><div id="branch" class="multi-select"></div>
    </div>

    <div class="section">
      <div class="sec-title">Слои карты</div>
      <div class="switches">
        <label class="switch"><span>Плотность по районам</span><input type="checkbox" id="showDistricts" checked></label>
        <label class="switch"><span>Станции метро</span><input type="checkbox" id="showMetro" checked></label>
        <label class="switch"><span>Только Москва и МО</span><input type="checkbox" id="onlyMoscow"></label>
      </div>
      <div class="btnrow">
        <button class="btn primary" id="reset" type="button">Сбросить</button>
        <button class="btn" id="fit" type="button">Показать все</button>
      </div>
    </div>

    <div class="section">
      <div class="sec-title">Данные</div>
      <button class="btn full" id="export" type="button">Скачать выборку (CSV)</button>
    </div>
  </div>

  <div class="sidefoot" id="dataStatus">Загрузка справочников районов и метро…</div>
</aside>

<main class="mapwrap">
  <div id="map"></div>
  <div class="topbar">
    <div class="chip"><span class="pin"></span><span id="mapCount">Загрузка…</span></div>
    <div class="seg" id="seg">
      <button type="button" data-base="light" class="on">Светлая</button>
      <button type="button" data-base="dark">Тёмная</button>
      <button type="button" data-base="sat">Спутник</button>
    </div>
  </div>
  <div class="legend">
    <div class="lt">Легенда</div>
    <div class="lg"><span class="dot"></span>Торговая точка</div>
    <div class="lg"><span class="ring"></span>Станция метро</div>
    <div class="grad-row"><span class="lbl"><span>Мало точек</span><span>Много</span></span><span class="grad"></span></div>
  </div>
  <div class="empty" id="empty"><div class="box"><b>Ничего не найдено</b>Попробуйте изменить фильтры</div></div>
  <div class="loading" id="loading"><div class="in"><div class="spinner"></div><div class="tx">Собираем карту…</div></div></div>
</main>
</div>
<div class="toast" id="toast">Скопировано</div>

<script src="https://unpkg.com/leaflet@1.9.4/dist/leaflet.js"></script>
<script src="https://unpkg.com/leaflet.markercluster@1.5.3/dist/leaflet.markercluster.js"></script>
<script>
const POINTS = __POINTS__;
const $ = id => document.getElementById(id);
const fmt = n => Number(n).toLocaleString('ru-RU');
const DISTRICTS_URL = 'https://raw.githubusercontent.com/karen07/moscow-geo/main/geojson/moscow-districts.geojson';
const METRO_URL = 'https://mangtronix.github.io/moscow_metro_p5/moscow_metro_stations.json';
const MKAD_URL = 'https://raw.githubusercontent.com/karen07/moscow-geo/main/geojson/low-resolution-mkad.geojson';

function esc(s){ return String(s ?? '').replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c])); }

/* ---------- карта ---------- */
const map = L.map('map', { zoomControl:false, attributionControl:false, worldCopyJump:false }).setView([55.75,37.62],10);
L.control.zoom({ position:'bottomright' }).addTo(map);
L.control.scale({ imperial:false, position:'bottomright', maxWidth:110 }).addTo(map);
L.control.attribution({ position:'bottomleft', prefix:false }).addTo(map);

const BASEMAPS = {
  light:{ url:'https://server.arcgisonline.com/ArcGIS/rest/services/World_Street_Map/MapServer/tile/{z}/{y}/{x}', attr:'Tiles © Esri and its data providers', max:19 },
  dark: { url:'https://server.arcgisonline.com/ArcGIS/rest/services/Canvas/World_Dark_Gray_Base/MapServer/tile/{z}/{y}/{x}', attr:'© Esri', max:16 },
  sat:  { url:'https://server.arcgisonline.com/ArcGIS/rest/services/World_Imagery/MapServer/tile/{z}/{y}/{x}', attr:'© Esri · Maxar · Earthstar Geographics', max:19 }
};
let baseLayer = null;
function setBase(key){
  if (baseLayer) map.removeLayer(baseLayer);
  const b = BASEMAPS[key] || BASEMAPS.light;
  baseLayer = L.tileLayer(b.url, { maxZoom:b.max, attribution:b.attr }).addTo(map);
  document.querySelectorAll('#seg button').forEach(x => x.classList.toggle('on', x.dataset.base === key));
}
setBase('light');

/* ---------- слои ---------- */
const districtLayer = L.geoJSON(null, {
  style: f => districtStyle(f),
  onEachFeature: (f, l) => {
    const nm = districtName(f);

    if (nm) {
      l.bindTooltip('', {
        sticky: true,
        direction: 'top',
        className: 'tt',
        offset: [0, -2]
      });
      l.on('mouseover', () => {
        l.setTooltipContent(
          esc(nm) + ' · ' + (counts.get(nm) || 0) + ' точек'
        );
        const selected = getMultiValues('district');
        if (!selected.length || selected.includes(nm)){
          l.setStyle({
            weight: 1.7,
            color: '#0B1220',
            opacity: 0.9,
            fillOpacity: selected.length ? 0.58 : Math.min(0.58, density(nm) + 0.16)
          });
        }
      });
    }
    l.on('mouseout', () => districtLayer.resetStyle(l));
  }
});
districtLayer.addTo(map);

// МКАД — отдельный линейный слой поверх районов
const mkadLayer = L.geoJSON(null, {
  filter: f => f.geometry &&
    ['LineString', 'MultiLineString', 'Polygon', 'MultiPolygon'].includes(f.geometry.type),
  style: {
    color: '#2563EB',
    weight: 3,
    opacity: 1,
    fill: false,
    dashArray: '8 6',
    lineCap: 'round'
  },
  interactive: false
}).addTo(map);

const metroLayer = L.layerGroup().addTo(map);

const cluster = L.markerClusterGroup({
  showCoverageOnHover:false,
  chunkedLoading:true,
  maxClusterRadius: z => z >= 14 ? 44 : 58,
  spiderfyOnMaxZoom:true,
  spiderLegPolylineOptions:{ weight:1.5, color:'#0B1220', opacity:.22 },
  iconCreateFunction: clusterIcon
});
map.addLayer(cluster);

/* ---------- состояние ---------- */
let districtFeatures = [];
let metroStations = [];
let metroMarkers = [];
const pointDistrict = new Map();
const counts = new Map();
let maxCount = 1;
let markers = [];
let current = [];

function districtName(f){
  const p = f.properties || {};
  for (const k of ['name:ru','name','NAME','Name','district','DISTRICT','adm_name']) if (p[k]) return String(p[k]);
  for (const v of Object.values(p)) if (typeof v === 'string' && /[А-Яа-яЁё]/.test(v) && v.length < 80) return v;
  return '';
}
function isMoscow(p){ return /москв/i.test((p['Регион'] || '') + ' ' + (p['Город'] || '')); }
function pointInRing(pt, ring){
  const x = pt[1], y = pt[0];
  let inside = false;
  for (let i = 0, j = ring.length - 1; i < ring.length; j = i++){
    const xi = ring[i][0], yi = ring[i][1], xj = ring[j][0], yj = ring[j][1];
    if (((yi > y) !== (yj > y)) && (x < (xj - xi) * (y - yi) / (yj - yi + 1e-15) + xi)) inside = !inside;
  }
  return inside;
}
function insidePoly(pt, coords, type){
  if (type === 'Polygon') return pointInRing(pt, coords[0]) && !coords.slice(1).some(r => pointInRing(pt, r));
  if (type === 'MultiPolygon') return coords.some(poly => pointInRing(pt, poly[0]) && !poly.slice(1).some(r => pointInRing(pt, r)));
  return false;
}
function bboxOf(g){
  let x0 = 1e9, y0 = 1e9, x1 = -1e9, y1 = -1e9;
  const walk = a => {
    if (typeof a[0] === 'number'){ const x = a[0], y = a[1]; if (x < x0) x0 = x; if (x > x1) x1 = x; if (y < y0) y0 = y; if (y > y1) y1 = y; }
    else a.forEach(walk);
  };
  walk(g.coordinates);
  return [x0, y0, x1, y1];
}
/* ---------- районы ---------- */
function density(name){
  const n = counts.get(name) || 0;
  if (!n) return 0.05;
  return 0.06 + 0.40 * Math.min(1, Math.log1p(n) / Math.log1p(maxCount));
}
function districtStyle(f){
  const nm = districtName(f);
  const selected = getMultiValues('district');

  if (selected.length){
    const active = selected.includes(nm);
    return {
      color: active ? '#087A43' : '#AAB4C2',
      weight: active ? 2 : .7,
      opacity: active ? 1 : .35,
      fillColor: active ? '#009B4E' : '#94A3B8',
      fillOpacity: active ? .48 : .015
    };
  }

  return {
    color:'#8FA3BC',
    weight:.9,
    opacity:.5,
    fillColor:'#009B4E',
    fillOpacity:density(nm)
  };
}
function assignDistricts(){
  pointDistrict.clear(); counts.clear();
  for (const p of POINTS){
    if (!isMoscow(p)) continue;
    for (const f of districtFeatures){
      const bb = f._bb;
      if (p.lon < bb[0] || p.lon > bb[2] || p.lat < bb[1] || p.lat > bb[3]) continue;
      const g = f.geometry;
      if (g && insidePoly([p.lat, p.lon], g.coordinates, g.type)){
        const nm = districtName(f);
        pointDistrict.set(p.id, nm);
        counts.set(nm, (counts.get(nm) || 0) + 1);
        break;
      }
    }
  }
  maxCount = 1;
  counts.forEach(v => { if (v > maxCount) maxCount = v; });
}

function districtAt(lat, lon){
  for (const f of districtFeatures){
    const bb = f._bb;
    if (lon < bb[0] || lon > bb[2] || lat < bb[1] || lat > bb[3]) continue;

    const g = f.geometry;
    if (g && insidePoly([lat, lon], g.coordinates, g.type)){
      return districtName(f);
    }
  }
  return '';
}

/* ---------- попапы и маркеры ---------- */
function popup(p){
  const rows = [
    ['Адрес', p['Адрес']],
    ['Город', p['Город']],
    ['Регион', p['Регион']],
    ['Формат', p['Формат']],
    ['Дивизион', p['Дивизион']],
    ['Филиал', p['Наименование филиала']],
    ['Статус', p['Статус завода']],
    ['GLN', p['GLN']]
  ].filter(r => r[1] && String(r[1]).trim());
  const title = (p['Наименование'] || '').trim() || (p['Адрес'] || '').trim() || 'Торговая точка';
  const sub = [p['Формат'], p['Город']].filter(Boolean).join(' · ') || 'Торговая точка';
  const coord = p.lat.toFixed(5) + ', ' + p.lon.toFixed(5);
  return '<div class="pop">'
    + '<div class="pop-head"><div class="pop-title">' + esc(title) + '</div><div class="pop-sub">' + esc(sub) + '</div></div>'
    + '<div class="pop-body">' + rows.map(r => '<div class="row"><span>' + esc(r[0]) + '</span><b>' + esc(r[1]) + '</b></div>').join('') + '</div>'
    + '<div class="pop-foot"><span class="coords">' + coord + '</span><button class="pop-btn" type="button" data-copy="' + encodeURIComponent(coord) + '">Копировать</button></div>'
    + '</div>';
}
function districtPopup(nm){
  const n = counts.get(nm) || 0;
  return '<div class="pop">'
    + '<div class="pop-head"><div class="pop-title">' + esc(nm) + '</div><div class="pop-sub">Район Москвы</div></div>'
    + '<div class="pop-body"><div class="row"><span>Точек</span><b>' + fmt(n) + '</b></div></div>'
    + '<div class="pop-foot"><span class="coords">' + fmt(n) + ' из ' + fmt(POINTS.length) + '</span><button class="pop-btn" type="button" data-dist="' + encodeURIComponent(nm) + '">Только этот район</button></div>'
    + '</div>';
}
function clusterIcon(c){
  const n = c.getChildCount();
  const size = n < 10 ? 36 : n < 100 ? 42 : n < 1000 ? 48 : 54;
  const fs = n < 10 ? 13 : n < 100 ? 13 : n < 1000 ? 12.5 : 12;
  const label = n >= 1000 ? (n / 1000).toFixed(1).replace('.', ',') + 'k' : String(n);
  return L.divIcon({ html:'<div class="cl" style="font-size:' + fs + 'px">' + label + '</div>', className:'cluster-icon', iconSize:[size, size] });
}
function makeMarkers(){
  markers = POINTS.map(p => {
    const m = L.marker([p.lat, p.lon], {
      icon: L.divIcon({ className:'pt-wrap', html:'<div class="pt"></div>', iconSize:[16,16], iconAnchor:[8,8], popupAnchor:[0,-9] }),
      keyboard:false,
      riseOnHover:true
    });
    m.bindPopup(() => popup(p), { maxWidth:330, minWidth:268, autoPanPadding:[44,44] });
    m._p = p;
    return m;
  });
  POINTS.forEach(p => { p._h = Object.values(p).join(' ').toLocaleLowerCase('ru'); });
}
/* ---------- фильтры ---------- */
function options(id, values, first){
  const el = $(id);
  const unique = [...new Set(values.filter(Boolean))]
    .sort((a, b) => a.localeCompare(b, 'ru'));

  el.dataset.placeholder = first;
  el.innerHTML = `
    <button type="button" class="multi-trigger">
      <span class="multi-caption">${esc(first)}</span>
      <span class="multi-arrow">▾</span>
    </button>
    <div class="multi-panel">
      <input type="text" class="multi-search" placeholder="Поиск..." autocomplete="off">
      <div class="multi-options">
        ${unique.map(v => `
          <label class="multi-option">
            <input class="multi-option-check" type="checkbox" value="${esc(v)}">
            <span>${esc(v)}</span>
          </label>
        `).join('')}
      </div>
    </div>
  `;
  updateMultiLabel(id);
}

function getMultiValues(id){
  const el = $(id);
  return [...el.querySelectorAll('.multi-option-check:checked')].map(x => x.value);
}

function setMultiValues(id, values){
  const el = $(id);
  const selected = new Set(values);
  el.querySelectorAll('.multi-option-check').forEach(x => {
    x.checked = selected.has(x.value);
  });
  updateMultiLabel(id);
}

function updateMultiLabel(id){
  const el = $(id);
  if (!el) return;
  const values = getMultiValues(id);
  const caption = el.querySelector('.multi-caption');
  if (!caption) return;

  if (!values.length) caption.textContent = el.dataset.placeholder || 'Все';
  else if (values.length === 1) caption.textContent = values[0];
  else caption.textContent = 'Выбрано: ' + values.length;
}

function filtered(){
  const q = $('search').value.trim().toLocaleLowerCase('ru');
  const r = getMultiValues('region');
  const c = getMultiValues('city');
  const f = getMultiValues('format');
  const s = getMultiValues('status');
  const d = getMultiValues('division');
  const b = getMultiValues('branch');
  const dist = getMultiValues('district');
  const only = $('onlyMoscow').checked;

  return POINTS.filter(p => {
    if (q && !(p._h || '').includes(q)) return false;
    if (r.length && !r.includes(p['Регион'])) return false;
    if (c.length && !c.includes(p['Город'])) return false;
    if (f.length && !f.includes(p['Формат'])) return false;
    if (s.length && !s.includes(p['Статус завода'])) return false;
    if (d.length && !d.includes(p['Дивизион'])) return false;
    if (b.length && !b.includes(p['Наименование филиала'])) return false;
    if (only && !isMoscow(p)) return false;
    if (dist.length && !dist.includes(pointDistrict.get(p.id) || '')) return false;
    return true;
  });
}
function refresh(){
  current = filtered();

  cluster.clearLayers();
  const set = new Set(current.map(p => p.id));
  cluster.addLayers(markers.filter(m => set.has(m._p.id)));

  // Перекрашиваем районы с учётом текущего выбора
  districtLayer.setStyle(f => districtStyle(f));

  // Показываем метро только в выбранных районах
  const selectedDistricts = getMultiValues('district');
  metroLayer.clearLayers();

  metroMarkers.forEach(m => {
    if (!selectedDistricts.length || selectedDistricts.includes(m._district)){
      metroLayer.addLayer(m);
    }
  });

  $('shown').textContent = fmt(current.length);
  $('total').textContent = fmt(POINTS.length);
  $('mapCount').textContent = fmt(current.length) + ' из ' + fmt(POINTS.length) + ' точек';
  $('empty').classList.toggle('show', current.length === 0);
  $('clearSearch').classList.toggle('show', $('search').value.length > 0);
}

/* ---------- экспорт ---------- */
function exportCsv(){
  const cols = ['Наименование','Адрес','Город','Регион','Формат','Статус завода','Дивизион','Наименование филиала','GLN','lat','lon'];
  const body = current.map(p => cols.map(c => {
    let v = p[c] ?? '';
    if (c === 'lat' || c === 'lon') v = String(v).replace('.', ',');
    return '"' + String(v).replace(/"/g, '""') + '"';
  }).join(';')).join('\r\n');
  const blob = new Blob(['\ufeff' + cols.join(';') + '\r\n' + body], { type:'text/csv;charset=utf-8;' });
  const a = document.createElement('a');
  a.href = URL.createObjectURL(blob);
  a.download = 'perekrestok_points.csv';
  a.click();
  setTimeout(() => URL.revokeObjectURL(a.href), 1500);
}

/* ---------- взаимодействия ---------- */
function toast(msg){
  const t = $('toast');
  t.textContent = msg;
  t.classList.add('show');
  clearTimeout(toast._t);
  toast._t = setTimeout(() => t.classList.remove('show'), 1600);
}
function copyText(s){
  if (navigator.clipboard && window.isSecureContext){
    navigator.clipboard.writeText(s).then(() => toast('Координаты скопированы')).catch(() => toast(s));
  } else {
    toast(s);
  }
}
document.addEventListener('click', e => {
  const c = e.target.closest('[data-copy]');
  if (c){ copyText(decodeURIComponent(c.dataset.copy)); return; }
  const d = e.target.closest('[data-dist]');
  if (d){
    setMultiValues('district', [decodeURIComponent(d.dataset.dist)]);
    refresh();
    map.closePopup();
  }
});

document.querySelectorAll('#seg button[data-base]').forEach(button => {
  button.addEventListener('click', () => setBase(button.dataset.base));
});

let debounce;
$('search').addEventListener('input', () => { clearTimeout(debounce); debounce = setTimeout(refresh, 110); });

document.addEventListener('click', e => {
  const trigger = e.target.closest('.multi-trigger');
  if (trigger){
    const parent = trigger.closest('.multi-select');
    document.querySelectorAll('.multi-select.open').forEach(el => {
      if (el !== parent) el.classList.remove('open');
    });
    parent.classList.toggle('open');
    if (parent.classList.contains('open')){
      const search = parent.querySelector('.multi-search');
      if (search) search.focus();
    }
    return;
  }
  if (!e.target.closest('.multi-select')){
    document.querySelectorAll('.multi-select.open').forEach(el => el.classList.remove('open'));
  }
});

document.addEventListener('input', e => {
  if (!e.target.matches('.multi-search')) return;
  const query = e.target.value.trim().toLocaleLowerCase('ru');
  const options = e.target.closest('.multi-panel').querySelectorAll('.multi-option');
  options.forEach(option => {
    option.style.display = option.textContent.toLocaleLowerCase('ru').includes(query) ? '' : 'none';
  });
});

document.addEventListener('change', e => {
  if (!e.target.matches('.multi-option-check')) return;
  const parent = e.target.closest('.multi-select');
  updateMultiLabel(parent.id);
  refresh();
});

$('clearSearch').addEventListener('click', () => { $('search').value = ''; refresh(); $('search').focus(); });
$('reset').addEventListener('click', () => {
  $('search').value = '';
  ['region','city','district','format','status','division','branch'].forEach(id => {
    setMultiValues(id, []);
    const search = $(id).querySelector('.multi-search');
    if (search) search.value = '';
    $(id).querySelectorAll('.multi-option').forEach(option => option.style.display = '');
    $(id).classList.remove('open');
  });
  $('onlyMoscow').checked = false;
  refresh();
});
$('fit').addEventListener('click', () => {
  if (!current.length) return;
  map.fitBounds(L.latLngBounds(current.map(p => [p.lat, p.lon])), { padding:[56,56], maxZoom:14 });
});
$('export').addEventListener('click', exportCsv);
$('showDistricts').addEventListener('change', e => { e.target.checked ? map.addLayer(districtLayer) : map.removeLayer(districtLayer); });
$('showMetro').addEventListener('change', e => { e.target.checked ? map.addLayer(metroLayer) : map.removeLayer(metroLayer); });
document.addEventListener('keydown', e => {
  if (e.key === '/' && document.activeElement !== $('search')){ e.preventDefault(); $('search').focus(); }
  if (e.key === 'Escape' && document.activeElement === $('search')){ $('search').value = ''; refresh(); $('search').blur(); }
});
/* ---------- запуск карты ---------- */
(async function initMap(){
  try {
    // Маркеры и основные фильтры
    makeMarkers();

    options('region', POINTS.map(p => p['Регион']), 'Все регионы');
    options('city', POINTS.map(p => p['Город']), 'Все города');
    options('format', POINTS.map(p => p['Формат']), 'Все форматы');
    options('status', POINTS.map(p => p['Статус завода']), 'Все статусы');
    options('division', POINTS.map(p => p['Дивизион']), 'Все дивизионы');
    options('branch', POINTS.map(p => p['Наименование филиала']), 'Все филиалы');

    refresh();

    // Районы Москвы
    try {
      const response = await fetch(DISTRICTS_URL);
      if (!response.ok) throw new Error('HTTP ' + response.status);

      const geo = await response.json();
      districtFeatures = (geo.features || []).filter(f =>
        f.geometry && ['Polygon', 'MultiPolygon'].includes(f.geometry.type)
      );

      districtFeatures.forEach(f => {
        f._bb = bboxOf(f.geometry);
      });

      assignDistricts();
      districtLayer.addData({
        type: 'FeatureCollection',
        features: districtFeatures
      });

      options(
        'district',
        districtFeatures.map(f => districtName(f)),
        'Все районы'
      );

      districtLayer.setStyle(f => districtStyle(f));
      console.info('Районы загружены:', districtFeatures.length);
    } catch (err) {
      console.warn('Не удалось загрузить районы:', err);
    }

    // Линия МКАД
    try {
      const response = await fetch(MKAD_URL);
      if (!response.ok) throw new Error('HTTP ' + response.status);

      const geo = await response.json();
      mkadLayer.addData(geo);

      console.info('Линия МКАД загружена');
    } catch (err) {
      console.warn('Не удалось загрузить МКАД:', err);
    }

    // Станции метро
    try {
      const response = await fetch(METRO_URL);
      if (!response.ok) throw new Error('HTTP ' + response.status);

      const data = await response.json();
      metroStations = Array.isArray(data) ? data : (data.stations || []);

      metroStations.forEach(s => {
        const lat = Number(s.lat);
        const lon = Number(s.lon);

        if (!Number.isFinite(lat) || !Number.isFinite(lon)) return;

        const marker = L.marker([lat, lon], {
          icon: L.divIcon({
            className: 'metro-icon',
            html: '<div class="metro-marker">М</div>',
            iconSize: [19, 19],
            iconAnchor: [9.5, 9.5]
          }),
          keyboard: false,
          zIndexOffset: 500
        })
        .bindTooltip(
          esc(s.name || 'Станция метро') +
          (s.line ? ' · линия ' + esc(s.line) : ''),
          { direction: 'top' }
        );

        marker._district = districtAt(lat, lon);
        metroMarkers.push(marker);
      });

      console.info('Станции метро загружены:', metroStations.length);
    } catch (err) {
      console.warn('Не удалось загрузить метро:', err);
    }

    refresh();
    $('loading').classList.add('hidden');

    setTimeout(() => map.invalidateSize(), 150);

    console.info('Карта готова. Точек:', POINTS.length);

  } catch (err) {
    console.error('Ошибка инициализации карты:', err);
    $('loading').classList.add('hidden');
    toast('Ошибка загрузки карты. Подробности в консоли.');
  }
})();

</script>
</body>
</html>
'''

html_doc = html_doc.replace('__POINTS__', payload)

out = Path(__file__).resolve().parent / "data" / "perekrestok_interactive_map.html"
out.write_text(html_doc, encoding='utf-8')

print(f"Карта создана: {out}")
print(f"Точек: {len(points)}")
print(f"Некорректных координат: {len(bad)}")
print(f"Размер HTML: {out.stat().st_size / 1024:.1f} КБ")
