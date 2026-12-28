mod ui

// Conduit Phase 4: Zero-Dependency Built-In Live Web Console (`GET /` & `GET /ui`).
//
// Pure static HTML/CSS/JS shell (`uses []`). All live broker data is fetched
// client-side from `/stats`, `/cluster/status`, `/metrics`, and `/cmd` with
// optional Bearer token authentication.

pub fn conduit_console_html() -> str {
    let mut h: str = "<!DOCTYPE html><html lang=\"en\"><head><meta charset=\"utf-8\">"
    h = str_concat(h, "<meta name=\"viewport\" content=\"width=device-width,initial-scale=1\">")
    h = str_concat(h, "<title>Conduit v0.8.0 — Live Broker Console</title><style>")
    h = str_concat(h, ":root{--bg:#0b1020;--card:#131b31;--bd:#24304d;--tx:#e6edf7;--mut:#8fa3c4;--acc:#38bdf8;--ok:#34d399;--warn:#fbbf24;--err:#f87171}")
    h = str_concat(h, "*{box-sizing:border-box}body{margin:0;background:var(--bg);color:var(--tx);font:14px/1.5 ui-sans-serif,system-ui,-apple-system,sans-serif;padding:24px}")
    h = str_concat(h, ".wrap{max-width:1120px;margin:0 auto}.top{display:flex;flex-wrap:wrap;gap:12px;align-items:center;justify-content:space-between;margin-bottom:20px}")
    h = str_concat(h, "h1{margin:0;font-size:22px;letter-spacing:-.02em}.badge{background:#1d2a49;color:var(--acc);border:1px solid var(--bd);padding:3px 10px;border-radius:999px;font-size:12px;font-weight:600}")
    h = str_concat(h, ".grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(170px,1fr));gap:12px;margin-bottom:20px}")
    h = str_concat(h, ".card{background:var(--card);border:1px solid var(--bd);border-radius:12px;padding:16px}")
    h = str_concat(h, ".k{font-size:12px;color:var(--mut);text-transform:uppercase;letter-spacing:.05em}.v{font-size:26px;font-weight:700;margin-top:4px;font-variant-numeric:tabular-nums}")
    h = str_concat(h, ".row{display:grid;grid-template-columns:1.2fr 1fr;gap:16px}@media(max-width:860px){.row{grid-template-columns:1fr}}")
    h = str_concat(h, "input,textarea{width:100%;background:#0a0f1d;color:var(--tx);border:1px solid var(--bd);border-radius:8px;padding:9px 11px;font:13px ui-monospace,SFMono-Regular,monospace}")
    h = str_concat(h, "button{background:var(--acc);color:#061221;border:0;border-radius:8px;padding:8px 14px;font-weight:700;cursor:pointer}button.sec{background:#1d2a49;color:var(--tx);border:1px solid var(--bd)}")
    h = str_concat(h, ".bar{display:flex;gap:8px;flex-wrap:wrap;align-items:center}pre{margin:10px 0 0;background:#0a0f1d;border:1px solid var(--bd);border-radius:8px;padding:12px;overflow:auto;max-height:280px;font:12px/1.45 ui-monospace,SFMono-Regular,monospace;color:#c7d7f4}")
    h = str_concat(h, "</style></head><body><div class=\"wrap\">")
    h = str_concat(h, "<div class=\"top\"><div class=\"bar\"><h1>Conduit Broker Console</h1><span class=\"badge\">v0.8.0 · Pure NC</span></div>")
    h = str_concat(h, "<div class=\"bar\"><input id=\"tok\" type=\"password\" placeholder=\"Bearer token (optional)\" style=\"width:210px\"><button onclick=\"refreshAll()\">Refresh</button><button class=\"sec\" onclick=\"runAction('/verify','GET')\">Verify WAL</button><button class=\"sec\" onclick=\"runAction('/compact','POST')\">Compact</button><button class=\"sec\" onclick=\"runAction('/cron/tick','POST')\">Cron Tick</button><button class=\"sec\" onclick=\"runAction('/sweep','POST')\">Sweep TTL</button></div></div>")
    h = str_concat(h, "<div class=\"grid\">")
    h = str_concat(h, "<div class=\"card\"><div class=\"k\">WAL Sequence</div><div class=\"v\" id=\"s_seq\">-</div></div>")
    h = str_concat(h, "<div class=\"card\"><div class=\"k\">Ready Jobs</div><div class=\"v\" id=\"s_ready\">-</div></div>")
    h = str_concat(h, "<div class=\"card\"><div class=\"k\">Leased</div><div class=\"v\" id=\"s_leased\">-</div></div>")
    h = str_concat(h, "<div class=\"card\"><div class=\"k\">Done</div><div class=\"v\" id=\"s_done\" style=\"color:var(--ok)\">-</div></div>")
    h = str_concat(h, "<div class=\"card\"><div class=\"k\">DLQ</div><div class=\"v\" id=\"s_dlq\" style=\"color:var(--err)\">-</div></div>")
    h = str_concat(h, "<div class=\"card\"><div class=\"k\">Cluster Role</div><div class=\"v\" id=\"c_role\" style=\"font-size:20px;color:var(--acc)\">-</div></div>")
    h = str_concat(h, "</div><div class=\"row\">")
    h = str_concat(h, "<div class=\"card\"><div class=\"k\">ConduitQL Runner (Queues · DAGs · Streams · Cron)</div>")
    h = str_concat(h, "<div class=\"bar\" style=\"margin-top:8px\"><input id=\"tenant\" value=\"default\" style=\"width:120px\" placeholder=\"tenant\"><input id=\"cql\" value=\"STATS\" placeholder=\"ENQUEUE wf PRIORITY 9 DEPENDS_ON job_1 PAYLOAD {}\"><button onclick=\"execCql()\">Run</button></div>")
    h = str_concat(h, "<pre id=\"out\">Ready.</pre></div>")
    h = str_concat(h, "<div class=\"card\"><div class=\"k\">Cluster &amp; Merkle Integrity</div><pre id=\"cluster\">Loading...</pre></div>")
    h = str_concat(h, "</div></div><script>")
    h = str_concat(h, "function hdrs(){const t=document.getElementById('tok').value.trim();return t?{'Authorization':'Bearer '+t}:{};}")
    h = str_concat(h, "async function refreshAll(){try{const [s,c]=await Promise.all([fetch('/stats',{headers:hdrs()}).then(r=>r.json()),fetch('/cluster/status',{headers:hdrs()}).then(r=>r.json())]);")
    h = str_concat(h, "if(s.ok){document.getElementById('s_seq').textContent=s.seq;document.getElementById('s_ready').textContent=s.ready_jobs;document.getElementById('s_leased').textContent=s.leased_jobs;document.getElementById('s_done').textContent=s.done_jobs;document.getElementById('s_dlq').textContent=s.dlq_jobs;}")
    h = str_concat(h, "if(c.ok){document.getElementById('c_role').textContent=c.role+' (T'+c.term+')';}")
    h = str_concat(h, "document.getElementById('cluster').textContent=JSON.stringify({cluster:c,merkle_root:s.merkle_root,streams:s.stream_events,cron:s.cron_jobs},null,2);}catch(e){document.getElementById('cluster').textContent=String(e);}}")
    h = str_concat(h, "async function execCql(){const q=document.getElementById('cql').value;const tn=encodeURIComponent(document.getElementById('tenant').value||'default');const r=await fetch('/cmd?tenant='+tn,{method:'POST',headers:hdrs(),body:q});document.getElementById('out').textContent=await r.text();refreshAll();}")
    h = str_concat(h, "async function runAction(p,m){const r=await fetch(p,{method:m,headers:hdrs()});document.getElementById('out').textContent=await r.text();refreshAll();}")
    h = str_concat(h, "refreshAll();setInterval(refreshAll,4000);")
    h = str_concat(h, "</script></body></html>")
    return h
}
