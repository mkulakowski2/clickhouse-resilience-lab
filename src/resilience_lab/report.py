"""Local reports use only the measurements in each run's JSON."""
import json
from html import escape

CSS="""
*{box-sizing:border-box}body{margin:0;background:#f1f4f7;color:#132d41;font:15px/1.55 -apple-system,BlinkMacSystemFont,Arial,sans-serif;font-variant-numeric:tabular-nums}
main{max-width:1060px;margin:auto;padding:26px 24px 48px}header,article{background:white;padding:24px 28px;border-radius:14px;margin-bottom:16px;border:1px solid #dce3e9}
header{background:#102f44;color:#fff;border:0}.top{display:flex;justify-content:space-between;align-items:center;flex-wrap:wrap;gap:10px}
.eyebrow{font-weight:700;text-transform:uppercase;letter-spacing:.13em;font-size:12px;color:#20776e}header .eyebrow{color:#91edcd}
h1,h2,p,h3{margin:0}h1{font-size:clamp(25px,4vw,35px);line-height:1.2;letter-spacing:-.035em;margin:15px 0 8px}
h2{font-size:21px;line-height:1.3;margin:4px 0 8px;letter-spacing:-.02em}
p{color:#435f70}header p{color:#d1e3ec}a{color:#126a9b}header a{color:#bce7ff}b{font-weight:650}
.metrics{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:20px;margin:22px 0 5px}
.metrics strong{font-size:clamp(21px,3.2vw,31px);letter-spacing:-.03em;display:block;font-weight:600}
small,.legend{font-size:13px}small{color:#577082}.legend{display:flex;flex-wrap:wrap;gap:18px;margin-top:14px;font-weight:600}
figure{margin:10px 0}svg{display:block;width:100%;height:auto}summary{cursor:pointer;color:#145d87;font-weight:600}details{margin-top:16px}
table{width:100%;border-collapse:collapse;text-align:left;margin-top:12px}th{font-size:13px;color:#506b7d}
th,td{padding:9px 7px;border-bottom:1px solid #e5ebef;vertical-align:top;overflow-wrap:anywhere}
td:first-child{font-weight:600}td:last-child,th:last-child{text-align:right}.flag,.ok{padding:11px 14px;border-radius:7px;font-weight:500;margin:16px 0 4px}
.flag{background:#fff2dc;color:#804605}.ok{background:#e6f6ed;color:#136747}.key{font-size:13px;padding:4px 11px;border-radius:6px;background:#254b63}
@media(max-width:630px){main{padding:12px}article,header{padding:17px}table{font-size:13px}th,td{padding:8px 4px}.metrics{gap:10px;grid-template-columns:1fr 1fr}.metrics div:last-child{grid-column:1/-1}svg text{font-size:19px}small{font-size:12px}}
@media print{body{background:#fff}main{padding:0}article,header{break-inside:avoid}details{display:none}*{-webkit-print-color-adjust:exact}}
"""


def table(head,rows):
    return '<table><thead><tr>'+''.join(f'<th>{escape(str(v))}</th>' for v in head)+'</tr></thead><tbody>'+''.join(
        '<tr>'+''.join(f'<td>{escape(str(v))}</td>' for v in row)+'</tr>' for row in rows)+'</tbody></table>'


def graph(w):
    a=[r['p95_ms'] for r in w['actual']]
    f=[r['p95_ms'] for r in w['forecast']]
    limit=w['slo_ms']
    top=max(max(a+f),limit)*1.15
    def x(i): return 66+130*i
    def y(t): return round(188-163*t/top,2)
    s='<figure><svg viewBox="0 0 775 222" role="img" aria-label="Predicted and observed response times by window. Exact values are in the table below." font-size="14">'
    for i in range(len(a)):
        s+=f'<path d="M{x(i)} 14 V188" stroke="#e0e9ef"/><text x="{x(i)}" y="214" text-anchor="middle" fill="#486477">{i+1}</text>'
    for v in [0,limit]:
        s+=f'<path d="M51 {y(v)} H745" stroke="#c36b21" stroke-dasharray="4 4"/><text x="43" y="{y(v)+5}" text-anchor="end" fill="#9a520d">{v}</text>'
    for values,color,dash in [(f,"#4865b6","7 4"),(a,"#017970","none")]:
        pts=' '.join(f'{x(i)},{y(v)}' for i,v in enumerate(values))
        s+=f'<polyline points="{pts}" fill="none" stroke="{color}" stroke-width="3" stroke-dasharray="{dash}"/>'
        for i,v in enumerate(values):
            s+=f'<circle cx="{x(i)}" cy="{y(v)}" r="4.5" fill="{color}"/>'
    return s+'</svg></figure>'


def body(run):
    checks=run['checks']
    if run['status']!='complete':
        return '<article><h2>Run interrupted</h2><p>'+escape(run.get('error','See local logs'))+'</p></article>'
    d={k:e['data'] for k,e in checks.items()}
    w=d["Predictive scaling"]
    h=d["Self-healing"]
    st=d["Storage forecast"]
    t=d["Query tuning"]
    horizon=list(zip(w['forecast'],w['actual']))
    missed=sorted(set(w["actual_violations"])-set(w["predicted_violations"]))
    false=sorted(set(w["predicted_violations"])-set(w["actual_violations"]))
    listed=lambda x:', '.join(map(str,x)) or 'none'
    s=f"""<article><div class="eyebrow">01 &nbsp; Read performance</div><h2>Did the forecast catch the peak?</h2>
    <p>Each point is a burst of simultaneous reads. The forecast uses the median for that window across three earlier cycles. The fourth cycle was held out.</p>
    <div class="metrics"><div>Peak requests<strong>{w['predicted_peak']} → {w['actual_peak']}</strong><small>Forecast → observed</small></div>
    <div>Mean absolute error<strong>{w['latency_mae_ms']} ms</strong><small>Flat baseline {w['flat_latency_mae_ms']} ms</small></div>
    <div>Breaches detected<strong>{len(w['actual_violations'])-len(missed)} of {len(w['actual_violations'])}</strong><small>Above {w['slo_ms']} ms p95</small></div></div>
    <div class="legend"><span style="color:#017970">━ Observed p95</span><span style="color:#4865b6">┄ Predicted p95</span><span style="color:#9a520d">┄ Target in ms</span></div>"""
    s+=graph(w)
    s+=f'<p>Missed windows — {listed(missed)}. False alarms — {listed(false)}.</p>'
    s+='<details><summary>Inspect the six windows</summary>'+table(
        ['Window','Reads forecast','Actual','p95 forecast','Actual p95'],
        [(i,p['requests'],a['requests'],f"{p['p95_ms']:.1f} ms",f"{a['p95_ms']:.1f} ms") for i,(p,a) in enumerate(horizon,1)])+'</details></article>'
    s+='<article><div class="eyebrow">02 &nbsp; Predictive scaling</div>'
    if "pairs" in w:
        a,b=w['two_p95_ms'],w['three_p95_ms']
        hit=b<=w['slo_ms']
        s+=f"""<h2>Peak p95 went from {a} to {b} ms</h2><p>One replica joined shard 1 and completed synchronization and the first verified read in {w['ready_s']} s. The lab alternated test order across six pairs. Each reader served one query at a time.</p>
        <div class="{'ok' if hit else 'flag'}"><b>{'Target met' if hit else 'Capacity review needed'}.</b> The median of the six burst p95 values {'fell' if a>b else 'rose'} by {abs(w['reduction_pct'])}%. {w['improved_pairs']} of 6 pairs improved. The target was {w['slo_ms']} ms.</div>
        <small>Two and three refer to serving readers. Latency includes queueing. The extra replica was drained after the test.</small>"""
        s+='<details><summary>Inspect matched bursts</summary>'+table(['Pair','Two readers','Three readers'],
             [(i,f"{pair['two']['p95_ms']:.2f} ms",f"{pair['three']['p95_ms']:.2f} ms") for i,pair in enumerate(w['pairs'],1)])+'</details>'
    else:
        s+=f"<h2>Scale decision — {escape(w['decision'])}</h2><p>The test did not run a paired scale-out comparison.</p>"
    s+='<p style="margin-top:16px">The stricter cross-site policy vetoed a one-sided expansion. The performance experiment used a separate policy that permits same-site acknowledgments.</p></article>'
    s+=f"""<article><div class="eyebrow">03 &nbsp; Failures and recovery</div><h2>Read diversion and verified catch-up</h2>
    <p>The lab stopped one replica, read from its peer in {h['route_and_read_s']} s, wrote a marker, restarted the failed process once and verified its data in {h['restart_and_verify_s']} s from injection.</p>"""
    s+=table(["Lost site","Keeper voters left","Copies per shard","Strict writes","Full drill"],[
        (site,r["keepers_left"],r["copies_left"],f"Blocked at {r['strict_quorum']}",f"{r['total_recovery_s']} s")
        for site in ('A','B') for r in [d['Loss of '+site]]])
    s+='<p style="margin-top:13px">Separate lower-quorum markers survived failback. With no Keeper majority, a write failed and its absence was verified after recovery. All sites shared one Mac.</p></article>'
    s+='<article><div class="eyebrow">04 &nbsp; Data layout</div><h2>What changed the workload?</h2>'
    s+=table(['Experiment','Measured outcome'],[
        ("Tenant key, two shards"," / ".join(f"{v:,}" for v in d["Sharding"]["tenant_rows"])),
        ("Tenant key, three shadow shards"," / ".join(f"{v:,}" for v in d["Shadow migration and clone"]["shadow_rows"])),
        ("Account key, two shards"," / ".join(f"{v:,}" for v in d["Sharding"]["account_rows"])),
        ("Rows scanned for the same sum",f"{t['original_rows']:,} → {t['optimized_rows']:,}"),
        ("Next batch, projected vs observed",f"{st['next_forecast']:,} vs {st['actual']:,} bytes"),
        ("Headroom after batch five",f"{st['projected_batches_left']} batches at a {st['budget_bytes']:,} byte test limit"),
        ("Backup restored and checked",f"{d['Restore']['restored_rows']:,} rows on the same disk"),
        ("Canary restart",d["Patch upgrade"]["before"]+" → "+d["Patch upgrade"]["after"])])
    s+='</article><article><h2>Verification log</h2><p>Passed checks refer to test assertions. The forecast and service target are evaluated separately above.</p>'
    s+=table(['Check','Status','Time'],[(k,e['status'],str(e['seconds'])+' s') for k,e in checks.items()])
    s+='</article>'
    return s


def render(run,path):
    inventory=run["checks"].get("Inventory",{}).get("data",{})
    title=escape(run["profile"].title())+" lab"
    text=f"""<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>ClickHouse Resilience Lab · {title}</title>
    <style>{CSS}</style><main><header><div class="top"><span class="eyebrow">ClickHouse Resilience Lab</span>
    <span class="key">{title} · {run['elapsed_s']} s</span></div>
    <h1>Scaling and recovery test</h1><p>{inventory.get('servers','–')} initial servers · {inventory.get('keepers','–')} Keeper voters · Synthetic payments · One Mac</p>
    <p>{escape(run['created'])} · <a href="{escape(path.with_suffix('.json').name)}">Raw measurements</a></p></header>
    {body(run)}
    <small>Run {escape(run['run'])} · {'All lab processes stopped' if run['all_stopped'] else 'Check running processes'} · Controlled replay only. No production throughput, regional resilience or recovery commitments established.</small></main></html>"""
    path.write_text(text)

