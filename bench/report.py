"""Render runs.jsonl and its per-trial *.csv.gz observations as one offline HTML file."""
import argparse
import csv
import gzip
from html import escape
import json
import math
from pathlib import Path
from statistics import median

SIDES = {"baseline": "Mini 优化前", "serial": "Mini 单绑定协程", "mini": "Mini", "volcano": "Volcano", "kube": "kube-scheduler", "stock": "Mini 默认限流"}
MODES = {"backlog": "预填队列", "live": "边提交边调度", "refill": "持续补流"}
CASES = {
    "train": ("训练", "1 组 × 1,000 Pod"),
    "inference": ("推理", "50 组 × 20 Pod"),
    "steady": ("持续补流", "100 组 × 20 Pod，先放 600，待绑定数降到 400 后每次补 200"),
    "pressure": ("推理长队列", "200 组 × 20 Pod"),
    "mixed-gpu": ("训推混合", "1 组 × 500 ＋ 25 组 × 20，每 Pod 申请 1 张模拟 GPU"),
    "flow500": ("Flow 500", "1 个应用，10 × 10 × 5，逐层全部到齐"),
    "flow1000": ("Flow 1,000", "1 个应用，10 × 10 × 10，逐层全部到齐"),
    "flow-topo": ("Flow 拓扑", "10 × 10 × 10，固定 S2，S1 评分"),
    "ark": ("方舟", "50 个应用，每个 1 × 5 × 2 × 2，逐层门槛 1、1、2、2"),
    "ark-topo": ("方舟拓扑", "50 个应用 × 20 Pod，固定 S2，S1 评分"),
    "stock": ("客户端限流", "1 组 × 50 Pod，对比 Mini 默认 5/10 与压测配置 1,000/2,000"),
    "smoke": ("冒烟验证", "2 组 × 10 Pod"),
}
SECTIONS = [
    ("单层 Gang 对照", ("train", "inference", "pressure", "mixed-gpu", "steady"),
     "各调度器使用各自的成组机制，组内全部成员到齐才可调度。混合场景的应用分位数主要反映占多数的推理组。"),
    ("Mini 多层 Gang", ("flow500", "flow1000", "flow-topo", "ark", "ark-topo"),
     "Flow 三层均要求全部成员。方舟四层门槛依次为 1、1、2、2。拓扑场景通过选择器固定应用的 S2，S1 只参与评分。此处不与单层结果直接排名。"),
    ("Mini 客户端限流对照", ("stock",),
     "相同的 50 个 Pod。Mini 默认客户端为 5 QPS、突发 10，其他测试配置为 1,000 QPS、突发 2,000。"),
    ("冒烟验证", ("smoke",), "仅用于核对绑定链路。"),
]


def observations(path, row):
    # Keep the timestamp of every bind. The browser computes a median across
    # repetitions for each order statistic, without pooling individual Pods.
    bound, apps, nodes = [], {}, set()
    with gzip.open(path, "rt", encoding="utf-8", newline="") as stream:
        for pod in csv.DictReader(stream):
            nodes.add(pod["node"])
            app = pod["pod"].rsplit("-p", 1)[0]
            created, end = float(pod["create_s"]), float(pod["bind_s"])
            last_post, last_bind = apps.get(app, (created, end))
            apps[app] = max(last_post, created), max(last_bind, end)
            bound.append(round(end * 1_000_000))
    if len(bound) != row["n"] or row["bound"] != row["n"]:
        raise ValueError(f"Binding count mismatch in {path}")
    latencies = sorted(end - start for start, end in apps.values())
    row["app_p99"] = latencies[math.ceil(.99 * len(latencies)) - 1]
    bound.sort()
    row["nodes"] = len(nodes)
    low, high = len(bound) // 10, len(bound) * 9 // 10
    if high > low > 0 and bound[high-1] > bound[low-1]:
        row["middle_rate"] = (high-low)*1e6/(bound[high-1]-bound[low-1])
    return bound


def load(folder):
    groups, failures = {}, []
    for line in (folder / "runs.jsonl").read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        r = json.loads(line)
        mode, case, side = r["mode"], r["case"], r["side"]
        if case not in CASES or mode not in MODES or side not in SIDES:
            raise ValueError(f"Unknown trial {mode}/{case}/{side}")
        group = groups.setdefault((mode, case, side), {"valid": [], "invalid": 0, "n": r["n"]})
        if group["n"] != r["n"]:
            raise ValueError("Different batch sizes in the same scenario")
        if "invalid" in r:
            failures.append(r)
            group["invalid"] += 1
            continue
        if any(item["round"] == r["round"] for item in group["valid"]):
            raise ValueError(f"Duplicate valid trial {mode}/{case}/{side}/{r['round']}")
        r["curve"] = observations(folder / (r["tag"] + ".csv.gz"), r)
        group["valid"].append(r)
    return groups, failures


def row_html(side, group):
    runs = group["valid"]
    head = (f'<td><i class="{side}"></i>{SIDES[side]}</td>'
            f'<td>{len(runs)} / {group["invalid"]}</td>')
    if not runs:
        return '<tr>' + head + '<td colspan="10">无有效轮次</td></tr>'

    def mid(key):
        return median(r[key] for r in runs)

    rates = [r["throughput"] for r in runs]
    middle = f'{mid("middle_rate"):,.1f}' if all("middle_rate" in r for r in runs) else "—"
    cells = (f'<td class="rate">{mid("throughput"):,.1f}'
             f'<small>{min(rates):,.1f} – {max(rates):,.1f}</small></td>'
             f'<td>{middle}</td><td>{mid("bind_rate"):,.1f}</td><td>{mid("nodes"):g}</td>')
    for metric in ("after_create_s", "app_p50", "app_p99", "app_max", "pod_p99", "cpu_ms"):
        cells += f"<td>{mid(metric):.3f}</td>"
    return f"<tr>{head}{cells}</tr>"


def tables(groups):
    cards, charts = [], []
    for title, cases, description in SECTIONS:
        parts = []
        for mode, name in MODES.items():
            rows = []
            for case in cases:
                data = {s: groups[mode, case, s] for s in SIDES if (mode, case, s) in groups}
                if not data:
                    continue
                curves = {s: [{k: r[k] for k in ("round", "curve", "throughput", "cpu_ms", "middle_rate") if k in r}
                              for r in items["valid"]] for s, items in data.items() if items["valid"]}
                label, detail = CASES[case]
                if mode == "refill":
                    lows = [r["min_pending"] for g in data.values() for r in g["valid"]]
                    if lows:
                        detail += f"。中段最低观察到 {min(lows)} 个待绑定"
                link = ""
                if curves:
                    link = f'<button data-id="{len(charts)}">查看曲线 ↗</button>'
                    charts.append(dict(mode=mode, modeLabel=name, label=label,
                                       detail=detail, sides=curves))
                rows.append(f'<tr class="group"><th colspan="12">{label} <span>{detail}</span>{link}</th></tr>')
                rows.extend(row_html(side, g) for side, g in data.items())
            if rows:
                columns = ["调度器", "有效 / 剔除", "吞吐<br>Pod/s", "中间 80%<br>Pod/s", "绑定窗口<br>Pod/s", "用到的<br>节点数", "创建后<br>耗时 s",
                           "应用<br>P50 s", "应用<br>P99 s", "应用<br>最慢 s", "Pod<br>P99 s", "CPU<br>ms/Pod"]
                parts.append(f'<h3>{name}</h3><div class="scroll"><table><thead><tr>' +
                             ''.join(f'<th>{c}</th>' for c in columns) + '</tr></thead><tbody>' +
                             ''.join(rows) + '</tbody></table></div>')
        if parts:
            cards.append(f'<section><h2>{title}</h2><p>{description}</p>{"".join(parts)}</section>')
    return ''.join(cards), charts


def report(folder):
    groups, failures = load(folder)
    sections, charts = tables(groups)
    valid = [r for g in groups.values() for r in g["valid"]]
    if not valid:
        raise ValueError("No valid measurements")
    issues = ''.join(f'<li>{MODES[r["mode"]]} · {CASES[r["case"]][0]} · {SIDES[r["side"]]}'
                     f' · 第 {r["round"]} 轮 <code>{escape(r["tag"])}</code>　{escape(r["invalid"])}</li>'
                     for r in failures)
    dataset = json.dumps(dict(charts=charts, sides=SIDES), ensure_ascii=False, separators=(',', ':'))
    environment = ""
    if any(r["side"] == "serial" for r in valid):
        environment = ('<p>Mini 使用 16 个绑定协程。单绑定协程组使用相同的二进制，只设置 --bind-workers=1。'
                       '持续补流按四方轮换，预填推理对照三种 Mini 配置。其余场景仅各取一轮验证。</p>')
    if {"initial", "limited"}.issubset({r.get("environment") for r in valid}):
        environment = ('<p>持续补流每轮重建控制面。4,000 Pod、三方边提交边调度、限流对照共用另一套 1,900 MiB 的控制面，长队列期间触及内存限额，数据波动较大。'
                       '其他场景在首次环境完成。请在相同场景和模式内比较。<a href="summary.md">查看实验说明</a></p>')
    return (HTML.replace("@@ENVIRONMENT@@", environment).replace("@@VALID@@", str(len(valid))).replace("@@INVALID@@", str(len(failures)))
            .replace("@@BOUND@@", f'{sum(r["bound"] for r in valid):,}')
            .replace("@@TABLES@@", sections).replace("@@ISSUES@@", issues or "<li>没有剔除轮次。</li>")
            .replace("@@DATA@@", dataset.replace("<", r"\u003c")))


HTML = r"""<!doctype html>
<html lang="zh-CN"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Mini Scheduler · 训推调度压测</title>
<style>
*{box-sizing:border-box}
:root{--ink:#162e3b;--sub:#516878;--edge:#dee7ec;--baseline:#87528e;--serial:#b92e51;--mini:#057a71;--kube:#355ac8;--volcano:#b45313;--stock:#8554b3}
body{margin:0;background:#f4f7f9;color:var(--ink);font:14px/1.65 -apple-system,BlinkMacSystemFont,"PingFang SC","Microsoft YaHei",sans-serif;font-variant-numeric:tabular-nums}
main{max-width:1340px;margin:auto;padding:36px 3% 70px}
header{display:flex;flex-wrap:wrap;justify-content:space-between;gap:18px;align-items:center;margin:0 4px 24px}
b.caption{font:600 12px ui-monospace,monospace;color:var(--mini);letter-spacing:.13em}
h1,h2,h3,p{margin:0}h1{font-size:clamp(25px,3vw,34px);letter-spacing:-.02em;margin:2px 0}
h2{font-size:20px}h3{color:var(--mini);font-size:15px;margin:17px 0 8px}
p,li{color:var(--sub)}section{background:white;border:1px solid var(--edge);border-radius:16px;margin:18px 0;padding:22px 26px;box-shadow:0 3px 8px #18354405}
.counts,.controls,.legend{display:flex;gap:12px;flex-wrap:wrap;align-items:center}
.counts div{border-left:1px solid #cbd8de;padding:0 12px}.counts strong{font-size:25px;font-weight:650;line-height:1.3;display:block}
small,label{color:var(--sub);font-size:12px;display:block;font-weight:400}
.controls{justify-content:space-between;gap:8px;margin-bottom:12px}
select,button{background:#f4f8fa;color:var(--ink);border:1px solid var(--edge);border-radius:7px;font:inherit;font-weight:500;padding:6px 10px;cursor:pointer}
select:focus,button:focus{outline:2px solid var(--mini)}
.legend{margin:14px 0 8px;gap:8px 25px}.legend strong{font-size:19px}.legend span{font-size:13px}
.legend div{min-width:150px}.legend small{margin-left:15px}
i{display:inline-block;width:9px;height:9px;border-radius:50%;margin-right:6px}
.serial{background:var(--serial)}.baseline{background:var(--baseline)}.mini{background:var(--mini)}.volcano{background:var(--volcano)}.kube{background:var(--kube)}.stock{background:var(--stock)}
canvas{width:100%;height:310px;display:block;cursor:crosshair;touch-action:pan-y}
#readout{font-size:13px;background:#f2f7f8;padding:9px 12px;border-radius:7px;min-height:40px}
#desc{font-size:13px}#readout span{white-space:nowrap;margin-right:20px}
.scroll{overflow:auto;border-radius:10px;border:1px solid var(--edge);margin:6px 0 2px}
table{border-collapse:collapse;width:100%;text-align:right;white-space:nowrap;font-size:13px}
th,td{padding:10px 12px;border-bottom:1px solid var(--edge)}th:first-child,td:first-child{text-align:left}
thead{background:#f4f7f9;color:var(--sub);line-height:1.4}th{font-weight:600}
tr:last-child td{border:0}tr:not(.group):hover td{background:#fafbfd}
.group th{background:#eff7f6;color:#185853;font-size:14px;padding:8px 12px}
.group span{font-size:12px;font-weight:400;color:#4c7074;margin-left:8px}
.group button{float:right;background:transparent;border:none;color:#17655e;font-size:12px;padding:2px 0}
.rate{font-size:16px;font-weight:650}.rate small{font-size:11px}
ul{padding-left:20px;margin:10px 0}li{margin-bottom:8px}details{margin-top:14px;overflow-wrap:anywhere}summary{cursor:pointer;font-weight:600}
@media(max-width:680px){main{padding:18px 10px}.counts{gap:4px}.counts div{padding:0 9px}.counts strong{font-size:20px}section{padding:15px 13px}canvas{height:260px}.legend{gap:8px}.legend div{min-width:132px}.legend strong{font-size:16px}th,td{padding:8px}td:first-child{position:sticky;left:0;background:#fff}}
@media print{body{background:white}main{padding:0}section{break-inside:avoid;box-shadow:none}table{font-size:10px}th,td{padding:5px}.scroll{overflow:visible}button{display:none}.rate{font-size:11px}.rate small{font-size:9px}}
</style>
<main>
<header><div><b class="caption">KIND / KWOK　·　SCHEDULING</b>
<h1>Mini Scheduler 训推调度压测</h1>
<p>200 个模拟节点 · 单机 4 vCPU 虚拟机 · 以 Pod 绑定为完成点</p></div>
<div class="counts"><div><small>有效轮次</small><strong>@@VALID@@</strong></div>
<div><small>剔除轮次</small><strong>@@INVALID@@</strong></div><div><small>有效绑定总数</small><strong>@@BOUND@@</strong></div></div></header>
@@ENVIRONMENT@@
<section id="curves">
<div class="controls"><h2>累计绑定进度</h2><div class="controls" style="margin:0">
<select id="mode" aria-label="压测模式"></select><select id="scenario" aria-label="场景"></select>
<select id="trial" aria-label="轮次"></select></div></div>
<p id="desc"></p><div id="legend" class="legend"></div>
<canvas id="plot" aria-label="累计绑定 Pod 数随时间变化"></canvas>
<div id="readout" aria-live="off"></div>
<p style="font-size:12px;margin-top:10px">移动指针或轻点曲线查看进度。中位曲线按第 1 到第 N 个 Pod 的绑定时刻逐点取中位数。表内各指标独立取有效轮次的中位数，吞吐下方为最小值与最大值。</p>
</section>
@@TABLES@@
<section><h2>测量口径和边界</h2>
<ul>
<li><b>预填队列</b>在创建负载前暂停调度器，全部 Pod 的创建请求返回后发出恢复指令。吞吐为 Pod 数除以从发出指令至最后一次绑定的秒数，包含首个绑定之前的等待。这衡量一批积压任务的处理速度，队列排空后不补充请求。</li>
<li><b>持续补流</b>先预填 600 个 Pod，恢复后按待绑定数补流，整批吞吐从发出恢复指令开始。重点看中间 80% 的吞吐，若该窗口内出现已创建但未观察到绑定的数量降至零，本轮无效。</li>
<li><b>边提交边调度</b>从开始并发提交 Pod 计时，直至最后一次绑定。该吞吐包含提交开销。不同模式计时起点不同，分开比较。</li>
<li><b>中间 80%</b>为第 10% 至第 90% 个绑定事件之间的处理速率。预填 4,000 Pod 时，这段区间至少还有 400 个待绑定。使用节点数按实际绑定落点去重。</li>
<li><b>绑定窗口</b>用总 Pod 数除以首次至末次绑定的时长，排除首个绑定前的等待。<b>创建后耗时</b>从整批最后一次创建成功返回算到最后一次绑定。</li>
<li><b>应用时延</b>从应用最后一个 Pod 创建返回到该应用最后一次绑定。<b>Pod 时延</b>从各自创建返回到首次观察到 spec.nodeName。P99 取向上取整的顺序统计量，应用数不足 100 时通常等于最大值。<b>CPU</b>为调度器进程用户态与内核态 CPU 时间增量除以绑定数。</li>
<li>Mini 使用单进程 godel-aio。Volcano v1.11.2 与 kube-scheduler v1.36.1 使用各自的 PodGroup。各进程共用专用 kind 控制面、同一批 KWOK v0.4.0 节点和同一套 Watch 计时方式。每节点模拟 64 核、512 GiB 内存和 8 张 GPU。每 Pod 申请 1 核和 1 GiB，只有混合场景额外申请 GPU。</li>
<li>观察结果反映本机调度、API 写入和事件传递成本。模拟节点不执行真实训练、推理或 GPU 计算。有限轮次的中位数与极差不能证明生产吞吐上限或统计显著性。</li>
</ul>
<details><summary>剔除记录（@@INVALID@@ 轮）</summary><ul>@@ISSUES@@</ul></details>
</section>
</main>
<script>
const {charts,sides}=@@DATA@@;
const $=id=>document.getElementById(id), mode=$("mode"), scenario=$("scenario"), trial=$("trial"), plot=$("plot");
const colors=Object.fromEntries(Object.keys(sides).map(s=>[s,getComputedStyle(document.documentElement).getPropertyValue("--"+s).trim()]));
const options=(el,list)=>el.replaceChildren(...list.map(([value,label])=>new Option(label,value)));
function med(vals){
  vals.sort((a,b)=>a-b);
  return (vals[(vals.length-1)>>1]+vals[vals.length>>1])/2;
}
let series=[],cursor=null;
function render(){
  const chart=charts[+scenario.value];
  $("desc").textContent=chart.detail+"。横轴起点为"+(chart.mode!=="live"?"发出恢复指令":"开始提交 Pod")+"。";
  series=[];
  for(const [side,all] of Object.entries(chart.sides)){
    const runs=all.filter(r=>!+trial.value||r.round===+trial.value);
    if(!runs.length)continue;
    const times=runs[0].curve.map((_,i)=>med(runs.map(r=>r.curve[i]))/1e6);
    series.push({side,times,throughput:med(runs.map(r=>chart.mode==="refill"?r.middle_rate:r.throughput)),cpu:med(runs.map(r=>r.cpu_ms)),n:runs.length});
  }
  $("legend").innerHTML=series.map(s=>'<div><i class="'+s.side+'"></i>'+sides[s.side]+
    '　<span>'+s.n+' 轮</span><small>'+(chart.mode==='refill'?'中段 ':'整批 ')+'<strong style="color:'+colors[s.side]+'">'+s.throughput.toFixed(1)+
    '</strong> Pod/s · '+s.cpu.toFixed(2)+' ms/Pod</small></div>').join("");
  cursor=null;
  draw();
}
function draw(){
  const w=plot.clientWidth,h=plot.clientHeight,dpr=window.devicePixelRatio||1;
  plot.width=w*dpr;plot.height=h*dpr;
  const g=plot.getContext("2d");g.scale(dpr,dpr);
  const left=47,right=w-18,top=25,bottom=h-35;
  const maxT=Math.max(...series.map(s=>s.times[s.times.length-1])),maxN=Math.max(...series.map(s=>s.times.length));
  const x=t=>left+t/maxT*(right-left),y=n=>bottom-n/maxN*(bottom-top);
  function line(x0,y0,x1,y1,color){g.strokeStyle=color;g.beginPath();g.moveTo(x0,y0);g.lineTo(x1,y1);g.stroke()}
  g.font='12px -apple-system, sans-serif';g.fillStyle="#536b77";
  g.fillText("Pod",5,13);
  g.textAlign="right";
  for(let i=0;i<=4;i++){
    const n=Math.round(maxN*i/4);line(left,y(n),right,y(n),"#dfE8ec");g.fillText(n,left-9,y(n)+4);
  }
  const ticks=w<500?4:8;
  for(let i=0;i<=ticks;i++){
    const t=i*maxT/ticks;
    g.textAlign=i===ticks?"right":"center";
    g.fillText(t.toFixed(maxT<2?2:1)+"s",x(t),bottom+22);
  }
  g.lineWidth=2;
  for(const s of series){
    g.strokeStyle=colors[s.side];g.beginPath();g.moveTo(left,bottom);
    s.times.forEach((t,i)=>{g.lineTo(x(t),y(i));g.lineTo(x(t),y(i+1))});
    g.stroke();
    g.fillStyle=colors[s.side];g.beginPath();g.arc(x(s.times[s.times.length-1]),top,3.5,0,2*Math.PI);g.fill();
  }
  const t=cursor===null?maxT:Math.max(0,Math.min(1,(cursor-left)/(right-left)))*maxT;
  if(cursor!==null){g.lineWidth=1;g.setLineDash([3,3]);line(x(t),top,x(t),bottom,"#496373")}
  $("readout").innerHTML='<span><b>'+t.toFixed(3)+' s</b></span>'+series.map(s=>{
    let n=s.times.findIndex(v=>v>t);
    if(n<0)n=s.times.length;
    return '<span><i class="'+s.side+'"></i>'+sides[s.side]+'　'+n.toLocaleString()+' / '+s.times.length.toLocaleString()+
      (n===s.times.length?'　完成于 '+s.times[n-1].toFixed(3)+' s':'')+'</span>';
  }).join("");
}
function selectCase(){
  const trials=new Set(Object.values(charts[+scenario.value].sides).flat().map(r=>r.round));
  options(trial,[[0,"各轮中位数"],...[...trials].sort((a,b)=>a-b).map(i=>[i,"第 "+i+" 轮"])]);render();
}
function selectMode(id){
  options(scenario,charts.map((c,i)=>[i,c.label,c.mode]).filter(v=>v[2]===mode.value));
  if(id!==undefined)scenario.value=id;
  selectCase();
}
options(mode,[...new Map(charts.map(c=>[c.mode,c.modeLabel]))]);
if(charts.some(c=>c.mode==="refill"))mode.value="refill";
mode.onchange=()=>selectMode();scenario.onchange=selectCase;trial.onchange=render;
plot.onpointermove=plot.onpointerdown=e=>{cursor=e.clientX-plot.getBoundingClientRect().left;draw()};
plot.onpointerleave=e=>{if(e.pointerType==="mouse"){cursor=null;draw()}};
window.addEventListener("resize",draw);
for(const b of document.querySelectorAll("button[data-id]"))b.onclick=()=>{
  mode.value=charts[b.dataset.id].mode;selectMode(b.dataset.id);$("curves").scrollIntoView({block:"start"});
};
selectMode();
</script></html>"""

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    args.output.write_text(report(args.folder), encoding="utf-8")
