"use strict";
const $=id=>document.getElementById(id);
let tokenRequired=false,controller=null,snapshot=null,simulation=false,simCount=0,simGeneration=0,busy=false,streamGeneration=0;
function el(tag,text,cls){const e=document.createElement(tag);if(text!==null&&text!==undefined)e.textContent=String(text);if(cls)e.className=cls;return e}
function note(msg,error=false){$("notice").textContent=msg;$("notice").className=error?"error":""}
function connection(text,cls=""){$("connection").textContent=text;$("connection").className="badge "+cls}
function headers(){let h={"Content-Type":"application/json"};if(tokenRequired)h.Authorization="Bearer "+$("token").value;return h}
async function raw(path,body,signal){const r=await fetch(path,{method:body?"POST":"GET",headers:headers(),body:body?JSON.stringify(body):undefined,signal});if(!r.ok){const d=await r.json().catch(()=>({detail:r.statusText}));const error=Error(typeof d.detail==="string"?d.detail:JSON.stringify(d.detail));error.status=r.status;throw error}return r}
async function api(path,body){return (await raw(path,body)).json()}
const num=x=>Number(x).toLocaleString();
const pct=x=>(x*100).toFixed(1)+"%";
const ms=x=>x==null?"—":num(x)+" ms";
const utc=x=>x?x.replace("T"," ").slice(0,19)+"Z":"—";
function empty(target,text){target.replaceChildren(el("p",text,"empty"))}
function tableEmpty(target,text,n){const tr=el("tr"),td=el("td",text,"empty");td.colSpan=n;tr.append(td);target.replaceChildren(tr)}
function drawChart(){
 const chart=$("chart"),ctx=chart.getContext("2d"),data=snapshot?.series||[],w=chart.clientWidth,h=chart.clientHeight,dpr=window.devicePixelRatio||1;
 if(!w||!h)return;chart.width=w*dpr;chart.height=h*dpr;ctx.scale(dpr,dpr);ctx.clearRect(0,0,w,h);
 const l=42,r=12,t=10,b=30,cw=Math.max(1,w-l-r),ch=Math.max(1,h-t-b);
 ctx.font="11px system-ui";ctx.fillStyle="#6b828a";ctx.strokeStyle="#dce7e9";ctx.lineWidth=1;
 if(!data.length){ctx.fillText("No projected traffic yet",l,h/2);return}
 const max=Math.max(1,...data.map(d=>d.events));const top=Math.max(4,Math.ceil(max/4)*4);
 for(let i=0;i<=4;i++){const y=t+ch-i*ch/4;ctx.beginPath();ctx.moveTo(l,y);ctx.lineTo(w-r,y);ctx.stroke();ctx.fillText(String(top*i/4),4,y+4)}
 const x=i=>l+(data.length===1?cw/2:i*cw/(data.length-1)),y=v=>t+ch-(v/top)*ch;
 ctx.save();ctx.beginPath();ctx.rect(l,t,cw,ch);ctx.clip();
 ctx.beginPath();ctx.moveTo(x(0),t+ch);data.forEach((d,i)=>ctx.lineTo(x(i),y(d.events)));ctx.lineTo(x(data.length-1),t+ch);ctx.closePath();ctx.fillStyle="#d8efec";ctx.fill();
 for(const [field,color] of [["events","#0c8989"],["errors","#bd5261"]]){ctx.beginPath();ctx.strokeStyle=color;ctx.lineWidth=2;data.forEach((d,i)=>i?ctx.lineTo(x(i),y(d[field])):ctx.moveTo(x(i),y(d[field])));ctx.stroke()}
 ctx.restore();ctx.fillStyle="#6b828a";const indices=[...new Set([0,Math.floor((data.length-1)/2),data.length-1])];indices.forEach((i,j)=>{ctx.textAlign=j===0?"left":j===indices.length-1?"right":"center";ctx.fillText(data[i].bucket.slice(11,16),x(i),h-7)});ctx.textAlign="left";
 $("chart-caption").textContent="Chart total: "+num(data.reduce((s,d)=>s+d.events,0))+" events · "+num(data.reduce((s,d)=>s+d.errors,0))+" server errors. Empty minutes are zero-filled."
}
function render(s){
 snapshot=s;$("total").textContent=num(s.total_events);$("projected").textContent=num(s.projected_events)+" projected";$("pending").textContent=num(s.pending);$("error-rate").textContent=pct(s.summary.error_rate);$("error-count").textContent=num(s.summary.errors)+" server errors";$("p95").textContent=ms(s.summary.p95_upper_ms);$("duplicates").textContent=num(s.duplicates);
 $("max-time").textContent=utc(s.max_event_time);$("watermark").textContent=utc(s.watermark);$("late").textContent=num(s.late_events);$("checkpoint").textContent=num(s.checkpoint);$("generation").textContent=s.generation;$("quarantine").textContent=num(s.quarantined);$("updated").textContent=utc(s.projection_updated);
 const rows=$("service-list");rows.replaceChildren();if(!s.services.length)tableEmpty(rows,"Generate events to view service health.",6);
 for(const r of s.services){const tr=el("tr");tr.append(el("td",r.service),el("td",num(r.events)),el("td",pct(r.error_rate),r.error_rate>=.1?"red":""),el("td",ms(r.avg_latency_ms)),el("td",ms(r.p95_upper_ms)),el("td",num(r.late_events)));rows.append(tr)}
 $("alert-count").textContent=s.alerts.length;const alerts=$("alerts");alerts.replaceChildren();if(!s.alerts.length)empty(alerts,"No matching error-rate windows.");
 for(const a of s.alerts){const div=el("div",null,"alert");div.append(el("strong",a.service+" · "+pct(a.error_rate)+" 5xx"),el("p",utc(a.bucket)+" · "+a.errors+"/"+a.events+" events"));alerts.append(div)}
 const offsets=$("offset-list");offsets.replaceChildren();if(!s.broker_offsets.length)empty(offsets,"No broker messages observed.");
 for(const o of s.broker_offsets){const d=el("div",null,"offset");d.append(el("strong",o.topic+" / partition "+o.partition_id),el("p","Durable: "+o.durable_offset+" · Acked: "+(o.acked_offset??"—")));offsets.append(d)}drawChart();
}
async function refresh(){try{render(await api("/api/metrics?minutes="+$("minutes").value));connection("Connected","good")}catch(e){note(e.message,true);connection("Disconnected","bad")}}
async function connect(){
 if(controller)controller.abort();const gen=++streamGeneration;controller=new AbortController();const signal=controller.signal;
 while(!signal.aborted&&gen===streamGeneration){
  try{
   const response=await raw("/api/live?minutes="+$("minutes").value,undefined,signal);
   if(!response.body)throw Error("Streaming unavailable");
   connection("Live SSE","good");const reader=response.body.getReader(),decoder=new TextDecoder();let buffer="";
   while(true){const {done,value}=await reader.read();if(done)break;buffer+=decoder.decode(value,{stream:true});if(buffer.length>2000000)throw Error("Stream frame too large");
    let idx;while((idx=buffer.indexOf("\n\n"))>=0){const frame=buffer.slice(0,idx);buffer=buffer.slice(idx+2);const line=frame.split("\n").find(x=>x.startsWith("data: "));if(line)render(JSON.parse(line.slice(6)))}}
  }catch(e){if(signal.aborted)return;connection("Reconnecting","bad");note(e.message,true);if([401,403,503].includes(e.status)||tokenRequired&&!$("token").value)return}
  if(!signal.aborted)await new Promise(resolve=>setTimeout(resolve,2000));
 }
}
async function perform(fn){if(busy)return;busy=true;try{await fn();await refresh()}catch(e){note(e.message,true)}finally{busy=false}}
$("seed-form").onsubmit=e=>{e.preventDefault();perform(async()=>{const r=await api("/api/demo",{seed:Number($("seed").value),count:Number($("count").value),scenario:$("scenario").value});note("Inserted "+r.inserted+" · duplicates "+r.duplicates)})};
$("process").onclick=()=>perform(async()=>{const r=await api("/api/process",{limit:5000});note("Processed "+r.processed+" · pending "+r.pending)});
$("replay").onclick=()=>perform(async()=>{if(!confirm("Rebuild analytics atomically from the durable log? No events will be deleted."))return;const r=await api("/api/replay",{});note("Replayed "+r.processed+" events · generation "+r.generation)});
$("ingest").onclick=()=>perform(async()=>{const r=await api("/api/events",{events:JSON.parse($("custom").value)});note("Inserted "+r.inserted+" · duplicates "+r.duplicates)});
$("refresh").onclick=refresh;$("minutes").onchange=()=>{refresh();connect()};$("connect").onclick=()=>{refresh();connect()};
$("event-refresh").onclick=async()=>{try{const events=(await api("/api/events?limit=30")).events;const b=$("event-list");b.replaceChildren();if(!events.length)tableEmpty(b,"No durable events.",5);for(const r of events){const tr=el("tr");tr.append(el("td",r.seq),el("td",r.service),el("td",utc(r.event_time)),el("td",r.status,r.status>=500?"red":""),el("td",ms(r.latency_ms)));b.append(tr)}}catch(e){note(e.message,true)}};
$("quarantine-load").onclick=async()=>{try{const records=(await api("/api/quarantine")).records;const target=$("quarantine-list");target.replaceChildren();if(!records.length)empty(target,"No quarantined broker messages.");for(const r of records){const d=el("div",null,"offset");d.append(el("strong",r.topic+" / "+r.partition_id+" / "+r.offset_id),el("p",r.reason+" · "+r.size_bytes+" bytes"),el("p","SHA256 "+r.payload_sha256.slice(0,16)+"…"));target.append(d)}}catch(e){note(e.message,true)}};
$("export").onclick=async()=>{try{const r=await raw("/api/export.csv");const url=URL.createObjectURL(await r.blob()),a=el("a");a.href=url;a.download="streampulse-services.csv";a.click();setTimeout(()=>URL.revokeObjectURL(url),1000)}catch(e){note(e.message,true)}};
async function simulate(gen){
 if(gen!==simGeneration)return;
 if(!simulation||simCount>=20){simulation=false;$("live-toggle").textContent="Start live simulation";return}
 try{
  const seed=crypto.getRandomValues(new Uint32Array(1))[0]&0x7fffffff;
  const anchor=new Date(Date.now()-120000).toISOString();
  const r=await api("/api/demo",{seed,count:40,anchor,scenario:$("scenario").value});simCount++;note("Live burst "+simCount+"/20 · "+r.inserted+" inserted");
 }catch(e){note(e.message,true);simulation=false}
 if(gen!==simGeneration)return;
 if(simulation)setTimeout(()=>simulate(gen),2000);else $("live-toggle").textContent="Start live simulation";
}
$("live-toggle").onclick=()=>{if(simulation){simulation=false;simGeneration++;$("live-toggle").textContent="Start live simulation";return}simulation=true;simCount=0;$("live-toggle").textContent="Stop live simulation";simulate(++simGeneration)};
window.addEventListener("resize",drawChart);
(async()=>{try{const h=await api("/api/health");tokenRequired=h.token_required;$("auth").hidden=!tokenRequired;$("worker").textContent=h.auto_projection?"Auto worker":"Manual worker";tableEmpty($("event-list"),"Load events to inspect the durable log.",5);if(tokenRequired){note("Enter the workspace bearer token.");connection("Token required")}else{await refresh();connect()}}catch(e){note(e.message,true)}})();
