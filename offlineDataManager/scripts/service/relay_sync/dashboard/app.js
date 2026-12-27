"use strict";
const $ = id => document.getElementById(id);
const fmt = n => n == null ? "—" : Number(n).toLocaleString("zh-CN");
const esc = s => String(s ?? "").replace(/[&<>"']/g,x=>({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[x]));
const date = d => !d?"—":d.replace(/^(\d{4})(\d{2})(\d{2})$/,"$1-$2-$3").replace(/^(\d{4})(\d{2})$/,"$1-$2");
const time = t => t ? t.substring(0,19).replace("T"," ") : "—";
const short = v => v>=10000 ? (v/10000).toFixed(1)+"万" : fmt(Math.round(v));
const needsReview = x => x.status === "待复核" || x.errors > 0;
const checked = x => ["已查完","已覆盖"].includes(x.status);
const pct = x => x.goal ? (x.checked*100/x.goal).toFixed(1)+"%" : "—";
const track = x => '<div class="track"><span style="width:'+pct(x)+'"></span></div>';
const badge = x => '<span class="badge '+(checked(x)?"bDone":x.status==="下载中"?"bLive":x.status==="待复核"?"bWarn":"")+'">'+esc(x.status)+'</span>';
const labels = ["入库行数","发布分区","发出请求"], units = ["行","个","次"];
let data, all=[], showing=[], group=-1, index=0, span=30, metric=0, selected="", busy=false;
const PER=10;
function renderSummary(){
 const s=data, a=all.find(x=>x.api===s.active), n=all.filter(checked).length, good=s.state==="下载中";
 $("sub").textContent=s.groups.length+" 个大类　·　"+all.length+" 个接口　·　"+n+" 项已查完或已覆盖";
 $("mode").textContent=s.mode?"顺序回填 · 高速模式":"顺序回填";
 $("jump").disabled=!a;
 $("active").innerHTML='<div class="flex overline"><span>当前任务　<b>'+(a?String(a.index).padStart(3,"0")+' / '+all.length:"—")+'</b></span><span class="led '+(good?"":"idle")+'">'+esc(s.state)+'</span></div>'+
 (a?'<div><div class="name">'+esc(a.title)+'</div><div class="code">'+esc(a.api)+'　/　'+esc(s.groups[a.group].name)+'</div></div>'+
 '<div><div class="progressInfo"><span class="percent">'+(a.goal?pct(a):fmt(a.count))+'</span><span>'+(a.goal?fmt(a.checked)+' / '+fmt(a.goal)+' '+a.unit:"已发布分区 · 目标待核")+'</span></div>'+
 (a.goal?track(a):"")+'<small>首末分区　'+date(a.start)+' 至 '+date(a.end)+'</small></div>'+
 '<div class="facts"><div><small>累计入库行数</small><b>'+fmt(a.rows)+'</b></div><div><small>下载线程</small><b>'+s.workers+'</b></div><div><small>最近检查</small><b>'+time(a.last).slice(-8)+'</b></div></div>':'<p>等待历史队列开始下一批</p>');
 const recent=s.series.at(-1);
 $("speeds").innerHTML=labels.map((label,i)=>'<button class="'+(metric===i?"sel":"")+'" data-metric="'+i+'" aria-pressed="'+(metric===i)+'">'+label+' / 分<b>'+fmt(recent[i])+'</b></button>').join("");
 $("resources").innerHTML=[["本机历史请求",fmt(s.used)+" / "+fmt(s.cap)],["当前档位",s.pace?s.pace+" 次/分":"—"],["外盘可用",s.disk==null?"离线":fmt(s.disk)+" GiB"],["内盘可用",fmt(s.local)+" GiB"],["日更待核",fmt(s.daily)],["历史待复核",all.filter(needsReview).length+" 项"]].map(([k,v])=>'<span>'+k+'<b class="'+(v==="离线"?"amber":"")+'">'+v+'</b></span>').join("");
 draw();
}
function draw(){
 if(!data)return;
 const arr=data.series.slice(-span).map(v=>v[metric]),w=Math.max(272,$("plot").clientWidth),height=$("plot").clientHeight,left=53,top=11,bottom=height-25,right=w-10;
 const max=Math.max(1,...arr),base=10**Math.floor(Math.log10(max)),cap=Math.max(3,Math.ceil(max/base*2)*base/2);
 const x=i=>left+(right-left)*i/(span-1), y=v=>bottom-(bottom-top)*v/cap;
 const pts=arr.map((v,i)=>x(i)+","+y(v)).join(" ");
 const stamp=i=>new Date(Date.parse(data.time)-(span-i-1)*60000).toLocaleTimeString("zh-CN",{timeZone:"Asia/Shanghai",hour12:false,hour:"2-digit",minute:"2-digit"});
 const svg=$("graph");svg.setAttribute("viewBox","0 0 "+w+" "+height);
 let str='<defs><linearGradient id="fill" x1="0" x2="0" y1="0" y2="1"><stop offset="0" stop-color="#18ae97" stop-opacity=".25"/><stop offset="1" stop-color="#18ae97" stop-opacity=".02"/></linearGradient></defs>';
 for(let i=0;i<=3;i++){
  const v=i*cap/3;
  str+='<line x1="'+left+'" x2="'+right+'" y1="'+y(v)+'" y2="'+y(v)+'" stroke="#e7edf1" stroke-dasharray="4 3"/><text fill="#75869a" font-size="11" x="'+(left-8)+'" text-anchor="end" y="'+(y(v)+4)+'">'+short(v)+'</text>';
 }
 const ticks=w<420?3:5;
 for(let i=0;i<ticks;i++){
  const j=Math.round((span-1)*i/(ticks-1));
  str+='<text fill="#75869a" font-size="11" text-anchor="'+(i===0?"start":i===ticks-1?"end":"middle")+'" x="'+x(j)+'" y="'+(height-4)+'">'+stamp(j)+'</text>';
 }
 svg.innerHTML=str+'<polygon fill="url(#fill)" points="'+left+','+bottom+' '+pts+' '+right+','+bottom+'"/><polyline fill="none" points="'+pts+'" stroke="#029981" stroke-width="2.4" stroke-linejoin="round"/><circle cx="'+right+'" cy="'+y(arr.at(-1))+'" r="4.2" fill="#029981" stroke="white" stroke-width="1.5"/>';
 svg.onpointermove=e=>{
  const i=Math.min(span-1,Math.max(0,Math.round((e.clientX-svg.getBoundingClientRect().left-left)/(right-left)*(span-1))));
  $("tip").textContent=stamp(i)+"　"+fmt(arr[i])+" "+units[metric]+"/分";
  $("tip").style.left=Math.max(0,Math.min(w-165,x(i)-72))+"px"; $("tip").hidden=false;
 };
 svg.onpointerleave=()=>$("tip").hidden=true;
}
function renderList(){
 const q=$("search").value.trim().toLowerCase(), status=$("status").value;
 const ok=x=>(!q||(x.title+" "+x.api).toLowerCase().includes(q))&&(status==="全部状态"||x.status===status||(status==="待复核"&&needsReview(x)));
 const nav=[{name:"全部接口"},...data.groups];
 $("nav").innerHTML=nav.map((g,j)=>{
  const list=all.filter(r=>(j===0||r.group===j-1)&&ok(r));
  return '<button data-cat="'+(j-1)+'" class="'+(group===j-1?"sel":"")+'"><span>'+(j?'<em>'+String(j).padStart(2,"0")+'</em>':"")+esc(g.name)+(j&&list.some(y=>y.status==="下载中")?"<i></i>":"")+'</span><span>'+list.length+'</span></button>';
 }).join("");
 showing=all.filter(x=>(group<0||x.group===group)&&ok(x));
 const pages=Math.max(1,Math.ceil(showing.length/PER));index=Math.max(0,Math.min(pages-1,index));
 $("tabname").textContent=nav[group+1].name;
 $("found").textContent=showing.length+" 项";
 $("table").innerHTML=showing.slice(index*PER,index*PER+PER).map(r=>
  '<tr data-api="'+r.api+'" class="'+(r.api===data.active?"current":"")+'"><td><button class="namebtn">'+esc(r.title)+'</button><small class="code">'+esc(r.api)+'</small></td><td>'+badge(r)+(r.errors?'<small class="amber">'+fmt(r.errors)+' 待核</small>':"")+'</td><td><div class="mini">'+
  (r.goal?'<strong>'+pct(r)+'</strong>'+track(r)+'<small>'+fmt(r.checked)+' / '+fmt(r.goal)+' '+r.unit+'</small>':fmt(r.count)+' 个分区<small>'+(r.legacy!=null?"原库补缺":"目标待核")+'</small>')+
  '</div></td><td class="num">'+fmt(r.rows)+'</td><td>'+date(r.start)+'<small>'+date(r.end)+'</small></td><td class="num">'+fmt(r.calls)+'</td><td class="arrow">›</td></tr>').join("")||'<tr><td colspan="7" class="empty">未找到匹配的接口</td></tr>';
 $("footnote").textContent="已发布 "+fmt(showing.reduce((n,r)=>n+r.rows,0))+" 行 · 点击接口查看详情";
 $("pagination").innerHTML='<button id="prev" '+(index===0?"disabled":"")+'>上一页</button> '+(index+1)+' / '+pages+' <button id="next" '+(index+1>=pages?"disabled":"")+'>下一页</button>';
}
function showDetail(){
 const r=all.find(x=>x.api===selected); if(!r)return;
 const fields=[["所属大类",data.groups[r.group].name],["核查进度",r.goal?fmt(r.checked)+" / "+fmt(r.goal)+" "+r.unit:"暂无可靠分母"],["已发布行数",fmt(r.rows)],["已发布分区",fmt(r.count)],["首末分区",date(r.start)+" 至 "+date(r.end)],["无事件分区",fmt(r.empty)],["异常或空返回",fmt(r.errors)],["当前请求量",r.calls+" 次/分"],["最近检查",time(r.last)]];
 if(r.error)fields.push(["待核原因",({empty:"接口返回空数据",permission:"权限不足",page_overlap:"分页数据重叠",invalid:"参数或业务错误",schema:"字段结构不符",deferred:"等待续传",duplicate:"重复记录",quarantine_count:"数量校验未通过"})[r.error]||r.error]);
 if(r.dates?.length)fields.push(["待核分区示例",r.dates.map(date).join("、")]);
 if(r.legacy!=null)fields.push(["原库另计",fmt(r.legacy)+" 行"]);
 if(r.page)fields.push(["文档单页上限",fmt(r.page)+" 行"]);
 $("content").innerHTML='<h2>'+esc(r.title)+'　'+badge(r)+'</h2><div class="code">'+esc(r.api)+'</div><dl>'+fields.map(([k,v])=>'<dt>'+k+'</dt><dd>'+esc(v)+'</dd>').join("")+'</dl><p>'+(r.since?'按来源起始日 '+date(r.since)+' 起算。':'')+'空响应和无事件单独统计。已发布分区的首末日期不能证明中间没有缺口。'+(r.doc?' <a target="_blank" rel="noreferrer" href="https://tushare.pro/document/2?doc_id='+r.doc+'">官方接口说明 ↗</a>':"")+'</p>';
 if(!$("detail").open)$("detail").showModal();
}
async function refresh(){
 if(busy)return; busy=true;
 try{
  const res=await fetch("/api/status",{cache:"no-store",signal:AbortSignal.timeout(12000)});
  if(!res.ok)throw Error();
  data=await res.json();
  all=data.groups.flatMap((g,i)=>g.items.map(x=>({...x,group:i})));
  $("sync").textContent="5 秒刷新 · "+time(data.time).slice(-8);$("sync").className="live";
  const age=(Date.parse(data.time)-Date.parse(data.last))/1000;
  const alert=data.retry?"下一次可重试时间 "+new Date(data.retry*1000).toLocaleString("zh-CN",{timeZone:"Asia/Shanghai"}):data.disk==null?"外盘不可用，请检查 My Passport。":data.running&&age>150?"任务超过 150 秒未写入新状态，请检查连接或分页任务。":"";
  $("warning").hidden=!alert;$("warning").textContent=alert;
  renderSummary();renderList();if(selected)showDetail();
 }catch{
  $("sync").textContent="连接中断";$("sync").className="";
  $("warning").hidden=false;$("warning").textContent="无法获取最新状态。保留上次数据，5 秒后自动重试。";
 }finally{busy=false}
}
$("refresh").onclick=refresh;
$("nav").onclick=e=>{const b=e.target.closest("[data-cat]");if(b){group=Number(b.dataset.cat);index=0;const pos=$("nav").scrollLeft;renderList();$("nav").scrollLeft=pos}};
$("table").onclick=e=>{const tr=e.target.closest("tr[data-api]");if(tr){selected=tr.dataset.api;showDetail()}};
$("detail").onclose=()=>selected="";$("close").onclick=()=>$("detail").close();
$("pagination").onclick=e=>{if(e.target.id==="prev"||e.target.id==="next"){index+=e.target.id==="prev"?-1:1;renderList()}};
$("search").oninput=()=>{if(!data)return;group=-1;index=0;renderList()};
$("status").onchange=()=>{if(!data)return;index=0;renderList()};
$("span").onclick=e=>{const b=e.target.closest("button");if(b){span=+b.dataset.span;for(const c of $("span").children)c.classList.toggle("sel",c===b);draw()}};
$("speeds").onclick=e=>{const b=e.target.closest("button");if(b){metric=+b.dataset.metric;renderSummary()}};
$("jump").onclick=()=>{if(!data)return;const a=all.find(x=>x.api===data.active);if(!a)return;group=a.group;index=Math.floor(data.groups[group].items.findIndex(x=>x.api===a.api)/PER);$("status").selectedIndex=0;$("search").value="";renderList();document.querySelector("tr.current")?.scrollIntoView({block:"center",behavior:"smooth"})};
$("csv").onclick=()=>{
 const rows=[["大类","接口","名称","状态","已查分区","目标分区","单位","已发布分区","入库行数","首分区","末分区","请求/分","异常或空返回","文档上限","更新时间"],...showing.map(r=>[data.groups[r.group].name,r.api,r.title,r.status,r.goal?r.checked:"",r.goal||"",r.unit,r.count,r.rows,r.start,r.end,r.calls,r.errors,r.page,time(r.last)])];
 const url=URL.createObjectURL(new Blob(["\ufeff"+rows.map(row=>row.map(c=>'"'+String(c??"").replaceAll('"','""')+'"').join(",")).join("\r\n")],{type:"text/csv;charset=utf-8"}));
 const a=document.createElement("a");a.href=url;a.download="Tushare历史下载_"+data.time.slice(0,10)+".csv";a.click();setTimeout(()=>URL.revokeObjectURL(url),1000);
};
window.addEventListener("resize",draw);refresh();setInterval(refresh,5000);
