"use strict";
const $ = id => document.getElementById(id);
const fmt = n => n == null ? "—" : Number(n).toLocaleString("zh-CN");
const esc = s => String(s ?? "").replace(/[&<>"']/g,x=>({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[x]));
const date = d => !d?"—":d.replace(/^(\d{4})(\d{2})(\d{2})$/,"$1-$2-$3").replace(/^(\d{4})(\d{2})$/,"$1-$2");
const time = t => t ? t.substring(0,19).replace("T"," ") : "—";
const short = v => v>=10000 ? (v/10000).toFixed(1)+"万" : fmt(Math.round(v));
const needsReview = x => !x.localBars && (x.status === "待复核" || x.errors > (x.reviewedErrors || 0) || x.missingClasses?.length > 0);
const checked = x => ["已查完","已覆盖","下载结束"].includes(x.status);
const hasRange = r => r.start && r.end;
const dateRange = r => hasRange(r)?'<span class="range"><span>开始　'+esc(date(r.start))+'</span><span>结束　'+esc(date(r.end))+'</span></span>':r.snapshot?"快照":"—";
const rangeText = r => hasRange(r)?date(r.start)+" 至 "+date(r.end):r.snapshot?"快照无起止日":"暂无数据日期";
const pct = x => x.goal ? (x.checked*100/x.goal).toFixed(1)+"%" : "—";
const pagePct = p => p?(p.utilization*100).toFixed(1)+"%":"暂无样本";
const pageLabel = p => p?'<small title="近 15 分钟分页利用率">利用率 '+pagePct(p)+'</small>':"";
const track = x => '<div class="track"><span style="width:'+pct(x)+'"></span></div>';
const badge = x => '<span class="badge '+(checked(x)?"bDone":x.status==="下载中"?"bLive":["待复核","已复核有缺口","等待更新"].includes(x.status)?"bWarn":"")+'">'+esc(x.status)+'</span>';
const labels = ["入库行数","发布分区","发出请求"], units = ["行","个","次"];
let data, all=[], showing=[], group=-1, index=0, span=30, metric=0, selected="", busy=false;
const PER=10;
function renderLanes(s){
 const jobs=s.lanes.map(l=>all.find(r=>r.api===l.api)).filter(Boolean);
 const heading='<div class="flex overline"><span>并行任务　<b>'+jobs.length+' / '+s.parallel+'</b>　·　'+s.workers+' 线程</span><span class="led '+(jobs.length?"":"idle")+'">'+esc(s.state)+'</span></div>';
 if(!jobs.length)return heading+'<p>等待历史任务继续</p>';
 const dense=s.parallel>4;
 return heading+'<div class="laneGrid'+(dense?' dense':'')+'">'+jobs.map(a=>
  '<button class="lane" data-job="'+a.api+'" title="'+esc(a.title)+' · '+esc(a.api)+'"><span class="flex"><strong>'+esc(a.title)+'</strong><b>'+(a.startState==="probing"?'探测中':a.goal?pct(a):fmt(a.count)+' 个分区')+'</b></span>'+
  '<span class="flex"><span class="laneIdentity"><span class="code">'+esc(a.api)+'</span>'+pageLabel(a.paging15m)+'</span><small>'+fmt(a.calls)+' 次/分　'+fmt(a.rateRows)+' 行/分</small></span>'+
  (a.lastPage?'<span class="flex"><small title="最近一页返回行数 / 请求上限">上页 '+fmt(a.lastPage.rows)+' / '+fmt(a.lastPage.limit)+'</small><small>'+(a.batchCodes?fmt(a.batchCodes)+' 只/批':'offset '+fmt(a.lastPage.offset))+'</small></span>':'')+
  (a.goal?track(a):"")+'</button>').join("")+'</div>';
}
function renderSummary(){
 const s=data, a=all.find(x=>x.api===s.active), n=all.filter(checked).length, good=s.state==="下载中";
 const local=all.filter(r=>r.localBars).length, multi=s.parallel>1;
 $("sub").textContent=s.groups.length+" 个大类　·　"+(all.length-local)+" 项下载　·　"+n+" 项已结束　·　"+local+" 项日线合成";
 $("mode").textContent=multi?"按大类并行回填":s.mode?"顺序回填 · 高速模式":"顺序回填";
 $("jump").textContent=multi?"查看并行任务 ↘":"定位当前接口 ↘";
 $("jump").disabled=!a||!good;
 $("active").classList.toggle("parallel",multi);
 $("active").innerHTML=multi?renderLanes(s):'<div class="flex overline"><span>当前任务　<b>'+(a?String(a.index).padStart(3,"0")+' / '+all.length:"—")+'</b></span><span class="led '+(good?"":"idle")+'">'+esc(s.state)+'</span></div>'+
 (a?'<div><div class="name">'+esc(a.title)+'</div><div class="code">'+esc(a.api)+'　/　'+esc(s.groups[a.group].name)+'</div></div>'+
 '<div><div class="progressInfo"><span class="percent">'+(a.goal?pct(a):fmt(a.count))+'</span><span>'+(a.goal?fmt(a.checked)+' / '+fmt(a.goal)+' '+a.unit:"已发布分区 · 目标待核")+'</span></div>'+
 (a.goal?track(a):"")+'<small>数据范围　'+esc(rangeText(a))+'</small></div>'+
 '<div class="facts"><div><small>累计入库行数</small><b>'+fmt(a.rows)+'</b></div><div><small>下载线程</small><b>'+s.workers+'</b></div><div><small>最近检查</small><b>'+time(a.last).slice(-8)+'</b></div></div>':'<p>等待历史队列开始下一批</p>');
 const check=s.preflight;
 $("presence").hidden=!check?.at;
 if(check?.at)$("presence").textContent="下载前核查　"+time(check.at)+"　·　原库 "+fmt(check.tables)+" 张表　·　已发布中转分区　内盘 "+fmt(check.internal)+"　/　My Passport "+fmt(check.external);
 if(s.stage?.enabled){
   $("presence").hidden=false;
   if(!check?.at)$("presence").textContent="";
   $("presence").textContent+=(check?.at?"　·　":"")+(s.stage.error?"暂存库异常":
     "内盘待归档 "+fmt(s.stage.pending)+" 个对象（"+(s.stage.bytes/1048576).toFixed(1)+" MiB）　·　已归档 "+fmt(s.stage.transferred)+" 个对象"+(s.stage.due?"　·　待批量转移":""));
 }
 const recent=s.series.at(-1);
 $("speeds").innerHTML=labels.map((label,i)=>'<button class="'+(metric===i?"sel":"")+'" data-metric="'+i+'" aria-pressed="'+(metric===i)+'">'+label+' / 分<b>'+fmt(recent[i])+'</b></button>').join("");
 $("resources").innerHTML=[["本机历史请求",fmt(s.used)+" / "+fmt(s.cap)],[multi?"共享上限":"当前档位",s.pace?s.pace+" 次/分":"—"],["近 15 分钟分页利用率",pagePct(s.paging15m)],["外盘可用",s.disk==null?"离线":fmt(s.disk)+" GiB"],["内盘可用",fmt(s.local)+" GiB"],["日更待核",fmt(s.daily)],["历史待复核",all.filter(needsReview).length+" 项"],["已复核有缺口",all.filter(x=>x.reviewStatus==="已复核有缺口").length+" 项"],["等待更新",all.filter(x=>x.reviewStatus==="等待更新").length+" 项"]].map(([k,v])=>'<span>'+k+'<b class="'+(v==="离线"?"amber":"")+'">'+v+'</b></span>').join("");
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
function progressCell(r){
 if(r.localBars)return "由日线计算";
 if(r.missingClasses?.length)return fmt(r.checked)+" / "+fmt(r.goal)+' 只已登记证券<small class="amber">主档缺 '+esc(r.missingClasses.join("、"))+'</small>';
 if(!r.goal)return fmt(r.count)+' 个分区<small>'+(r.legacy!=null?"原库补缺":"目标待核")+'</small>';
 const progress='<strong>'+pct(r)+'</strong>'+track(r)+'<small>'+fmt(r.checked)+' / '+fmt(r.goal)+' '+r.unit+'</small>';
 if(!checked(r)||!hasRange(r))return progress;
 return '<span class="rangeMobile">'+dateRange(r)+'</span><div class="rangeDesktop">'+(r.status==="下载结束"?"—":progress)+'</div>';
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
  '<tr data-api="'+r.api+'" class="'+(r.status==="下载中"?"current":"")+'"><td><button class="namebtn">'+esc(r.title)+'</button><small class="code">'+esc(r.api)+'</small></td><td>'+badge(r)+(r.errors&&!r.localBars?'<small class="amber">'+fmt(r.errors)+' 条异常，已核 '+fmt(r.reviewedErrors||0)+' 条</small>':"")+'</td><td><div class="mini">'+
  progressCell(r)+
  '</div></td><td class="num">'+fmt(r.rows)+'</td><td>'+dateRange(r)+'</td><td class="num">'+fmt(r.calls)+pageLabel(r.paging15m)+'</td><td class="arrow">›</td></tr>').join("")||'<tr><td colspan="7" class="empty">未找到匹配的接口</td></tr>';
 $("footnote").textContent="已发布 "+fmt(showing.reduce((n,r)=>n+r.rows,0))+" 行 · 点击接口查看详情";
 $("pagination").innerHTML='<button id="prev" '+(index===0?"disabled":"")+'>上一页</button> '+(index+1)+' / '+pages+' <button id="next" '+(index+1>=pages?"disabled":"")+'>下一页</button>';
}
function showDetail(){
 const r=all.find(x=>x.api===selected); if(!r)return;
 if(r.status==="下载结束"){
  $("content").innerHTML='<h2>'+esc(r.title)+'　'+badge(r)+'</h2><div class="code">'+esc(r.api)+'</div><dl><dt>数据开始日期</dt><dd>'+date(r.start)+'</dd><dt>数据结束日期</dt><dd>'+date(r.end)+'</dd></dl>';
  if(!$("detail").open)$("detail").showModal();
  return;
 }
 if(r.localBars){
  $("content").innerHTML='<h2>'+esc(r.title)+'　'+badge(r)+'</h2><div class="code">'+esc(r.api)+'</div><p>周月线由日线合成，已退出历史下载和增量请求。旧中转记录保留供查验，不计入回填进度。</p>';
  if(!$("detail").open)$("detail").showModal();
  return;
 }
 const fields=[["所属大类",data.groups[r.group].name],["核查进度",r.goal?fmt(r.checked)+" / "+fmt(r.goal)+" "+r.unit:"暂无可靠分母"],["已发布行数",fmt(r.rows)],["已发布分区",fmt(r.count)],["数据范围",rangeText(r)],["无事件分区",fmt(r.empty)],["异常或空返回",fmt(r.errors)],["当前请求量",r.calls+" 次/分"],["最近检查",time(r.last)]];
 if(r.variantStarts)fields.push(["首个有数据日",Object.entries(r.variantStarts).map(([v,t])=>(v?v+" ":"")+date(t)).join("、")]);
 if(r.superseded)fields.push(["旧请求",fmt(r.superseded)+" 次全市场请求已改为按代码查询，已有分代码数据入库。历史缺口仍按实际进度统计。"]);
 if(r.eqScope)fields.push(["美股普通股","按两批一致的源端代码排程。同码多家公司仍在原始主档中隔离，退市范围尚未证实。"]);
 if(r.missingClasses?.length)fields.push(["主档待补","美股主档缺少 "+r.missingClasses.join("、")+"。进度只统计已登记证券，无法确定全市场覆盖率。"]);
 const p=r.paging15m;
 fields.push(["分页 · 近15分钟",p?"利用率 "+pagePct(p):"暂无样本"]);
 if(r.batchCodes)fields.push(["当前批量",fmt(r.batchCodes)+" 只股票"]);
 if(r.lastPage)fields.push(["最近一页","limit "+fmt(r.lastPage.limit)+"　offset "+fmt(r.lastPage.offset)+"　返回 "+fmt(r.lastPage.rows)+" 行"]);
 if(p)fields.push(["返回 / 请求上限合计",fmt(p.rows)+" / "+fmt(p.limit)+" 行"],
  ["满页 / 总页",fmt(p.full)+" / "+fmt(p.pages)],
  ["空首页 / 空尾页",fmt(p.empty)+" / "+fmt(p.emptyTail)+" 页"],
  ["平均每次请求",fmt(Math.round(p.avgRows*10)/10)+" 行"]);
 if(r.reviewNote)fields.push(["已复核记录",r.reviewNote]);
 if(r.error)fields.push(["最近异常",({empty:"接口返回空数据",permission:"权限不足",page_overlap:"分页数据重叠",invalid:"参数或业务错误",schema:"字段结构不符",deferred:"等待续传",duplicate:"重复记录",security_backoff:"异常股票等待单独重试",quarantine_count:"数量校验未通过"})[r.error]||r.error]);
 if(r.dates?.length)fields.push(["异常分区示例",r.dates.map(date).join("、")]);
 if(r.internal!=null)fields.push(["启动前内盘 / 外盘",fmt(r.internal)+" / "+fmt(r.external)+" 个中转分区"]);
 if(r.originalKeys!=null)fields.push(["可复用的原库记录",fmt(r.originalKeys)+" 个代码与日期组合"]);
 if(r.legacy!=null)fields.push(["原库另计",fmt(r.legacy)+" 行"]);
 if(r.page)fields.push(["文档单页上限",fmt(r.page)+" 行"]);
 $("content").innerHTML='<h2>'+esc(r.title)+'　'+badge(r)+'</h2><div class="code">'+esc(r.api)+'</div><dl>'+fields.map(([k,v])=>'<dt>'+k+'</dt><dd>'+esc(v)+'</dd>').join("")+'</dl><p>'+(r.since?'目标从 '+esc(date(r.since))+' 起算。':'')+(r.snapshot?'快照不代表历史覆盖。':'数据起止不保证区间完整。')+(r.doc?' <a target="_blank" rel="noreferrer" href="https://tushare.pro/document/2?doc_id='+r.doc+'">官方接口说明 ↗</a>':"")+'</p>';
 if(!$("detail").open)$("detail").showModal();
}
async function refresh(){
 if(busy)return; busy=true;
 try{
  const status=()=>fetch("/api/status",{cache:"no-store",signal:AbortSignal.timeout(12000)});
  let res=await status();
  // A warm refresh may finish just after the two-second HTTP wait.
  if(res.status===202){
   await new Promise(resolve=>setTimeout(resolve,500));
   res=await status();
  }
  if(res.status===202){
   $("sync").textContent="正在汇总 · 5 秒刷新";
   $("warning").hidden=false;
   const live=await res.json();
   $("warning").textContent=data?"正在重新核对历史记录，暂时显示上次结果。":"正在核对历史记录，以下是近一分钟的请求和返回量。";
   if(!data && live.lanes){
    $("sync").textContent="实时请求 · "+time(live.time).slice(-8);
    $("sub").textContent=fmt(live.calls)+" 次请求　·　收到 "+fmt(live.received)+" 行　·　最近断点 "+time(live.last);
    $("active").classList.add("parallel");
    $("active").innerHTML='<div class="laneGrid dense">'+live.lanes.map(l=>
     '<div class="lane"><strong>'+esc(l.api)+'</strong><small>'+esc(l.group)+'　'+esc(date(l.day))+'</small><small>'+fmt(l.calls)+' 次　·　返回 '+fmt(l.received)+' 行</small></div>').join("")+'</div>';
   }
   return;
  }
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
$("active").onclick=e=>{const b=e.target.closest("[data-job]");if(b){selected=b.dataset.job;showDetail()}};
$("table").onclick=e=>{const tr=e.target.closest("tr[data-api]");if(tr){selected=tr.dataset.api;showDetail()}};
$("detail").onclose=()=>selected="";$("close").onclick=()=>$("detail").close();
$("pagination").onclick=e=>{if(e.target.id==="prev"||e.target.id==="next"){index+=e.target.id==="prev"?-1:1;renderList()}};
$("search").oninput=()=>{if(!data)return;group=-1;index=0;renderList()};
$("status").onchange=()=>{if(!data)return;index=0;renderList()};
$("span").onclick=e=>{const b=e.target.closest("button");if(b){span=+b.dataset.span;for(const c of $("span").children)c.classList.toggle("sel",c===b);draw()}};
$("speeds").onclick=e=>{const b=e.target.closest("button");if(b){metric=+b.dataset.metric;renderSummary()}};
$("jump").onclick=()=>{if(!data)return;const a=all.find(x=>x.api===data.active);if(!a)return;if(data.parallel>1){group=-1;index=0;$("status").value="下载中"}else{group=a.group;index=Math.floor(data.groups[group].items.findIndex(x=>x.api===a.api)/PER);$("status").selectedIndex=0}$("search").value="";renderList();document.querySelector("tr.current")?.scrollIntoView({block:"center",behavior:"smooth"})};
$("csv").onclick=()=>{
 const pageColumns=["返回行数","请求上限合计","满页数","总页数","首请求空页数","翻页空尾页数","每请求平均行数","分页利用率"];
 const pageValues=p=>p?[p.rows,p.limit,p.full,p.pages,p.empty,p.emptyTail,p.avgRows.toFixed(2),pagePct(p)]:pageColumns.map(()=>"");
 const rows=[["大类","接口","名称","状态","已查分区","目标分区","单位","已发布分区","入库行数","数据开始日期","数据结束日期","请求/分","异常分区","已复核分区","复核说明","文档上限","更新时间",...pageColumns.map(k=>"近15分钟"+k),"最近一页limit","最近一页offset","最近一页返回行数"],...showing.map(r=>[data.groups[r.group].name,r.api,r.title,r.status,r.goal?r.checked:"",r.goal||"",r.unit,r.count,r.rows,r.start,r.end,r.calls,r.errors,r.reviewedErrors||0,r.reviewNote||"",r.page,time(r.last),...pageValues(r.paging15m),r.lastPage?.limit??"",r.lastPage?.offset??"",r.lastPage?.rows??""])];
 const url=URL.createObjectURL(new Blob(["\ufeff"+rows.map(row=>row.map(c=>'"'+String(c??"").replaceAll('"','""')+'"').join(",")).join("\r\n")],{type:"text/csv;charset=utf-8"}));
 const a=document.createElement("a");a.href=url;a.download="Tushare历史下载_"+data.time.slice(0,10)+".csv";a.click();setTimeout(()=>URL.revokeObjectURL(url),1000);
};
window.addEventListener("resize",draw);refresh();setInterval(refresh,5000);
