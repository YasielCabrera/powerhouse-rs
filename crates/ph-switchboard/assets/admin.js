"use strict";
// Render only text nodes from the host. No credentials enter URLs or storage.
const $ = id => document.getElementById(id);
const sections = {overview:"Reactor overview",channels:"Sync channels",processors:"Processors & jobs",catalog:"Models & packages"};
const count = n => Number(n).toLocaleString();
const quantity = (n,one,plural=one+"s") => count(n)+" "+(n===1?one:plural);
const element = (tag,text,cls) => {
  const el=document.createElement(tag);
  if(text!=null)el.textContent=text;
  if(cls)el.className=cls;
  return el;
};
const tag=(text,level="")=>element("span",text,"badge "+level);
function item(primary,secondary){
  const el=element("div",primary);
  if(secondary)el.append(element("small",secondary,"mono"));
  return el;
}
function panel(title,content){
  const el=element("section",null,"panel");
  const row=element("div",null,"row");
  row.append(element("h2",title));
  el.append(row,content);
  return el;
}
function empty(title,detail){
  const el=element("div",null,"empty");
  el.append(element("b",title),element("p",detail));
  return el;
}
function table(labels,rows,numerics=[]){
  const div=element("div",null,"scroll"), t=element("table");
  const head=t.createTHead().insertRow();
  for (const [i,name] of labels.entries()) {
    const th=element("th",name,numerics.includes(i)?"number":"");
    th.scope="col";
    head.append(th);
  }
  const body=t.createTBody();
  for(const values of rows){
    const tr=body.insertRow();
    values.forEach((value,i)=>{
      const td=tr.insertCell();
      td.dataset.label=labels[i];
      if(numerics.includes(i))td.className="number";
      td.append(value instanceof Node?value:typeof value==="number"?count(value):value??"—");
    });
  }
  div.append(t);
  return div;
}

let data,token="",paused=false,active="overview",running=false,revision=0;
const includes=(...values)=>values.join(" ").toLowerCase().includes($("search").value.trim().toLowerCase());
const issue=c=>!!c.notice||c.holds+c.deadLetters+c.pending>0;
function channelStatus(c){
  if(c.notice)return tag("Older copy","warn");
  if(c.deadLetters)return tag("Rejected","warn");
  if(c.holds)return tag("Held","warn");
  if(c.pending)return tag("Pending","off");
  return tag("Caught up");
}
function channelTable(cs,small){
  if(!cs.length)return empty(data.channels.length?"No matching channels":"No channels connected",data.channels.length?"Adjust the search or clear the attention filter.":"Connect a drive from a client or configure a peer on this Switchboard. Its progress will appear here.");
  if(small)return table(["Channel","Role","Pending","Status"],cs.map(c=>[c.name||c.id,c.role,c.pending,channelStatus(c)]),[2]);
  return table(["Channel","Role","Processed","Acknowledged","Pending","Held","Rejected","Status"],cs.map(c=>[
    item(c.name||c.id,(c.name!==c.id?c.id+" · ":"")+c.collectionId),c.role,c.progress.processed,c.progress.acknowledged,c.pending,c.holds,c.deadLetters,channelStatus(c)
  ]),[2,3,4,5,6]);
}
function processorTable(ps){
  if(!ps.length)return empty(data.processors.length?"No matching processors":"No processors registered",data.processors.length?"Adjust the current filters.":"A running processor reports its checkpoint and distance from the latest committed operation.");
  return table(["Processor","Checkpoint","Behind","Status"],ps.map(p=>[p.name,p.ordinal,p.lag,p.lag?tag("Catching up","warn"):tag("Current")]),[1,2]);
}
function number(label,n,detail){
  const el=element("div",null,"metric");
  el.append(element("span",label),element("strong",count(n)),element("small",detail));
  return el;
}
const time=ms=>new Date(ms).toLocaleString();
function uptime(seconds){
  const total=Math.floor(seconds/60);
  if(!total)return seconds+"s";
  return (total>=60?Math.floor(total/60)+"h ":"")+total%60+"m";
}
function overview(){
  const {platform:p,workers,channels,channelTotals:all,processors,head,subgraphs}=data;
  const max=Math.max(0,...processors.map(p=>p.lag));
  const sorted=[...channels].sort((a,b)=>Number(issue(b))-Number(issue(a)));
  $("summary").replaceChildren(
    number("Log position",head,"Latest committed ordinal"),
    number("Sync channels",all.channels,quantity(all.pending,"outgoing row")+" pending"),
    number("Processor lag",max,quantity(processors.length,"registered processor")),
    number("Protocol holds",all.holds,quantity(all.deadLetters,"rejected batch","rejected batches")+(all.notices?", "+quantity(all.notices,"older copy","older copies"):""))
  );
  $("small-channels").replaceChildren(channelTable(sorted.slice(0,5),true));
  $("small-processors").replaceChildren(processorTable([...processors].sort((a,b)=>b.lag-a.lag).slice(0,5)));
  $("version").textContent="v"+p.version;
  const details=[["Storage",p.storage],["Access policy",String(data.policy).toLowerCase().replaceAll("_"," ")],["Uptime",uptime(data.uptime)],["Workers running",Object.values(workers).filter(w=>w.running).length+" of "+Object.keys(workers).length],["HTTP requests",count(data.requests)],["Server errors",count(data.errors)]];
  $("details").replaceChildren(...details.flatMap(([name,value])=>[element("dt",name),element("dd",value)]));
  $("graph-count").textContent=subgraphs.length+" mounted";
  $("graphs").replaceChildren(...subgraphs.map(name=>{
    const link=element("a");
    link.href="explorer/"+encodeURIComponent(name);
    link.target="_blank";
    link.rel="noopener noreferrer";
    link.title="Explore "+name+" in GraphiQL";
    link.append(element("span",name),element("span","↗"));
    return link;
  }));
}
function channels(){
  const filtered=data.channels.filter(c=>includes(c.name,c.id,c.collectionId,c.role,...c.blocked.map(b=>b.documentId),...c.failures.map(f=>f.documentId))&&(!$("issues").checked||issue(c)));
  const blocked=filtered.flatMap(c=>c.blocked.map(h=>[c.id,item(h.documentId,h.branch),h.reason.protocol,h.reason.version,h.reason.peerSupports.join(", ")||"None"]));
  const failed=filtered.flatMap(c=>c.failures.map(f=>[c.id,item(f.documentId,f.branch),f.kind,f.count]));
  const transfers=data.transfers.filter(t=>includes(t.remoteName,t.documentId,t.hash,t.fileName||"",t.reason)).map(t=>[
    t.remoteName,item(t.documentId),item(t.fileName||"Unknown name",t.hash),t.reason,item(time(t.failedAtUtcMs),quantity(t.attempts,t.direction+" attempt")),time(t.nextAttemptUtcMs)
  ]);
  $("channels").replaceChildren(panel("Delivery progress",channelTable(filtered,false)),
    panel("Protocol holds",blocked.length?table(["Channel","Document","Protocol","Required","Peer supports"],blocked,[3,4]):empty("No holds in this view","A peer that cannot read an operation version must upgrade before delivery resumes.")),
    panel("Rejected batches",failed.length?table(["Channel","Document","Reason","Operations"],failed,[3]):empty("No rejected batches in this view","Rejected batches appear here with a document ID and error category.")),
    panel("Failed file transfers",transfers.length?table(["Channel","Document","File","Reason","Failed at","Next attempt"],transfers):empty("No failed transfers in this view","A file that cannot move to or from a peer appears here. The server tries it again by itself.")));
}
function processors(){
  const selected=data.processors.filter(p=>includes(p.name)&&(!$("issues").checked||p.lag>0));
  const rows=Object.entries(data.workers).filter(([name,w])=>includes(name)&&(!$("issues").checked||w.failures||!w.running)).map(([name,w])=>[
    name,w.attempts,w.failures,w.lastFailure||"—",w.running?tag("Running"):w.failures?tag("Retrying","warn"):tag("Stopped","off")
  ]);
  $("processors").replaceChildren(panel("Projection progress",processorTable(selected)),panel("Background jobs",rows.length?table(["Task","Starts","Failures","Last failure","Status"],rows,[1,2]):empty("No matching jobs","Background jobs include scheduled tasks and remote sync.")));
}
function catalog(){
  const models=data.platform.models.filter(m=>includes(m.name,m.id)).map(m=>[item(m.name,m.id),m.version,m.operations,tag("Registered")]);
  const pkgs=data.platform.packages.filter(p=>includes(p.name,...p.extensions,...p.models.map(m=>m.id))).map(p=>[
    p.name,p.models.map(m=>m.id+" v"+m.version).join(", ")||"—",p.extensions.join(", ")||"—",p.artifacts,tag("Verified")
  ]);
  $("catalog").replaceChildren(
    panel("Document models",models.length?table(["Model","Version","Actions","Status"],models,[1,2]):empty("No models match","Search by document type or display name.")),
    panel("Approved packages",pkgs.length?table(["Package","Models","Extensions","Artifacts","Status"],pkgs,[3]):empty(data.platform.packages.length?"No packages match":"No external packages","Built-in models are registered directly by the host.")));
}
function render(){
  if(!data)return;
  $("title").textContent=sections[active];
  $("description").textContent=({overview:data.platform.name+" · "+data.platform.models.length+" model versions across "+data.subgraphs.length+" subgraphs",channels:(data.channelTotals.channels>data.channels.length?"The "+data.channels.length+" channels with the most problems, of "+count(data.channelTotals.channels)+". ":"Channel positions and delivery problems. ")+"At most 100 items per category are shown for each channel.",processors:"Projection checkpoints and supervised jobs on this host.",catalog:"Registered code-first models and approved package contents."})[active];
  $("status").textContent=paused?"Paused":"Live";
  $("status").className="badge"+(paused?" off":"");
  $("clock").textContent="Updated "+new Date(data.observedAt*1000).toLocaleTimeString();
  $("footer").textContent=paused?"Polling paused":"Updates every 5 seconds";
  for(const id of Object.keys(sections))$(id).hidden=id!==active;
  $("search-bar").hidden=active==="overview";
  $("issues-filter").hidden=active==="catalog";
  document.querySelectorAll("nav a").forEach(link=>{
    if(link.hash==="#"+active)link.setAttribute("aria-current","page");
    else link.removeAttribute("aria-current");
  });
  ({overview,channels,processors,catalog})[active]();
}
function navigate(){
  const tab=location.hash.slice(1);
  active=Object.hasOwn(sections,tab)?tab:"overview";
  $("search").value="";
  $("issues").checked=false;
  render();
}
function logout(message){
  revision++;token="";data=null;
  $("app").hidden=$("logout").hidden=true;
  for(const id of ["summary","small-channels","small-processors","graphs","details","channels","processors","catalog","description"])$(id).replaceChildren();
  $("login").hidden=false;
  $("message").textContent=message;
  $("token").value="";
  $("token").focus();
}
async function refresh(){
  if(running)return;
  running=true;
  const started=revision;
  $("refresh").disabled=true;
  try{
    const headers=token?{Authorization:token}:{};
    const response=await fetch("operations",{headers,redirect:"error",cache:"no-store",credentials:"omit",signal:AbortSignal.timeout(10000)});
    if(started!==revision)return;
    if([401,403].includes(response.status)){logout(token?"Access denied. Check the token and administrator permissions.":"");return}
    if(!response.ok)throw Error();
    const next=await response.json();
    if(started!==revision)return;
    data=next;
    $("app").hidden=false;
    $("login").hidden=true;
    $("logout").hidden=!token;
    $("message").textContent="";
    render();
  }catch{
    if(started===revision){
      $("message").textContent=data?"Connection interrupted. Showing the last successful reading.":"Could not reach Switchboard. Retrying shortly.";
      $("status").textContent="Offline";$("status").className="badge warn";
    }
  }finally{
    running=false;$("refresh").disabled=false;
    if(revision!==started && token)void refresh();
  }
}
$("pause").onclick=()=>{
  paused=!paused;
  $("pause").textContent=paused?"Resume":"Pause";
  $("pause").setAttribute("aria-pressed",String(paused));
  render();
  if(!paused)void refresh();
};
$("logout").onclick=()=>logout("");
$("refresh").onclick=refresh;
$("login").onsubmit=e=>{
  e.preventDefault();
  const value=$("token").value.trim();
  $("token").value="";
  if(!value)return;
  revision++;
  token=/^Bearer\s/i.test(value)?value:"Bearer "+value;
  void refresh();
};
$("search").oninput=render;
$("issues").onchange=render;
document.querySelector(".host").textContent=location.host;
window.addEventListener("hashchange",navigate);
window.addEventListener("pageshow",e=>{if(e.persisted){logout("");void refresh()}});
navigate();
void refresh();
setInterval(()=>{if(!paused&&!document.hidden&&$("login").hidden)void refresh()},5000);
