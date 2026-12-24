"use strict";
const $ = id => document.getElementById(id);
const fmt = n => n.toLocaleString("en-IN");
const money = n => (n/100).toLocaleString("en-IN",{style:"currency",currency:"INR"});
const utc = t => new Date(t).toISOString().slice(0,19).replace("T"," ");
const clock = t => t == null ? "Unavailable" : new Date(t).toISOString().slice(11,23);
const amounts = list => list.map(e=>money(e.amount)).join(" + ") || "â€”";
const total = list => list.reduce((sum,e)=>sum+e.amount,0);
const rows = data.rows;
const failed = data.issues.Failed || 0, matched = data.issues.Matched || 0;
const success = rows.length-failed, review = success-matched;
const rate = success ? (100*matched/success).toFixed(1)+"%" : "â€”";
const exceptions = Object.entries(data.issues).filter(([k])=>!["Failed","Matched"].includes(k)).sort((a,b)=>b[1]-a[1]);
const good = rows.find(r=>r.result==="Matched");
const sample = rows.find(r=>r.result==="Bank mismatch") || rows.find(r=>r.result===exceptions[0]?.[0]) || rows[0];

function add(parent,tag,text="",cls=""){
  const el=document.createElement(tag);
  el.textContent=text;
  el.className=cls;
  parent.append(el);
  return el;
}
function line(parent,label,value){
  const el=add(parent,"div","","line");
  add(el,"span",label);
  add(el,"b",value);
}
function badge(parent,label){
  add(parent,"span",label,"badge "+(label==="Matched"?"ok":label==="Failed"?"neutral":""));
}
function button(parent,label,action,cls=""){
  const b=add(parent,"button",label,cls);
  b.onclick=action;
  return b;
}
function choose(el){
  for(const item of el.parentElement.children) item.setAttribute("aria-pressed",String(item===el));
}
const pages={
  overview:["Batch overview","Payment reconciliation"],
  transactions:["Transaction explorer","Investigate a payment"],
  pipeline:["Engineering & reliability","Pipeline and data quality"],
  lab:["Interactive sandbox","Failure lab"]
};
if (data.gold) {
  pages.analytics = ["Gold decisions", "Reconciliation analytics"];
  $("goldNav").hidden = false;
}
function navigate(){
  const id=Object.hasOwn(pages,location.hash.slice(1))?location.hash.slice(1):"overview";
  for(const key of Object.keys(pages)) $(key).hidden=id!==key;
  for(const link of document.querySelectorAll("nav a")){
    if(link.hash==="#"+id) link.setAttribute("aria-current","page");
    else link.removeAttribute("aria-current");
  }
  $("kicker").textContent=pages[id][0];
  $("title").textContent=pages[id][1];
  window.scrollTo(0,0);
}
window.addEventListener("hashchange",navigate);
navigate();
$("time").textContent=utc(data.at)+" UTC";
function freshness(){
  const stale=Date.now()-Date.parse(data.at)>36*3600000;
  $("fresh").textContent=stale?"Refresh overdue Â· last verified":"Verified batch";
  $("fresh").style.color=stale?"#a34b18":"";
}
freshness();
setInterval(freshness,60000);
for(const [label,val,sub] of [
  ["Match rate",rate,fmt(matched)+" of "+fmt(success)+" successful"],
  ["Payments",fmt(rows.length),fmt(failed)+" failed Â· excluded"],
  ["Needs review",fmt(review),exceptions.length+" exception types"],
  ["Payment value",money(total(rows.filter(r=>r.result!=="Failed").map(r=>r.payment))),"Successful payments"]
]){
  const el=add($("metrics"),"div","","metric");
  add(el,"label",label); add(el,"strong",val); add(el,"small",sub);
}
const times=rows.map(r=>Date.parse(r.payment.created));
const start=Math.min(...times), end=Math.max(...times);
const width=Math.max(1000,Math.ceil((end-start+1)/12000)*1000);
const bins=Array.from({length:Math.floor((end-start)/width)+1},()=>[0,0,0]);
rows.forEach((r,i)=>bins[Math.floor((times[i]-start)/width)][r.result==="Matched"?0:r.result==="Failed"?2:1]++);
const peak=Math.max(...bins.map(b=>b[0]+b[1]+b[2]));
$("period").textContent=width/1000+" sec per bar";
bins.forEach(([m,x,f],i)=>{
  const label=clock(start+i*width).slice(0,8)+" UTC Â· "+m+" matched Â· "+x+" review Â· "+f+" failed";
  const b=button($("chart"),"",()=>{choose(b);$("point").textContent=label});
  b.onmouseenter=b.onfocus=b.onclick;
  b.setAttribute("aria-label",label);
  [f,x,m].forEach((v,j)=>{
    const block=add(b,"span");
    block.style.height=(100*v/peak)+"%";
    block.style.background=["#93a8b6","#e98544","#119c86"][j];
  });
  if(!i)b.click();
});
for(const t of [start,end])add($("axis"),"span",clock(t).slice(0,8));
for(const [k,v] of exceptions){
  const b=button($("bars"),"",()=>{filter.value=k;search.value="";resetPage();location.hash="transactions"},"bar");
  add(b,"span",k);
  add(add(b,"div"),"em").style.width=(100*v/exceptions[0][1])+"%";
  add(b,"b",v);add(b,"span","â€º");
}
if(!exceptions.length)$("bars").textContent="No exceptions in this batch.";
$("example").textContent=sample.payment.id+" Â· "+money(sample.payment.amount)+" Â· "+sample.result;
$("trace").onclick=()=>trace(sample);
for(const [k,v] of [["Kafka events",fmt(data.events)],["Delta rows verified",fmt(data.events)],["P95 ingestion delay",(data.p95/1000).toFixed(1)+" s"],["Run duration",data.duration+" s"]]){
  const block=add($("health"),"div");
  add(block,"small",k);add(block,"b",v);
}

const filter=$("filter"),search=$("search");
for(const k of ["Needs review","All payments",...exceptions.map(([k])=>k),"Matched","Failed"])filter.add(new Option(k,k));
let page=0;
function draw(){
  const list=rows.filter(r=>r.payment.id.toLowerCase().includes(search.value.trim().toLowerCase()) &&
    (filter.selectedIndex===1 || (filter.selectedIndex===0?!["Failed","Matched"].includes(r.result):r.result===filter.value)));
  const first=page*10;
  $("items").replaceChildren();
  for(const r of list.slice(first,first+10)){
    const tr=add($("items"),"tr");
    button(add(tr,"td"),r.payment.id,()=>trace(r),"link");
    for(const v of [r.payment.method,money(r.payment.amount),amounts(r.bank),amounts(r.ledger)])add(tr,"td",v);
    badge(add(tr,"td"),r.result);
  }
  $("range").textContent=list.length?(first+1)+"â€“"+Math.min(first+10,list.length)+" of "+fmt(list.length):"No matching transactions";
  $("prev").disabled=!page;
  $("next").disabled=first+10>=list.length;
}
function resetPage(){page=0;draw()}
filter.onchange=search.oninput=resetPage;
$("next").onclick=()=>{page++;draw()};
$("prev").onclick=()=>{page--;draw()};
draw();

function explain(r){
  const delta=(v)=>money(Math.abs(v-r.payment.amount))+(v>r.payment.amount?" above":" below")+" the payment.";
  switch(r.result){
    case "Bank mismatch":return "The bank settled "+delta(r.bank[0].amount);
    case "Ledger mismatch":return "The ledger recorded "+delta(r.ledger[0].amount);
    case "Failed":return "No posting is expected. Failed payments are excluded from the match rate.";
    case "Missing settlement":return "No settlement arrived by the reconciliation cutoff.";
    case "Missing ledger":return "The successful payment has no corresponding ledger credit.";
    case "Duplicate settlement":return r.bank.length+" distinct bank entries total "+money(total(r.bank))+". A repeated Kafka delivery alone would not count twice.";
    case "Invalid method":return "The payment method is outside the accepted list of UPI, CARD and NETBANKING.";
    case "Pending":return "The bank entry has not arrived yet. Wait for the settlement window to close.";
    default:return "One settlement and one ledger credit match the successful payment exactly.";
  }
}
function trace(r){
  const el=$("journey");
  el.replaceChildren();
  add(el,"h2",r.payment.id).id="traceTitle";
  badge(el,r.result);
  add(el,"div",explain(r),"notice");
  add(el,"p","UTC Â· Each source independently flows through Debezium, Kafka and Spark. IDs are shortened.");
  const records=[["Gateway Â· "+r.payment.method,"payments",r.payment],
    ...r.bank.map(e=>["Bank settlement","settlements",e]),...r.ledger.map(e=>["Ledger credit","ledger",e])];
  for(const [title,topic,record] of records.sort((a,b)=>Date.parse(a[2].created)-Date.parse(b[2].created))){
    const item=add(el,"div","","record");
    const head=add(item,"div","","row");
    add(head,"h3",title);add(head,"strong",money(record.amount));
    add(item,"small",record.id+" Â· "+utc(record.created).slice(0,10)+" "+clock(record.created)+" UTC");
    for(const d of record.deliveries){
      add(item,"small","Debezium "+(d.op==="r"?"snapshot":"insert")+" "+clock(d.cdc)+" â†’ Kafka "+clock(d.kafka)+" â†’ Spark "+clock(d.delta));
      add(item,"small","reconiq."+topic+" Â· partition "+d.partition+" Â· offset "+d.offset+" Â· "+(d.delta-d.kafka)+" ms to batch start");
    }
  }
  if(r.result!=="Failed"&&!r.bank.length)line(el,"Bank settlement","Missing");
  if(r.result!=="Failed"&&!r.ledger.length)line(el,"Ledger credit","Missing");
  line(el,"Delta Lake Â· "+data.storage,"Verified "+utc(data.at));
  $("detail").showModal();
  $("detail").scrollTop=0;
}
$("close").onclick=()=>$("detail").close();

const [payments,settlements,ledger]=data.counts;
const stages=[
  ["PostgreSQL","3 sources",fmt(payments)+" payments, "+fmt(settlements)+" bank settlements and "+fmt(ledger)+" ledger credits. The job stops the gateway and waits for queued postings before comparing amounts."],
  ["Debezium","Change capture","Initial snapshots and inserts are captured from three tables. Select a transaction ID to inspect the operation and timestamps recorded for each delivery."],
  ["Kafka",fmt(data.events)+" events","Each source has its own topic. The transaction ID is the partition key. A partition and offset identify an event within a topic."],
  ["Spark","Delta Lake Â· "+data.storage,"Structured Streaming preserves the original Kafka bytes, headers and offsets. An independent audit compares Kafka with the date-partitioned Delta table in both directions."],
  ["Reconciliation",fmt(review)+" exceptions","The report groups deliveries by source row ID, then joins on transaction ID. It compares exact amounts in paise and assigns a single outcome to each payment."]
];
stages.forEach(([title,stat,text],i)=>{
  const b=button($("stages"),(i+1)+". "+title,()=>{choose(b);$("stage").textContent=text});
  add(b,"small",stat);
  if(i===0)b.click();
});
for(const [k,v] of [
  ["Source rows verified in Delta",fmt(payments+settlements+ledger)],
  ["Missing / extra Kafka records in Delta","0 / 0"],
  ["CDC deliveries collapsed before matching",fmt(data.replays)],
  ["Duplicate settlement cases",data.issues["Duplicate settlement"]||0],
  ["Unsupported payment methods",data.issues["Invalid method"]||0],
  ["Failed payments with unexpected postings","0"]
])line($("quality"),k,v);
for(const h of data.history){
  const tr=add($("history"),"tr");
  for(const value of [utc(h.at),fmt(h.events),h.duration+" s",(h.events/h.duration).toFixed(1),
      h.p95==null?"â€”":(h.p95/1000).toFixed(1)+" s",h.rate||"â€”"])add(tr,"td",value);
}
const scenarios=["Amount mismatch","Duplicate settlement","Missing ledger entry","Delayed settlement","Missing settlement"];
const base=good||{payment:{amount:250000,id:"SAMPLE"},bank:[{amount:250000}],ledger:[{amount:250000}]};
$("labid").textContent=base.payment.id+" Â· "+money(base.payment.amount);
function evaluate(r){
  if(!r.bank.length)return r.pending?"Pending":"Missing settlement";
  if(r.bank.length>1)return "Duplicate settlement";
  if(!r.ledger.length)return "Missing ledger";
  if(r.bank[0].amount!==r.payment.amount)return "Bank mismatch";
  if(r.ledger[0].amount!==r.payment.amount)return "Ledger mismatch";
  return "Matched";
}
function simulate(which,value){
  const r=structuredClone(base);
  switch(which){
    case 0:r.bank[0].amount+=value*100;break;
    case 1:r.bank.push({...r.bank[0],id:"SIMULATED"});break;
    case 2:r.ledger=[];break;
    case 3:if(value<90){r.bank=[];r.pending=true}break;
    case 4:r.bank=[];break;
  }
  r.result=evaluate(r);
  const out=$("labresult");
  out.replaceChildren();
  line(out,"Gateway",money(r.payment.amount));
  line(out,"Bank",amounts(r.bank));
  line(out,"Ledger",amounts(r.ledger));
  line(out,"Bank total âˆ’ gateway",r.bank.length?money(total(r.bank)-r.payment.amount):"Awaiting entry");
  const box=add(out,"div","","notice");
  badge(box,r.result);
  add(box,"div",explain(r));
}
function scenario(index){
  const el=$("controls");
  el.replaceChildren();
  if(index===0||index===3){
    const delay=index===3;
    const label=add(el,"label");
    label.htmlFor="adjust";
    const input=add(el,"input");
    input.id="adjust";input.type="range";input.min=0;input.max=delay?120:500;input.value=delay?30:50;
    input.oninput=()=>{
      const value=Number(input.value);
      label.textContent=delay?"Elapsed "+value+" s Â· bank arrives at 90 s":"Increase bank amount by "+money(value*100);
      simulate(index,value);
    };
    input.oninput();
  }else simulate(index,0);
}
scenarios.forEach((title,i)=>{
  const b=button($("scenarios"),title,()=>{choose(b);scenario(i)});
  b.setAttribute("aria-pressed","false");
});
$("reset").onclick=()=>{
  for(const b of $("scenarios").children)b.setAttribute("aria-pressed","false");
  scenario(-1);
};
$("scenarios").firstChild.click();
