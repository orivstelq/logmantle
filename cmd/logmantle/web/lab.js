import {element, table} from "./replay.js";

const actions = {
  append: "Append event", lost: "Discard reply", retry: "Reconcile and retry",
  kill: "Kill voter", restart: "Restart voter", partition: "Isolate voter",
  delay: "Delay 75 ms", heal: "Heal all links", compact: "Append 9 and compact",
  retain: "Keep last 2"
};
const outcomes = new Set(["ready","stopped","started","configured","unknown","unavailable","committed","duplicate","reply-discarded","first-readable"]);
const uint = n => Number.isSafeInteger(n) && n>=0;
const keys = (o,fields) => o && Object.keys(o).sort().join(",") === fields;
export function validate(log) {
  if (!keys(log,"events,mode,seed,version")||log.version!==1||log.mode!=="disposable"||log.seed!==42||
      !Array.isArray(log.events)||!log.events.length||log.events.length>128) throw Error();
  let last=0,clock=0;
  for (const e of log.events) {
    if (!keys(e,"action,elapsed_ms,offset,order,outcome,voter")||
        !(e.action==="start" || (typeof e.action==="string" && Object.hasOwn(actions,e.action)))||
        !outcomes.has(e.outcome)||!uint(e.voter)||e.voter>3||!uint(e.offset)||
        !uint(e.order)||e.order<=last||!uint(e.elapsed_ms)||e.elapsed_ms<clock) throw Error();
    last=e.order;clock=e.elapsed_ms;
  }
  return log;
}

export function mount(root,api,refresh) {
  const controls=element("div"), target=element("select"), label=element("label","Voter "),
    output=element("p"), history=element("div"), save=element("button","Export JSON"),
    file=element("input"), pick=element("label","Review a saved timeline "), live=element("button","Return to live");
  let data;
  controls.className="faults";
  for (const id of [1,2,3])target.add(new Option(String(id),String(id)));
  target.value="3";label.append(target);controls.append(label);output.setAttribute("role","status");
  function render(log,recorded) {
    history.replaceChildren(element("h3",recorded?"Imported timeline · Recorded only":"Live evidence · Latest 128 actions"),
      table(["Order","Elapsed ms","Action","Voter","Observed outcome","Offset"],log.events.slice().reverse().map(e=>[e.order,e.elapsed_ms,actions[e.action]||"Start",e.voter||"Group",e.outcome,e.offset||"n/a"])));
    live.hidden=!recorded;
    controls.inert=recorded;
    save.disabled=recorded;
  }
  async function run(action){
    const arg=["kill","restart","partition","delay"].includes(action)?target.value:"";
    if(["kill","retain"].includes(action)&&!confirm(action==="kill"?"Kill disposable voter "+arg+"? Its disk will be kept.":"Expire all but two lab events? This cannot be undone."))return;
    controls.inert=true;file.disabled=true;
    output.textContent="Waiting for the lab…";
    try{
      data=validate(await api("lab/fault/"+action,arg));render(data,false);
      const e=data.events.at(-1);
      output.textContent=e.outcome+(e.offset?" · Offset "+e.offset:"")+
        (["unavailable","unknown"].includes(e.outcome)?" · Restore quorum and check the receipt before retrying.":"");
    }catch(e){output.textContent="Action outcome unavailable. Refresh the cluster before retrying."}
    finally{controls.inert=false;file.disabled=false;refresh()}
  }
  for(const [key,title] of Object.entries(actions)){
    const b=element("button",title);b.className=key;b.onclick=()=>run(key);controls.append(b);
  }
  save.onclick=()=>{
    if(!data)return;
    const url=URL.createObjectURL(new Blob([JSON.stringify(data)],{type:"application/json"}));
    const a=element("a");a.href=url;a.download="logmantle-lab-v1.json";a.click();
    setTimeout(()=>URL.revokeObjectURL(url),2000);
  };
  file.type="file";file.accept=".json";pick.append(file);
  file.onchange=async()=>{
    const f=file.files[0];if(!f)return;
    try{
      if(f.size>65536)throw Error();
      render(validate(JSON.parse(await f.text())),true);
      output.textContent="Reviewing a local recording. Controls are paused.";
    }catch{output.textContent="Invalid or oversized lab recording."}
    file.value="";
  };
  live.onclick=()=>run("history");
  root.append(element("h2","Run an incident"),element("p","Only disposable voters are affected. Network controls replace prior link settings. Kill a follower, compact, then restart it to inspect catch-up. Discard reply hides a committed response from the caller."),controls,output,history,save,pick,live);
  run("history");
}
