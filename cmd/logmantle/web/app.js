import { replay, table, element } from "./replay.js";
const $ = (id) => document.getElementById(id),
  token = location.hash.slice(1);
history.replaceState(null, "", "/");
const mode = document.body.dataset.mode;
$("mode").textContent = {lab:"Live lab · Disposable voters", sample:"Live sample · Read only", "read-only":"Real cluster · Read only"}[mode];
let view = "cluster",
  serial = 0,
  busy = false,
  cache = [],
  starts = [],
  page;
const show = (message) => ($("notice").textContent = message);
async function api(path, body = "") {
  const response = await fetch("/" + path, {
    method: "POST",
    headers: { Authorization: "Bearer " + token },
    body,
    signal: AbortSignal.timeout(6500),
  });
  if (response.status === 410) {
    const {first, high}=await response.json();
    throw Error("Expired offset. Readable from "+first+" through "+high+". Recover the gap before advancing the checkpoint.");
  }
  if (!response.ok)
    throw Error(
      {
        403: "Open the private link file to authenticate.",
        416: "Offset beyond the committed stream.",
        429: "Busy. Try again.",
      }[response.status] || "Read unavailable. Check credentials and quorum.",
    );
  return response.json();
}
function draw() {
  const now = Date.now(),
    active = [],
    leaders = [];
  $("nodes").replaceChildren();
  for (let i = 0; i < 3; i++) {
    const row = cache[i],
      s = row?.Status,
      age = now - Date.parse(row?.Time),
      fresh = s && age >= 0 && age < 10000 && (s.Diagnostics?.TurnAgeMS ?? 0)<3000 && !row.failed;
    const when = s ? row.Time.slice(11, 19) : "–",
      tr = element("tr");
    const role = s?.IsLeader ? "Leader" : s?.Leader ? "Follower" : "Electing";
    if (fresh) {
      active.push(s);
      if (row.Ready) leaders.push(s);
    }
    const values = [
      i + 1,
      s ? (fresh ? role : role + " (last)") : "–",
      s?.Term ?? "–",
      fresh ? "Yes" : row?.failed ? "Unavailable" : "Stale",
      fresh ? (row.Ready ? "Yes" : row.ReadReady ? "Reads only" : "No") : "Unknown",
      s?.Commit ?? "–",
      s?.Applied ?? "–",
      s
        ? s.StorageBytes < 10486
          ? s.StorageBytes + " B"
          : (s.StorageBytes / 1048576).toFixed(2) + " MiB"
        : "–",
      when,
    ];
    values.forEach((v, index) => {
      const td = element("td", v);
      if (fresh && row.Ready && [1, 4].includes(index)) td.className = "ready";
      tr.append(td);
    });
    $("nodes").append(tr);
  }
  const l = leaders[0],
    consistent =
      leaders.length === 1 &&
      active.every((s) => s.Leader === l.ID && s.Term === l.Term);
  $("summary").textContent = consistent
    ? "Voter " + l.ID + " ready · Quorum confirmed"
    : leaders.length
      ? "Conflicting voter observations"
      : "No confirmed ready leader";
  drawLifecycle(active);
  $("progress").replaceChildren();
  if (consistent && l.Followers)
    $("progress").append(
      element("h2", "Replication reported by voter " + l.ID),
      table(
        ["Follower", "Matched index", "Behind (entries)"],
        l.Followers.map((f) => [f.ID, f.Match, f.Lag]),
      ),
    );
}
async function refresh() {
  if (busy || view !== "cluster" || document.hidden) return;
  busy = true;
  $("cluster").ariaBusy = "true";
  try {
    const data = await api("cluster");
    if (view !== "cluster") return;
    $("name").textContent = data.cluster;
    cache = data.nodes.map((v, i) =>
      v.Status ? v : { ...cache[i], failed: true },
    );
    draw();
    show("");
  } catch (e) {
    cache = cache.map((row) => ({ ...row, failed: true }));
    if (view === "cluster") {
      draw();
      show(e.message);
    }
  } finally {
    busy = false;
    $("cluster").ariaBusy = "false";
  }
}
$("refresh").onclick = refresh;
setInterval(refresh, 5000);
setInterval(() => {
  if (
    view === "cluster" &&
    cache.some(
      (row) =>
        row.Status && Date.now() - Date.parse(row.Time) >= 10000 && !row.failed,
    )
  )
    draw();
}, 1000);
document.onvisibilitychange = () => {
  if (!document.hidden && view === "cluster") {
    if (cache.length) draw();
    refresh();
  }
};
function closeInspector() {
  $("inspector").replaceChildren();
  document
    .querySelectorAll("#records tr")
    .forEach((r) => r.classList.remove("chosen"));
}
function inspect(event, button) {
  closeInspector();
  button.closest("tr").classList.add("chosen");
  const b64 = event.Payload || "",
    bytes = Uint8Array.from(atob(b64), (c) => c.charCodeAt(0)),
    formats = {
      Base64: b64,
      ... (mode==="read-only"?{}:{Hex: Array.from(bytes.slice(0,128), (b) => b.toString(16).padStart(2, "0")).join(" ") + (bytes.length>128?" …":"")}),
    };
  try {
    formats["UTF-8"] = JSON.stringify(
      new TextDecoder("utf-8", { fatal: true }).decode(bytes),
    );
  } catch {}
  const bar = element("div"),
    pre = element("pre", b64 || "(empty payload)"),
    close = element("button", "Close");
  pre.tabIndex = 0;
  bar.className = "bar";
  bar.append(element("h2", "Offset " + event.Offset));
  const options = [];
  for (const [name, value] of Object.entries(formats)) {
    const format = element("button", name);
    options.push(format);
    bar.append(format);
    format.ariaPressed = String(name === "Base64");
    format.onclick = () => {
      pre.textContent = value || "(empty payload)";
      options.forEach((b) => (b.ariaPressed = String(b === format)));
    };
  }
  close.className = "end";
  close.onclick = () => {
    closeInspector();
    button.focus();
  };
  bar.append(close);
  $("inspector").append(bar, pre);
  options[0].focus();
}
document.addEventListener("keydown", (e) => {
  if (e.key === "Escape") $("inspector").querySelector(".end")?.click();
});
async function load(offset, history) {
  const current = ++serial;
  closeInspector();
  $("records").replaceChildren();
  $("water").textContent = "";
  $("back").disabled = $("next").disabled = true;
  $("offset").value = offset;
  show("Fetching records…");
  try {
    const p = await api("stream", String(offset));
    if (current !== serial) return;
    starts = history;
    page = { ...p, start: offset };
    $("water").textContent = "Committed offset " + p.HighWater;
    $("back").disabled = !starts.length;
    $("next").disabled = p.NextOffset > p.HighWater;
    show(
      (p.Events || []).length
        ? ""
        : p.HighWater
          ? "End of stream."
          : "No committed events.",
    );
    if ((p.Events || []).length)
      $("records").append(
        table(
          ["Offset", "Bytes", "Inspect"],
          p.Events.map((e) => {
            const b = element("button", "View");
            b.ariaLabel = "View offset " + e.Offset;
            b.onclick = () => inspect(e, b);
            return [e.Offset, atob(e.Payload || "").length, b];
          }),
        ),
      );
  } catch (e) {
    if (current === serial) show(e.message);
  }
}
$("page").onsubmit = (e) => {
  e.preventDefault();
  load($("offset").valueAsNumber, []);
};
$("back").onclick = () => load(starts.at(-1), starts.slice(0, -1));
$("next").onclick = () => load(page.NextOffset, [...starts, page.start]);
$("query").onsubmit = async (e) => {
  e.preventDefault();
  const group = $("group").value,
    current = ++serial;
  $("result").replaceChildren();
  show("Reading checkpoint…");
  try {
    const p = await api("progress", group);
    if (current !== serial) return;
    show(p.Checkpoint ? "" : "No progress recorded.");
    $("result").append(
      table(
        ["Group", "Last processed", "Committed offset", "Lag (events)"],
        [[group, p.Checkpoint, p.HighWater, p.Lag]],
      ),
    );
  } catch (e) {
    if (current === serial) show(e.message);
  }
};
const nav = [...document.querySelectorAll("nav button")];
for (const b of nav)
  b.onclick = () => {
    serial++;
    view = b.textContent.toLowerCase();
    $("mode").textContent = view==="failures" ? "Recorded simulation · No live actions" :
      {lab:"Live lab · Disposable voters",sample:"Live sample · Read only","read-only":"Real cluster · Read only"}[mode];
    nav.forEach((item) =>
      item === b
        ? item.setAttribute("aria-current", "page")
        : item.removeAttribute("aria-current"),
    );
    document.title = "Logmantle · " + b.textContent;
    document
      .querySelectorAll("main section")
      .forEach((s) => (s.hidden = s.id !== view));
    closeInspector();
    $("records").replaceChildren();
    $("result").replaceChildren();
    page = null;
    show("");
    if (view === "cluster") {
      if (cache.length) draw();
      refresh();
    }
    if (view === "stream") load(cache.find(r=>r.Status?.IsLeader && !r.failed)?.Status?.FirstReadableOffset??1, []);
    if (view === "failures" && !$("failures").children.length)
      replay($("failures"), "demo/");
  };
refresh();

function drawLifecycle(active) {
  const root = $("lifecycle"), fmt = n => n == null ? "Unavailable" : n.toLocaleString("en-US");
  root.replaceChildren(element("h2","Storage and application"));
  if (!active.length) {
    root.append(element("p","Waiting for fresh voter observations. Check the owner and listener."));
    return;
  }
  root.append(table(["Voter","Apply lag","WAL files","Snapshot index","First readable","High water","Payload B","Compactions","Reclaimed B","Transfer"],active.map(s=>{
    const d=s.Diagnostics;
    return [s.ID,s.Commit-s.Applied,s.StorageSegments,s.SnapshotIndex||0,s.FirstReadableOffset||"Unavailable",s.Events,fmt(s.RetainedBytes??(d?0:null)),fmt(d?.Compactions),fmt(d?.ReclaimedBytes),s.Installing?"Receiving":d?fmt(d.TransferReceived)+" B received":"Unavailable"];
  })), element("p","Events live in the applied image and WAL suffix. Each row is sampled separately."),
  element("h2","Compaction and memory"),
  table(["Voter","WAL B","Image B","Reused B","Rewritten B","Installs","Go managed B","Heap in use B","Stack B"],active.map(s=>{
    const d=s.Diagnostics;
    return [s.ID,fmt(s.StorageBytes),fmt(s.SnapshotBytes??(s.SnapshotIndex?null:0)),fmt(d?.SuffixReusedBytes),fmt(d?.SuffixRewrittenBytes),fmt(d?.Installs),fmt(d?.ManagedBytes),fmt(d?.HeapInUse),fmt(d?.StackBytes)];
  })),
  element("p","Reuse and rewrite totals count WAL suffix bytes since startup. Rewrites already count toward WAL writes. Go memory includes overlapping classes and differs from process RSS."),
  element("h2","Snapshot readers"),
  table(["Voter","Parts","Open readers","Pinned B","Retired B","Cache B","Staged B","Unlinked allocation B"],active.map(s=>{
    const d=s.Diagnostics;
    return [s.ID,fmt(d?.Parts),fmt(d?.Readers),fmt(d?.PinnedBytes),fmt(d?.RetiredBytes),
      fmt(d?.CacheBytes),fmt(d?.StagingBytes),d?.UnmeasuredUnlinks?"Incomplete":fmt(d?.UnlinkedAllocatedBytes)];
  })),
  element("p","Pinned bytes count each file once. Retired bytes are the subset waiting for the last reader. Unlinked allocation measures files before removal. Device reuse can differ."),
  element("h2","Peer admission"),
  table(["Voter","Tick ms","Max tick delay ms","≤1 ms","1 to 5 ms","5 to 10 ms","10 to 25 ms",">25 ms"],active.map(s=>{
    const d=s.Diagnostics;
    return [s.ID,fmt(d?.TickMS),d?.TickDelayNS==null?"Unavailable":(d.TickDelayNS/1e6).toFixed(2),
      ...(d?.PeerRTT?.map(fmt)??Array(5).fill("Unavailable"))];
  })),
  element("p","Round trips end at peer admission. Acknowledgment of a durable write requires quorum progress. Counts restart with the voter."),
  element("h2","Sync calls by duration"),
  table(["Voter","≤1 ms","1 to 5 ms","5 to 10 ms","10 to 25 ms",">25 ms","Waiting","Pending","Requests / group"],active.map(s=>{
    const d=s.Diagnostics;
    return [s.ID,...(d?.SyncBuckets?.map(fmt)??Array(5).fill("n/a")),fmt(d?.Queued),s.Pending,d?.Groups?(d.GroupAppends/d.Groups).toFixed(1):"n/a"];
  })));
}
if (mode === "lab") import("./lab.js").then(m=>m.mount($("lab"),api,refresh));
