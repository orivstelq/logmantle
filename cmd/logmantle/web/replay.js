export function element(tag, text) {
  const n = document.createElement(tag);
  if (text !== undefined) n.textContent = text;
  return n;
}
export function table(headers, rows) {
  const region = element("div"),
    t = element("table");
  region.className = "scroll";
  region.tabIndex = 0;
  region.setAttribute("role", "region");
  region.ariaLabel = headers.join(", ");
  const head = t.createTHead().insertRow();
  headers.forEach((h) => {
    const th = element("th", h);
    th.scope = "col";
    head.append(th);
  });
  const body = t.createTBody();
  rows.forEach((cells) => {
    const tr = body.insertRow();
    cells.forEach((v) => tr.insertCell().append(v));
  });
  region.append(t);
  return region;
}
export function replay(root, base) {
  const choices = {
    healthy: "Healthy replication",
    "snapshot-catchup": "Offline follower catches up",
    "compaction-under-load": "Compaction under load",
    "leader-before-quorum": "Leader failure and quorum restoration",
    "lost-reply": "Lost response and producer retry",
  };
  const select = element("select"),
    label = element("div"),
    status = element("p"),
    panel = element("div");
  label.className = "bar";
  select.ariaLabel = "Scenario";
  for (const [key, title] of Object.entries(choices))
    select.add(new Option(title, key));
  label.append(element("h1", "Recorded simulation"), select);
  status.setAttribute("role", "status");
  root.append(label, status, panel);
  let request = 0;
  async function load() {
    const id = ++request,
      key = select.value;
    panel.replaceChildren();
    status.textContent = "Loading recording…";
    try {
      const res = await fetch(base + key + ".json");
      if (!res.ok) throw Error();
      const r = await res.json();
      if (id !== request) return;
      if (
        r.version !== 1 ||
        r.scenario !== key ||
        r.frames.length !== r.steps ||
        r.steps > 20000 ||
        r.trace.length > 8 * r.steps
      )
        throw Error();
      status.textContent =
        "Seed " +
        r.seed +
        " · Invariants " +
        r.invariants +
        " · Porcupine " +
        (r.checker === "ok" ? "passed" : r.checker);
      render(panel, r);
    } catch {
      if (id === request)
        status.textContent = "Recording unavailable or unsupported.";
    }
  }
  select.onchange = load;
  const selected=location.hash.slice(1);
  if (Object.hasOwn(choices,selected))select.value=selected;
  load();
}
function render(panel, r) {
  const steps = r.frames.map((frame, i) => {
    const trace = r.trace.slice(i ? r.frames[i - 1].through : 0, frame.through);
    const event =
      trace.find((t) => t.kind === "unknown") ||
      trace.find((t) =>
        [
          "unknown",
          "success",
          "invoke",
          "links",
          "restart",
          "power-loss",
        ].includes(t.kind),
      ) ||
      trace.find((t) => t.kind === "applied") ||
      trace[0];
    const op = r.history.find((o) => o.id === event.operation);
    const before = r.frames[i - 1];
    const leader = frame.nodes.find(
      (n) =>
        n.running &&
        n.leader === n.id &&
        before?.nodes[n.id - 1].leader !== n.id,
    );
    let title = event.kind.replaceAll("-", " ");
    if (leader) title = "Voter " + leader.id + " elected";
    else if (op)
      title =
        op.kind +
        " · " +
        (event.kind === "invoke" ? "request" : event.kind) +
        (event.kind === "success" && op.result?.duplicate
          ? " · duplicate"
          : "");
    else if (event.kind === "applied") title = "Applied index " + event.index;
    else if (event.kind === "links")
      title = frame.groups.every((g) => g === frame.groups[0])
        ? "Links restored"
        : "Network partition";
    if (trace.some((t) => t.kind === "power-loss"))
      title = "Power loss · " + title;
    const important =
      leader ||
      op ||
      [
        "applied",
        "links",
        "start",
        "power-loss",
        "restart",
        "campaign",
      ].includes(event.kind) ||
      i === r.frames.length - 1;
    // A delivered vote is attributed to its sender in the wire trace.
    // The election row describes the new leader, not that sender.
    const voter = leader?.id ?? event.node;
    return { frame, event, trace, op, title, important, i, voter };
  });
  const bar = element("div"),
    slider = element("input"),
    prev = element("button", "Previous"),
    next = element("button", "Next"),
    reset = element("button", "Reset"),
    position = element("output");
  bar.className = "bar";
  slider.type = "range";
  slider.min = 1;
  slider.max = steps.length;
  slider.ariaLabel = "Execution step";
  bar.append(prev, slider, next, reset, position);
  const voters = element("div"),
    split = element("div"),
    evidence = element("div");
  split.className = "split";
  evidence.className = "evidence";
  const markers = [];
  const events = table(
    ["Step", "Time", "Voter", "Event"],
    steps
      .filter((s) => s.important)
      .map((s) => {
        const b = element("button", s.title);
        b.onclick = () => seek(s.i);
        markers.push([s.i, b]);
        return [s.i + 1, s.event.time, s.voter || "All", b];
      }),
  );
  events.classList.add("timeline");
  split.append(events, evidence);
  panel.append(
    bar,
    voters,
    element("h2", "Timeline"),
    split,
    element("h2", "Reproduce"),
    element(
      "pre",
      "logmantle sim --scenario " +
        r.scenario +
        " --seed " +
        r.seed +
        " --max-steps " +
        r.max_steps +
        " --json",
    ),
  );
  let cursor = 0;
  function seek(i) {
    const { frame, event, trace, op, title, voter } = steps[i];
    cursor = i;
    slider.value = i + 1;
    prev.disabled = i === 0;
    next.disabled = i === steps.length - 1;
    position.textContent = "Step " + (i + 1) + " / " + steps.length;
    voters.replaceChildren(
      table(
        [
          "Voter",
          "Role",
          "Term",
          "Network group",
          "Last index",
          "Commit",
          "Applied",
          "Last offset",
          "Snapshot",
          "First readable",
        ],
        frame.nodes.map((n, j) => [
          n.id,
          !n.running
            ? n.term
              ? "Stopped"
              : "Offline"
            : n.leader === n.id
              ? "Leader"
              : n.leader
                ? "Follower"
                : "Electing",
          n.term || "–",
          n.running ? frame.groups[j] : "–",
          n.durable_last,
          n.durable_commit,
          n.applied,
          n.events,
          n.snapshot_index ?? (n.first_readable ? 0 : "n/a"),
          n.first_readable ?? "n/a",
        ]),
      ),
    );
    const dl = element("dl");
    const row = (k, v) => dl.append(element("dt", k), element("dd", v));
    row("Logical time", event.time);
    if (voter) row("Voter", voter);
    if (op) {
      row("Request", op.id);
      if (op.producer) {
        row("Producer", op.producer);
        row("Sequence", op.producer_sequence);
      }
      if (op.payload !== undefined) row("Payload", JSON.stringify(op.payload));
      if (op.kind === "read") row("Requested offset", op.offset);
      if (event.kind !== "invoke") {
        row("Outcome", op.outcome);
        if (op.result) {
          row("Raft index", op.result.raft_index);
          if (op.result.found) row("Event offset", op.result.offset);
          if (op.result.duplicate)
            row("Duplicate", "Yes · original offset preserved");
          if (op.kind === "read") row("Found", op.result.found ? "Yes" : "No");
        }
        if (op.error) row("Reason", op.error);
      }
    }
    evidence.replaceChildren(
      element("h3", title),
      dl,
      element(
        "pre",
        trace
          .map((t) =>
            [
              t.kind,
              t.node ? "voter " + t.node : "",
              t.peer ? "peer " + t.peer : "",
              t.index ? "index " + t.index : "",
              t.detail,
            ]
              .filter(Boolean)
              .join(" "),
          )
          .join("\n"),
      ),
    );
    const committed = (r.committed_events || []).filter((e) => e.step <= i + 1);
    if (committed.length) {
      const details = element("details");
      details.append(
        element("summary", "Committed events (" + committed.length + ")"),
        table(
          ["Offset", "Raft index", "Base64"],
          committed.map((e) => [e.offset, e.raft_index, e.payload]),
        ),
      );
      evidence.append(details);
    }
    const chosen = markers.findLast(([j]) => j <= i);
    for (const pair of markers) {
      const b = pair[1],
        tr = b.closest("tr");
      tr.classList.toggle("chosen", pair[0] === i);
      if (pair[0] === i) b.setAttribute("aria-current", "step");
      else b.removeAttribute("aria-current");
    }
    if (chosen) {
      const rect = chosen[1].getBoundingClientRect(),
        bounds = events.getBoundingClientRect();
      if (rect.top < bounds.top + 40 || rect.bottom > bounds.bottom)
        events.scrollTop += rect.top - bounds.top - 75;
    }
  }
  prev.onclick = () => seek(cursor - 1);
  next.onclick = () => seek(cursor + 1);
  reset.onclick = () => seek(0);
  slider.oninput = () => seek(slider.valueAsNumber - 1);
  seek(steps.find((s) => s.event.kind === "invoke")?.i ?? 0);
}
