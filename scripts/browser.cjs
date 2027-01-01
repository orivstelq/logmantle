// Browser regression suite. Set LOGMANTLE_SITE to exercise published Pages.
const { chromium } = require("playwright"),
  assert = require("node:assert/strict"),
  { spawn } = require("node:child_process"),
  { pathToFileURL } = require("node:url");

async function check(page, label) {
  const issues = await page.evaluate(async () =>
    (
      await axe.run({
        runOnly: {
          type: "tag",
          values: ["wcag2a", "wcag2aa", "wcag21a", "wcag21aa"],
        },
      })
    ).violations.map((v) => [v.id, v.nodes.map((n) => n.target)]),
  );
  assert.deepEqual(issues, [], label + " " + JSON.stringify(issues));
  for (const width of [320, 390, 1140]) {
    await page.setViewportSize({ width, height: 820 });
    assert(
      await page.evaluate(
        () => document.documentElement.scrollWidth <= innerWidth,
      ),
      label + " overflow at " + width,
    );
  }
  console.log("checked", label);
}
async function replay(page) {
  const select = page.getByRole("combobox", { name: "Scenario" });
  for (const [name, event] of [
    ["healthy", "append · success"],
    ["leader-before-quorum", "Links restored"],
    ["lost-reply", "duplicate"],
  ]) {
    await select.selectOption(name);
    const b = page.getByRole("button", { name: event }).last();
    await b.click();
    const elections = await page
      .locator(".timeline tbody tr")
      .evaluateAll((rows) =>
        rows
          .map((row) => [row.cells[2].innerText, row.cells[3].innerText])
          .filter(([, label]) => label.includes("elected")),
      );
    assert(elections.length > 0);
    for (const [id, label] of elections)
      assert.equal(label, "Voter " + id + " elected");
    if (name === "lost-reply") {
      await page
        .locator("dd")
        .filter({ hasText: "original offset preserved" })
        .waitFor();
      await page.getByRole("button", { name: /unknown/ }).click();
      await page.locator("dd").filter({ hasText: "unknown" }).first().waitFor();
    }
    await page.getByText("Reset", { exact: true }).click();
    const slider = page.getByRole("slider");
    assert.equal(await slider.inputValue(), "1");
    await page.getByRole("button", { name: "Next", exact: true }).click();
    assert.equal(await slider.inputValue(), "2");
    await page.getByText("Previous", { exact: true }).click();
    await slider.press("End");
    assert.equal(await slider.inputValue(), await slider.getAttribute("max"));
    await page.locator("summary").click();
    assert.equal(
      await page.locator("details tbody tr").count(),
      name === "healthy" ? 2 : 1,
    );
    await check(page, name);
  }
}
async function main() {
  const browser = await chromium.launch({
    executablePath: process.env.CHROMIUM,
  });
  const page = await browser.newPage({
    viewport: { width: 1140, height: 820 },
    reducedMotion: "reduce",
  });
  await page.addInitScript({ path: require.resolve("axe-core/axe.min.js") });
  page.setDefaultTimeout(8000);
  const errors = [];
  page.on("pageerror", (e) => errors.push(e.message));
  let server;
  try {
    if (process.env.LOGMANTLE_SITE) {
      const site = process.env.LOGMANTLE_SITE;
      await page.goto(site);
      const links = await page.locator("a[href], img[src], link[rel=stylesheet]").evaluateAll(els=>els.map(e=>e.href||e.src));
      for(const url of links.filter(s=>s.startsWith(site))){
        assert((await page.request.get(url)).ok(),"missing local site asset");
      }
      assert.equal((await page.request.get(site+"lab.js")).status(),404);
      await page.getByRole("heading", {name:"Storage under sustained load"}).waitFor();
      await check(page, "overview");
      const downloads = links.filter(url=>url.includes("/releases/download/"));
      assert.equal(downloads.length, 4);
      for (const platform of ["linux-amd64","darwin-arm64"]) {
        const asset = "https://github.com/orivstelq/logmantle/releases/download/v2.0.0/logmantle-v2.0.0-"+platform+".tar.gz";
        assert(downloads.includes(asset) && downloads.includes(asset+".sha256"));
      }
      const summary = page.locator("summary");
      await summary.focus();
      await page.keyboard.press("Enter");
      assert.equal(await page.locator("details[open]").count(),1);
      await check(page, "historical results");
      await page.keyboard.press("Enter");
      await page.getByText("Try demo").click();
      assert.equal(page.url(), site + "demo/");
      await page.reload();
      await replay(page);
      await page.goto(site + "demo/");
      await page.getByRole("slider").waitFor();
      await page.evaluate(()=>navigator.serviceWorker.ready.then(()=>true));
      await page.context().setOffline(true);
      await page.reload();
      for (const name of ["snapshot-catchup","compaction-under-load","healthy","leader-before-quorum","lost-reply"]) {
        await page.getByRole("combobox",{name:"Scenario"}).selectOption(name);
        await page.getByRole("slider").waitFor();
        await page.getByRole("slider").press("End");
        assert.match(await page.locator("main pre").last().innerText(),new RegExp(name));
        await check(page,name);
      }
      if(process.env.CAPTURE)await page.screenshot({path:process.env.CAPTURE+"/offline.png",fullPage:true});
    } else {
      server = spawn(
        process.env.LOGMANTLE_BINARY || "bin/live",
        process.env.LOGMANTLE_LAB ? ["lab"] : ["demo", "--discard"],
        { stdio: ["ignore", "pipe", "inherit"] },
      );
      let log = "";
      for await (const chunk of server.stdout.iterator({
        destroyOnReturn: false,
      })) {
        log += chunk;
        if (log.includes("Press Ctrl+C")) break;
      }
      const file = log.match(/private console link file (.+)/)?.[1];
      assert(file, "missing private launcher");
      await page.goto(pathToFileURL(file).href);
      await page.getByRole("link").click();
      await page.getByText(/Quorum confirmed/).waitFor();
      await page.getByText("Refresh").click();
      await check(page, "cluster");
      if (process.env.CAPTURE)
        await page.screenshot({
          path: process.env.CAPTURE + "/cluster.png",
          clip: { x: 0, y: 0, width: 1140, height: 510 },
        });
      if(process.env.LOGMANTLE_LAB){
        await labReview(page);
        assert.deepEqual(errors,[]);
        return;
      }
      await page.getByText("Stream", { exact: true }).click();
      await page.getByRole("button", { name: "View offset 2" }).click();
      assert.equal(await page.locator("pre").innerText(), "AP8q");
      await page.getByText("Hex", { exact: true }).click();
      assert.equal(await page.locator("pre").innerText(), "00 ff 2a");
      await check(page, "stream");
      if (process.env.CAPTURE)
        await page.screenshot({
          path: process.env.CAPTURE + "/stream.png",
          clip: { x: 0, y: 0, width: 1140, height: 480 },
        });
      await page.keyboard.press("Escape");
      await page.locator("#offset").fill("4");
      await page.getByText("Go", { exact: true }).click();
      await page.getByText("End of stream.").waitFor();
      await page.getByText("Consumers", { exact: true }).click();
      await page.locator("#group").fill("reader");
      await page.getByText("Read", { exact: true }).click();
      await page.locator("#result table").waitFor();
      assert.deepEqual(await page.locator("#result td").allTextContents(), [
        "reader",
        "2",
        "3",
        "1",
      ]);
      await check(page, "consumer");
      await page.getByText("Failures", { exact: true }).click();
      await replay(page);
      await page.getByRole("button", { name: /duplicate/ }).click();
      if (process.env.CAPTURE)
        await page.screenshot({
          path: process.env.CAPTURE + "/failures.png",
          fullPage: true,
        });
    }
    assert.deepEqual(errors, []);
  } finally {
    if (server) server.kill("SIGINT");
    await browser.close();
  }
}
main().catch((e) => {
  console.error(e.message.split("Call log")[0]);
  process.exitCode = 1;
});

async function labReview(page){
  const button = name=>page.getByRole("button",{name,exact:true});
  async function action(title,result){
    const tick=page.waitForResponse(r=>r.url().includes("/lab/fault/")&&r.request().method()==="POST");
    await button(title).click();
    const reply=await (await tick).json();
    const item=reply.events.at(-1);
    console.log(title,item.order,item.outcome,item.offset);
    assert.equal(item.outcome,result);
    await page.waitForFunction(text=>document.querySelector("#lab [role=status]").textContent.includes(text),result);
    return item;
  }
  await page.locator("#lab table").waitFor();
  await page.getByRole("heading",{name:"Snapshot readers"}).waitFor();
  await page.getByRole("heading",{name:"Peer admission"}).waitFor();
  const rows=await page.locator("#nodes tr").allTextContents();
  const follower=rows.findIndex(x=>x.includes("Follower"))+1;
  assert(follower>0);
  await page.locator("#lab select").selectOption(String(follower));
  page.on("dialog",d=>d.accept());
  await action("Discard reply","reply-discarded");
  const duplicate=await action("Reconcile and retry","duplicate");
  assert.equal(duplicate.offset,4);
  await action("Kill voter","stopped");
  await action("Append 9 and compact","committed");
  await action("Restart voter","started");
  await page.waitForTimeout(1700);
  await button("Refresh").click();
  await page.waitForFunction((id)=>{
    const tr=document.querySelectorAll("#lifecycle table")[0]?.tBodies[0]?.rows;
    return Array.from(tr||[]).some(r=>+r.cells[0].textContent===id && +r.cells[3].textContent>=8 && +r.cells[5].textContent>=13);
  },follower,{timeout:15000});
  await action("Isolate voter","configured");
  await action("Append event","committed");
  await action("Heal all links","configured");
  await action("Delay 75 ms","configured");
  await action("Heal all links","configured");
  await action("Keep last 2","first-readable");
  assert.equal((await action("Reconcile and retry","duplicate")).offset,4);
  await button("Refresh").click();
  const saved=page.waitForEvent("download");
  await button("Export JSON").click();
  const fs=require("node:fs/promises");
  const data=await fs.readFile(await (await saved).path());
  assert(!/Bearer|127\.0\.0|payload|\/Users\//i.test(data.toString()));
  if(process.env.CAPTURE)await fs.writeFile(process.env.CAPTURE+"/lab.json",data);
  const upload=buffer=>page.locator("#lab input").setInputFiles({name:"review.json",mimeType:"application/json",buffer});
  await upload(data);
  await page.getByText("Imported timeline · Recorded only").waitFor();
  await button("Return to live").click();
  await page.waitForFunction(()=>!document.querySelector("#lab input").disabled);
  console.log("recording round trip");
  await upload(Buffer.from('{"version":1}'));
  await page.getByText("Invalid or oversized lab recording.").waitFor();
  await action("Append event","committed");
  await check(page,"lab");
  await page.keyboard.press("Tab");
  assert(await page.evaluate(()=>document.activeElement!==document.body));
  if(process.env.CAPTURE){
    await page.setViewportSize({width:1250,height:1800});
    await page.evaluate(()=>window.scrollTo(0,0));
    await page.screenshot({path:process.env.CAPTURE+"/lab.png"});
    await page.setViewportSize({width:390,height:844});
    await page.screenshot({path:process.env.CAPTURE+"/mobile.png"});
  }
}
