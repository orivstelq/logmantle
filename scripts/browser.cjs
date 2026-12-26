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
      await check(page, "overview");
      await page.getByText("Try demo").click();
      assert.equal(page.url(), site + "demo/");
      await page.reload();
      await replay(page);
      await page.goto(site + "demo/");
      await page.getByRole("slider").waitFor();
    } else {
      server = spawn(
        process.env.LOGMANTLE_BINARY || "bin/live",
        ["demo", "--discard"],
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
