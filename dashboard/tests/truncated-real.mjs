/**
 * Runs the built dashboard on a real server, once with a low
 * SIGIRO_MAX_RESULT_ROWS and once with the default, over the same synthetic
 * telemetry: every view the low cap cuts must say so, and no view may say so
 * otherwise. Needs SIGIRO_BIN and `pnpm run build`.
 */
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { mkdirSync, mkdtempSync, rmSync } from "node:fs";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";

import { chromium } from "playwright";

import { otlpProfileBody, waitFor } from "../../tests/cloud/harness.ts";

const binary = process.env.SIGIRO_BIN;
assert(binary, "Set SIGIRO_BIN to a built sigiro executable");
const dashboard = process.env.SIGIRO_DASHBOARD_DIR ?? resolve("dist");
const evidence = process.env.EVIDENCE_DIR;
const CAP = 20;
const TOTAL = 60;
const MINUTE = 60_000;
const start = 1_700_000_000_000;
const end = start + TOTAL * MINUTE;
const traceId = "1".repeat(32);
const nanos = (ms) => String(BigInt(ms) * 1_000_000n);
const serviceOf = (i) => `svc-${String(i % 30).padStart(2, "0")}`;
const resource = (i) => ({
  attributes: [{ key: "service.name", value: { stringValue: serviceOf(i) } }],
});
const spanId = (i) => (i + 1).toString(16).padStart(16, "0");
const each = (make) => Array.from({ length: TOTAL }, (_, i) => make(i));

const logs = {
  resourceLogs: each((i) => ({
    resource: resource(i),
    scopeLogs: [
      {
        logRecords: [
          {
            timeUnixNano: nanos(start + i * MINUTE),
            severityNumber: 9,
            severityText: "INFO",
            body: { stringValue: `Synthetic event ${i}` },
          },
        ],
      },
    ],
  })),
};
const longValues = Array.from({ length: CAP + 5 }, (_, i) => ({
  key: `long.${i}`,
  value: { stringValue: `${i} synthetic `.repeat(200) },
}));
const traces = {
  resourceSpans: each((i) => ({
    resource: resource(i),
    scopeSpans: [
      {
        spans: [
          {
            traceId,
            spanId: spanId(i),
            parentSpanId: i === 0 ? "" : spanId(0),
            name: `synthetic step ${i}`,
            kind: 2,
            startTimeUnixNano: nanos(start + i * MINUTE),
            endTimeUnixNano: nanos(start + i * MINUTE + 500),
            attributes: i === 0 ? longValues : [],
            status: { code: 1 },
          },
        ],
      },
    ],
  })),
};
const profile = otlpProfileBody(
  serviceOf(0),
  Array.from({ length: CAP + 10 }, (_, i) => `work_${i}`)
);

async function freePort() {
  const server = createServer();
  await new Promise((done) => server.listen(0, "127.0.0.1", done));
  const { port } = server.address();
  await new Promise((done) => server.close(done));
  return port;
}

async function withServer(env, use) {
  const [http, otlp, grpc] = [
    await freePort(),
    await freePort(),
    await freePort(),
  ];
  const data = mkdtempSync(join(tmpdir(), "sigiro-truncated-"));
  const clean = Object.entries(process.env).filter(
    ([key]) => !/^(SIGIRO|OTEL)_/.test(key)
  );
  const server = spawn(
    binary,
    [
      ["serve", "--data-dir", data],
      ["--http-port", String(http)],
      ["--otlp-http-port", String(otlp)],
      ["--otlp-grpc-port", String(grpc)],
    ].flat(),
    {
      env: {
        ...Object.fromEntries(clean),
        SIGIRO_DASHBOARD_DIR: dashboard,
        ...env,
      },
      stdio: "ignore",
    }
  );
  const exited = new Promise((done) => server.once("exit", done));
  const origin = `http://127.0.0.1:${http}`;
  const ingest = async (path, body, type) => {
    const response = await fetch(`http://127.0.0.1:${otlp}${path}`, {
      method: "POST",
      headers: { "content-type": type },
      body,
    });
    assert(response.ok, `${path}: ${response.status}`);
  };
  const count = async (table) => {
    const response = await fetch(`${origin}/v1/query`, {
      method: "POST",
      body: `SELECT count(*) AS n FROM ${table}`,
    });
    return Number((await response.json())[0]?.n);
  };
  try {
    await waitFor(
      () =>
        fetch(`${origin}/health`).then(
          (response) => response.ok,
          () => false
        ),
      "the server"
    );
    await ingest("/v1/logs", JSON.stringify(logs), "application/json");
    await ingest("/v1/traces", JSON.stringify(traces), "application/json");
    await ingest("/v1development/profiles", profile, "application/x-protobuf");
    await waitFor(
      async () =>
        (await count("sigiro_logs")) === TOTAL &&
        (await count("sigiro_spans")) === TOTAL &&
        (await count("sigiro_profiles")) > CAP,
      "the synthetic telemetry"
    );
    await use(origin);
  } finally {
    server.kill("SIGTERM");
    await exited;
    rmSync(data, { recursive: true, force: true });
  }
}

const browser = await chromium.launch(
  process.env.CHROMIUM_PATH ? { executablePath: process.env.CHROMIUM_PATH } : {}
);
const failures = [];

/** Open one view, wait for it to settle, photograph it, then judge it. */
async function check(origin, name, path, ready, judge) {
  const page = await browser.newPage({
    viewport: { width: 1440, height: 900 },
  });
  page.setDefaultTimeout(10_000);
  const join_ = path.includes("?") ? "&" : "?";
  try {
    await page.goto(
      `${origin}/dashboard/${path}${join_}timeStart=${start}&timeEnd=${end}`
    );
    await ready(page);
    await page.waitForLoadState("networkidle");
    await page.waitForTimeout(1_500);
    if (evidence) {
      mkdirSync(evidence, { recursive: true });
      await page.screenshot({ path: join(evidence, `${name}.png`) });
    }
    await judge(page);
    console.log("PASS", name);
  } catch (error) {
    failures.push(name);
    console.log("FAIL", name, "-", String(error.message).split("\n")[0]);
  } finally {
    await page.close();
  }
}

const notice = (page) => page.locator("[data-notice=truncated]");
const settled = (view) => (page) =>
  page
    .locator(`[data-page=${view}]`)
    .and(page.locator("[data-state=ready], [data-state=error]"))
    .waitFor();
const runSql = async (page) => {
  await page
    .getByLabel("SQL query")
    .fill("SELECT service_name, body FROM sigiro_logs ORDER BY timestamp");
  await page.locator("[data-action=run-sql]").click();
  await settled("sql")(page);
};
const loadAll = async (page) => {
  const more = page.getByRole("button", {
    name: "Load more events",
    exact: true,
  });
  const loaded = page.getByText(/^\d+ \/ \d+ loaded$/);
  for (;;) {
    const before = await loaded.innerText();
    if (before === `${TOTAL} / ${TOTAL} loaded`) return;
    await more.click();
    await loaded.filter({ hasNotText: before }).waitFor();
  }
};
const event = (page) => page.locator("[data-event-row]").first().waitFor();
const workspace = (page) => page.locator("[data-trace-workspace]").waitFor();
const tracePath = `traces/?trace=${traceId}`;
const profilesPath = `profiles/?service=${serviceOf(0)}`;

await withServer({ SIGIRO_MAX_RESULT_ROWS: String(CAP) }, async (origin) => {
  await check(origin, "cut-sql", "sql/", runSql, async (page) => {
    assert.equal(
      await page.locator("[data-table=sql]").getAttribute("data-rows"),
      String(CAP)
    );
    assert.match(
      (await notice(page).innerText()).replace(/\s+/g, " "),
      /Incomplete result: the server returned the first 20 rows/
    );
  });
  await check(origin, "cut-overview", "", settled("overview"), async (page) => {
    assert.equal(await page.locator("[data-panel-error]").count(), 3);
    await page
      .getByRole("alert")
      .getByText("cut this result off at its limit of 20 rows")
      .waitFor();
  });
  await check(
    origin,
    "cut-service-list",
    "",
    async (page) => {
      await settled("overview")(page);
      await page.locator("[data-action=service]").click();
      await page.getByRole("option", { name: serviceOf(0) }).waitFor();
    },
    (page) =>
      page
        .getByRole("option", { name: "More services not listed (row limit)" })
        .waitFor()
  );
  await check(origin, "cut-logs", "logs/", event, async (page) => {
    assert.match(
      await notice(page).innerText(),
      /timeline and the filter counts/
    );
    await loadAll(page);
  });
  await check(origin, "cut-trace", tracePath, workspace, async (page) => {
    const view = page.locator("[data-trace-workspace]");
    assert.match(await view.innerText(), /Showing the first 20 spans/);
    await view.getByRole("tab", { name: "Attributes", exact: true }).click();
    await view
      .getByText("[not loaded: over the server's row limit]")
      .first()
      .waitFor();
  });
  await check(
    origin,
    "cut-profiles",
    profilesPath,
    settled("profiles"),
    async (page) =>
      assert.match(await notice(page).innerText(), /cut off the stacks/)
  );
});

await withServer({}, async (origin) => {
  const quiet = async (page) => assert.equal(await notice(page).count(), 0);
  await check(origin, "whole-sql", "sql/", runSql, async (page) => {
    assert.equal(
      await page.locator("[data-table=sql]").getAttribute("data-rows"),
      String(TOTAL)
    );
    await quiet(page);
  });
  await check(
    origin,
    "whole-overview",
    "",
    settled("overview"),
    async (page) => {
      assert.equal(await page.locator("[data-panel-error]").count(), 0);
      await quiet(page);
    }
  );
  await check(origin, "whole-logs", "logs/", event, async (page) => {
    await quiet(page);
    await loadAll(page);
  });
  await check(origin, "whole-trace", tracePath, workspace, async (page) => {
    const text = await page.locator("[data-trace-workspace]").innerText();
    assert.match(text, /60 spans/);
    assert.doesNotMatch(text, /Showing the first|not loaded/);
  });
  await check(
    origin,
    "whole-profiles",
    profilesPath,
    settled("profiles"),
    quiet
  );
});

await browser.close();
assert.deepEqual(failures, []);
