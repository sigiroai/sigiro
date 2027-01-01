import assert from "node:assert/strict";
import { test } from "node:test";

import { build } from "esbuild";

const bundle = await build({
  stdin: {
    contents: `
      export * from "./lib/sigiro/query";
      export { restoreSpanValues } from "./lib/sigiro/trace";
      export { sqlTransport } from "./lib/sigiro/table-source";
      export { parseAsInteger } from "nuqs";
      export { default as SuperJSON } from "superjson";
    `,
    resolveDir: ".",
  },
  bundle: true,
  format: "esm",
  platform: "node",
  write: false,
});
const {
  loadAuthConfig,
  parseAsInteger,
  query,
  queryAll,
  restoreSpanValues,
  returnedRows,
  sqlTransport,
  SuperJSON,
  TruncatedError,
} = await import(
  `data:text/javascript;base64,${Buffer.from(bundle.outputFiles[0].contents).toString("base64")}`
);

/** Answer each query with `reply(sql)`: its rows, and whether it was cut. */
const serve = (reply) => {
  globalThis.fetch = async (_url, { body }) => {
    const { rows, truncated = false } = reply(body);
    return Response.json(rows, {
      headers: { "x-sigiro-truncated": String(truncated) },
    });
  };
};
globalThis.fetch = async () => Response.json({ mode: "open" });
await loadAuthConfig();

test("a cut-off result has no rows to mistake for all of them", async () => {
  serve(() => ({ rows: [{ n: 1 }], truncated: true }));
  const result = await query("SELECT 1");
  assert.deepEqual(result, { truncated: true, firstRows: [{ n: 1 }] });
  assert.deepEqual(returnedRows(result), [{ n: 1 }]);
  await assert.rejects(queryAll("SELECT 1"), (error) => {
    assert(error instanceof TruncatedError);
    assert.match(error.message, /cut this result off at its limit of 1 rows/);
    return true;
  });
});

test("a complete result is returned whole", async () => {
  serve(() => ({ rows: [{ n: 1 }] }));
  assert.deepEqual(await query("SELECT 1"), {
    truncated: false,
    rows: [{ n: 1 }],
  });
  assert.deepEqual(await queryAll("SELECT 1"), [{ n: 1 }]);
});

const micros = 1_700_000_000_000_000;
const page = Array.from({ length: 20 }, (_, i) => ({
  timestamp: micros - i,
  sigiro_cursor_key: String(i),
}));
const list = async (cut) => {
  serve((sql) => {
    if (sql.includes("sigiro_cursor_key"))
      return { rows: page, truncated: cut === "page" };
    if (sql.includes("AS f0"))
      return { rows: [{ f0: "info", n: 7 }], truncated: cut === "facets" };
    if (sql.includes("time_bucket"))
      return { rows: [], truncated: cut === "timeline" };
    return { rows: [{ n: 60 }] };
  });
  const transport = sqlTransport(
    {
      from: "sigiro_logs",
      select: "timestamp",
      key: "span_id",
      series: { key: "level", sql: "'info'", values: ["info"] },
      facets: {},
      toRow: (row) => ({ timestamp: new Date(row.timestamp / 1000) }),
      window: () => ({
        from: new Date(micros / 1000 - 1000),
        to: new Date(micros / 1000 + 1000),
      }),
    },
    { size: parseAsInteger }
  );
  const response = await transport.fetch("/logs?size=50");
  return SuperJSON.parse(await response.json());
};

test("a page cut short of its size still has a next page", async () => {
  assert.equal((await list("page")).nextCursor, `${micros - 19}~19`);
  assert.equal((await list("nothing")).nextCursor, null);
});

test("cut-off facets are flagged and do not lower the matching count", async () => {
  const cut = await list("facets");
  assert.equal(cut.meta.filterRowCount, 60);
  assert.deepEqual(cut.meta.metadata, { truncated: true });

  const timeline = await list("timeline");
  assert.deepEqual(timeline.meta.metadata, { truncated: true });

  const whole = await list("nothing");
  assert.equal(whole.meta.filterRowCount, 7);
  assert.deepEqual(whole.meta.metadata, { truncated: false });
});

test("a stored attribute value lost to the cut is named as not loaded", async () => {
  const spans = [
    {
      start_us: micros,
      span_attributes: '{"short":1}',
      span_attribute_refs: '{"a":"h1","b":"h2"}',
    },
  ];
  const attributes = async (truncated) => {
    serve(() => ({ rows: [{ hash: "h1", value: '"long"' }], truncated }));
    const [row] = await restoreSpanValues(spans);
    return JSON.parse(row.span_attributes);
  };
  assert.deepEqual(await attributes(true), {
    short: 1,
    a: "long",
    b: "[not loaded: over the server's row limit]",
  });
  assert.deepEqual(await attributes(false), { short: 1, a: "long" });
});
