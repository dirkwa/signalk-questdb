import { describe, it } from "node:test";
import assert from "node:assert/strict";
import type { Readable } from "node:stream";
import {
  ExportError,
  backupExportOffer,
  openTableExport,
  type FullExportDeps,
} from "../full-export.js";

interface Harness {
  deps: FullExportDeps;
  urls: URL[];
  signals: AbortSignal[];
  running: () => number;
}

// QuestDB's /exp, faked: `body` answers each request; a body that never
// closes stands for a long export.
function harness(
  body: () => ReadableStream<Uint8Array> | Response | Error,
  extra: Partial<FullExportDeps> = {},
): Harness {
  const urls: URL[] = [];
  const signals: AbortSignal[] = [];
  let running = 0;
  const fakeFetch = (async (input: string, init?: RequestInit) => {
    urls.push(new URL(input));
    if (init?.signal) signals.push(init.signal);
    const answer = body();
    if (answer instanceof Error) throw answer;
    if (answer instanceof Response) return answer;
    return new Response(answer, { status: 200 });
  }) as typeof fetch;
  return {
    urls,
    signals,
    running: () => running,
    deps: {
      tables: ["signalk", "signalk_str"],
      connected: () => true,
      loadingHistory: () => false,
      query: async () => ({ dataset: [] }),
      exportUrl: (sql) => {
        const url = new URL("http://questdb.invalid/exp");
        url.searchParams.set("query", sql);
        return url;
      },
      exportStarted: () => {
        running++;
      },
      exportEnded: () => {
        running--;
      },
      fetch: fakeFetch,
      ...extra,
    },
  };
}

function bytes(text: string): () => ReadableStream<Uint8Array> {
  return () =>
    new ReadableStream({
      start(controller) {
        controller.enqueue(new TextEncoder().encode(text));
        controller.close();
      },
    });
}

function endless(): ReadableStream<Uint8Array> {
  return new ReadableStream({
    pull(controller) {
      controller.enqueue(new Uint8Array(16));
      return new Promise(() => undefined);
    },
  });
}

async function readAll(stream: Readable): Promise<string> {
  const chunks: Buffer[] = [];
  for await (const chunk of stream) chunks.push(chunk as Buffer);
  return Buffer.concat(chunks).toString();
}

const closed = (stream: Readable) =>
  new Promise<void>((resolve) => stream.once("close", () => resolve()));

async function rejectsWith(promise: Promise<unknown>, status: number) {
  await assert.rejects(
    promise,
    (err: unknown) => err instanceof ExportError && err.status === status,
  );
}

describe("openTableExport", () => {
  it("streams the table for the range and counts the export", async () => {
    const h = harness(bytes("PAR1"));
    const stream = await openTableExport(
      h.deps,
      "signalk",
      "2026-12-14T00:00:00.000Z",
      "2026-12-21T00:00:00.000Z",
    );
    assert.equal(h.running(), 1);
    assert.equal(await readAll(stream), "PAR1");
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(h.running(), 0);
    assert.equal(
      h.urls[0].searchParams.get("query"),
      "SELECT * FROM signalk WHERE ts >= '2026-12-14T00:00:00.000Z' AND ts < '2026-12-21T00:00:00.000Z'",
    );
  });

  it("refuses what the route refuses", async () => {
    const h = harness(bytes(""));
    await rejectsWith(
      openTableExport(
        { ...h.deps, connected: () => false },
        "signalk",
        undefined,
        undefined,
      ),
      503,
    );
    await rejectsWith(
      openTableExport(h.deps, "secrets", undefined, undefined),
      404,
    );
    await rejectsWith(
      openTableExport(h.deps, "signalk", "2026-12-14", undefined),
      400,
    );
    assert.equal(h.urls.length, 0);
  });

  it("answers 502 when QuestDB fails", async () => {
    await rejectsWith(
      openTableExport(
        harness(() => new Error("ECONNREFUSED")).deps,
        "signalk",
        undefined,
        undefined,
      ),
      502,
    );
    const failing = harness(() => new Response("table busy", { status: 500 }));
    await assert.rejects(
      openTableExport(failing.deps, "signalk", undefined, undefined),
      /QuestDB export failed: table busy/,
    );
    assert.equal(failing.running(), 0);
  });

  it("cancels the query when the stream is destroyed", async () => {
    const h = harness(endless);
    const stream = await openTableExport(
      h.deps,
      "signalk",
      undefined,
      undefined,
    );
    stream.destroy();
    await closed(stream);
    assert.equal(h.signals[0].aborted, true);
    assert.equal(h.running(), 0);
  });

  it("cancels the query when the caller aborts", async () => {
    const h = harness(endless);
    const controller = new AbortController();
    const stream = await openTableExport(
      h.deps,
      "signalk",
      undefined,
      undefined,
      controller.signal,
    );
    controller.abort();
    await assert.rejects(readAll(stream));
    assert.equal(h.signals[0].aborted, true);
    assert.equal(h.running(), 0);
  });

  // An error answer whose body never ends, until its request is aborted.
  const stalledError = (h: () => Harness) => () =>
    new Response(
      new ReadableStream<Uint8Array>({
        start(controller) {
          h()
            .signals.at(-1)
            ?.addEventListener("abort", () => {
              controller.error(new Error("aborted"));
            });
        },
      }),
      { status: 500 },
    );

  it("cancels a stalled error answer when the caller aborts", async () => {
    const h: Harness = harness(stalledError(() => h));
    const controller = new AbortController();
    const opening = openTableExport(
      h.deps,
      "signalk",
      undefined,
      undefined,
      controller.signal,
    );
    await new Promise((resolve) => setImmediate(resolve));
    controller.abort();
    await assert.rejects(
      opening,
      (err) => err instanceof ExportError && err.status === 502,
    );
    assert.equal(h.running(), 0);
  });

  it("cancels a stalled error answer at the timeout", async () => {
    const h: Harness = harness(
      stalledError(() => h),
      { timeoutMs: 20 },
    );
    await assert.rejects(
      openTableExport(h.deps, "signalk", undefined, undefined),
      (err) => err instanceof ExportError && err.status === 502,
    );
  });

  it("cancels a query that runs past the timeout", async () => {
    const h = harness(endless, { timeoutMs: 20 });
    const stream = await openTableExport(
      h.deps,
      "signalk",
      undefined,
      undefined,
    );
    await assert.rejects(readAll(stream));
    assert.equal(h.signals[0].aborted, true);
    assert.equal(h.running(), 0);
  });
});

describe("backup export offer", () => {
  it("lists the tables like /api/full-export/tables", async () => {
    const row = ["2026-08-03T00:00:01.000000Z", "2026-08-03T23:59:59.500000Z"];
    const offer = backupExportOffer(
      harness(bytes(""), {
        query: async (sql) => ({
          dataset: sql.includes("('signalk')") ? [row] : [],
        }),
      }).deps,
    );
    assert.equal(offer.pluginId, "signalk-questdb");
    assert.deepEqual(await offer.getJson(["tables"]), {
      tables: ["signalk", "signalk_str"],
      ranges: { signalk: [row], signalk_str: [] },
    });
    await assert.rejects(offer.getJson(["signalk"]), /unknown export path/);
  });

  it("lists the tables without ranges when QuestDB does not name them", async () => {
    const offer = backupExportOffer(
      harness(bytes(""), {
        query: async () => {
          throw new Error("unknown function name: table_partitions");
        },
      }).deps,
    );
    assert.deepEqual(await offer.getJson(["tables"]), {
      tables: ["signalk", "signalk_str"],
    });
  });

  it("does not take a QuestDB that fails for one without ranges", async () => {
    const offer = backupExportOffer(
      harness(bytes(""), {
        query: async () => {
          throw new Error("The operation was aborted due to timeout");
        },
      }).deps,
    );
    await rejectsWith(offer.getJson(["tables"]), 502);
  });

  it("names no ranges for a table that is missing", async () => {
    const offer = backupExportOffer(
      harness(bytes(""), {
        query: async (sql) => {
          if (sql.includes("('signalk_str')")) {
            throw new Error("table does not exist [table=signalk_str]");
          }
          return { dataset: [] };
        },
      }).deps,
    );
    assert.deepEqual(await offer.getJson(["tables"]), {
      tables: ["signalk", "signalk_str"],
      ranges: { signalk: [] },
    });
  });

  it("refuses to list or export while the history of a backup is loading", async () => {
    const h = harness(bytes("PAR1"), { loadingHistory: () => true });
    const offer = backupExportOffer(h.deps);
    await rejectsWith(offer.getJson(["tables"]), 503);
    await rejectsWith(
      offer.getStream(["signalk"], { signal: AbortSignal.timeout(5000) }),
      503,
    );
    assert.equal(h.urls.length, 0);
  });

  it("refuses to list while QuestDB is not connected", async () => {
    const offer = backupExportOffer({
      ...harness(bytes("")).deps,
      connected: () => false,
    });
    await rejectsWith(offer.getJson(["tables"]), 503);
  });

  it("streams a table for the range in the query", async () => {
    const h = harness(bytes("PAR1"));
    const offer = backupExportOffer(h.deps);
    const stream = await offer.getStream(["signalk_str"], {
      signal: AbortSignal.timeout(5000),
      query: {
        from: "2026-12-14T00:00:00.000Z",
        to: "2026-12-21T00:00:00.000Z",
      },
    });
    assert.equal(await readAll(stream), "PAR1");
    assert.match(
      h.urls[0].searchParams.get("query") ?? "",
      /^SELECT \* FROM signalk_str WHERE ts >= /,
    );
  });
});
