import { afterEach, beforeEach, describe, it } from "node:test";
import assert from "node:assert/strict";
import { copyFileSync } from "node:fs";
import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import {
  BackupHistoryStateFile,
  backupHistoryFiles,
  isDatabaseEmpty,
  loadBackupHistory,
  tablesWithoutDedup,
  type BackupHistoryDeps,
  type BackupHistoryFile,
} from "../backup-history.js";
import type { QuestDBResult } from "../query-client.js";

// Exports of a real QuestDB 10.2: two rows each, LZ4_RAW, and ZSTD for signalk_str.
const FIXTURES = path.join(
  import.meta.dirname,
  "../../src/test/fixtures/backup-history",
);

const result = (dataset: unknown[][]): QuestDBResult => ({
  columns: [],
  dataset,
  count: dataset.length,
  timestamp: -1,
});

interface Written {
  table: string;
  tsNanos: bigint;
  values: unknown[];
}

function fakeWriter(rows: Written[]): BackupHistoryDeps["writer"] {
  return {
    pendingLines: 0,
    enqueuedLineCount: 0,
    settledLineCount: 0,
    droppedLineCount: 0,
    atCapacity: false,
    writeAtNanos: (p, context, value, tsNanos, source, table = "signalk") => {
      rows.push({ table, tsNanos, values: [p, context, value, source] });
    },
    writeStringAtNanos: (p, context, value, tsNanos, kind, source) => {
      rows.push({
        table: "signalk_str",
        tsNanos,
        values: [p, context, value, kind, source],
      });
    },
    writePositionAtNanos: (
      context,
      at,
      tsNanos,
      source,
      table = "signalk_position",
    ) => {
      rows.push({
        table,
        tsNanos,
        values: [context, at.latitude, at.longitude, source],
      });
    },
  };
}

let root: string;
let dataDir: string;

beforeEach(async () => {
  root = await mkdtemp(path.join(tmpdir(), "backup-history-"));
  dataDir = path.join(root, "signalk-questdb");
});
afterEach(() => rm(root, { recursive: true, force: true }));

const exportDir = (table: string) =>
  path.join(root, "signalk-backup/database-exports/signalk-questdb", table);

async function stage(
  table: string,
  shards: { name: string; weekStart?: string; exportedAt?: string }[],
) {
  await mkdir(exportDir(table), { recursive: true });
  for (const { name } of shards) {
    await writeFile(path.join(exportDir(table), name), "");
  }
  await writeFile(
    path.join(exportDir(table), "MANIFEST.json"),
    JSON.stringify({
      shards: shards.map((s) => ({ file: s.name, ...s })),
    }),
  );
}

describe("backupHistoryFiles", () => {
  const NOW = Date.parse("2026-12-25T00:00:00Z");
  const names = (files: BackupHistoryFile[]) => files.map((f) => f.name);

  it("finds nothing without an export", async () => {
    assert.deepEqual(
      await backupHistoryFiles(dataDir, { retentionDays: 0 }),
      [],
    );
  });

  it("does not take an export it cannot list for a missing one", async () => {
    await mkdir(path.dirname(exportDir("signalk")), { recursive: true });
    await writeFile(exportDir("signalk"), "not a directory");
    await assert.rejects(backupHistoryFiles(dataDir, { retentionDays: 0 }));
  });

  it("lists every table's files, oldest week first", async () => {
    await stage("signalk_position", [{ name: "p_2026-W50.parquet" }]);
    await stage("signalk", [
      { name: "s_2026-W51.parquet" },
      { name: "s_2026-W09.parquet" },
    ]);
    assert.deepEqual(
      names(await backupHistoryFiles(dataDir, { retentionDays: 0 })),
      ["s_2026-W09.parquet", "s_2026-W51.parquet", "p_2026-W50.parquet"],
    );
  });

  it("leaves out weeks retention would drop, but not from the archive", async () => {
    const old = {
      weekStart: "2026-01-05T00:00:00.000Z",
      exportedAt: "2026-02-10T00:00:00.000Z",
    };
    const straddling = {
      weekStart: "2026-11-23T00:00:00.000Z",
      exportedAt: "2026-12-24T00:00:00.000Z",
    };
    await stage("signalk", [
      { name: "s_old.parquet", ...old },
      { name: "s_new.parquet", ...straddling },
    ]);
    await stage("signalk_archive", [{ name: "a_old.parquet", ...old }]);
    assert.deepEqual(
      names(await backupHistoryFiles(dataDir, { retentionDays: 30, now: NOW })),
      ["s_new.parquet", "a_old.parquet"],
    );
  });

  it("leaves out what was exported before the data was deleted", async () => {
    const weekStart = "2026-01-05T00:00:00.000Z";
    await stage("signalk", [
      {
        name: "before.parquet",
        weekStart,
        exportedAt: "2026-02-10T00:00:00.000Z",
      },
      {
        name: "later.parquet",
        weekStart,
        exportedAt: "2026-06-02T00:00:00.000Z",
      },
    ]);
    assert.deepEqual(
      names(
        await backupHistoryFiles(dataDir, {
          retentionDays: 0,
          purgedAt: "2026-06-01T00:00:00.000Z",
        }),
      ),
      ["later.parquet"],
    );
  });
});

describe("isDatabaseEmpty", () => {
  it("is false once any table, the archives included, has a row", async () => {
    const withRowIn = (table: string | null) => ({
      exec: async (sql: string) =>
        result(sql.includes(`FROM ${table} `) ? [["2026-01-01"]] : []),
    });
    assert.equal(await isDatabaseEmpty(withRowIn(null)), true);
    assert.equal(await isDatabaseEmpty(withRowIn("signalk_str")), false);
    assert.equal(
      await isDatabaseEmpty(withRowIn("signalk_position_archive")),
      false,
    );
  });
});

describe("tablesWithoutDedup", () => {
  it("names the tables that lack the plugin's keys, of those with files", async () => {
    const keys: Record<string, string[]> = {
      signalk: ["ts", "path", "context", "source"],
      signalk_str: ["ts", "path", "context"],
      signalk_position: [],
    };
    const files = Object.keys(keys).map((table) => ({
      table,
      name: `${table}.parquet`,
      path: "",
    }));
    const queryClient = {
      exec: async (sql: string) => {
        const table = /table_columns\('(\w+)'\)/.exec(sql)![1];
        return result(keys[table].map((key) => [key]));
      },
    };
    assert.deepEqual(await tablesWithoutDedup(queryClient, files), [
      "signalk_str",
      "signalk_position",
    ]);
    assert.deepEqual(
      await tablesWithoutDedup(queryClient, files.slice(0, 1)),
      [],
    );
  });
});

describe("BackupHistoryStateFile", () => {
  it("round-trips, and goes when there is nothing to remember", async () => {
    const file = path.join(root, "state.json");
    const store = new BackupHistoryStateFile(file);
    assert.deepEqual(await store.load(), {});
    const state = { purgedAt: "2026-06-01T00:00:00.000Z", loaded: ["a"] };
    await store.save(state);
    assert.deepEqual(await store.load(), state);
    await store.save({});
    await assert.rejects(readFile(file));
  });

  it("drops a save that is no longer wanted when its turn comes", async () => {
    const store = new BackupHistoryStateFile(path.join(root, "state.json"));
    const purged = { purgedAt: "2026-06-01T00:00:00.000Z" };
    let loading = true;
    const first = store.save({ loaded: ["a"] }, () => loading);
    const purge = store.save(purged);
    const late = store.save({ loaded: ["a", "b"] }, () => loading);
    await first;
    loading = false;
    await Promise.all([purge, late]);
    assert.deepEqual(await store.load(), purged);
  });

  it("does not take a file it cannot read for a missing one", async () => {
    await mkdir(path.join(root, "state.json"));
    await assert.rejects(
      new BackupHistoryStateFile(path.join(root, "state.json")).load(),
    );
  });

  it("treats a damaged file as empty", async () => {
    const file = path.join(root, "state.json");
    await writeFile(file, '{"loaded":[1],"purgedAt":"nonsense"');
    assert.deepEqual(await new BackupHistoryStateFile(file).load(), {});
    await writeFile(file, '{"loaded":[1],"purgedAt":"nonsense"}');
    assert.deepEqual(await new BackupHistoryStateFile(file).load(), {});
  });
});

describe("loadBackupHistory", () => {
  const fixture = (table: string): BackupHistoryFile => ({
    table,
    name: `${table}.parquet`,
    path: path.join(FIXTURES, `${table}.parquet`),
  });

  function harness(extra: Partial<BackupHistoryDeps> = {}) {
    const rows: Written[] = [];
    const saved: string[][] = [];
    const errors: string[] = [];
    const queries: string[] = [];
    const deps: BackupHistoryDeps = {
      queryClient: {
        exec: async (sql) => {
          queries.push(sql);
          return result([[1]]);
        },
      },
      writer: fakeWriter(rows),
      files: [],
      loaded: [],
      save: async (loaded) => {
        saved.push(loaded);
      },
      active: () => true,
      progress: () => {},
      error: (message) => errors.push(message),
      retryMs: 1,
      ...extra,
    };
    return { deps, rows, saved, errors, queries };
  }

  it("writes every table's rows with their microseconds, source and kind", async () => {
    const h = harness({
      files: [
        "signalk",
        "signalk_str",
        "signalk_position",
        "signalk_archive",
        "signalk_position_archive",
      ].map(fixture),
    });
    assert.equal(await loadBackupHistory(h.deps), 10);
    assert.deepEqual(h.rows, [
      {
        table: "signalk",
        tsNanos: 1767225600000001000n,
        values: ["environment.depth.belowTransducer", "self", 7.5, "nmea.1"],
      },
      {
        table: "signalk",
        tsNanos: 1767225600000002000n,
        values: ["environment.depth.belowTransducer", "self", 7.6, undefined],
      },
      {
        table: "signalk_str",
        tsNanos: 1767225600000001000n,
        values: ["navigation.state", "self", 'möred, "ok"', undefined, "ap"],
      },
      {
        table: "signalk_str",
        tsNanos: 1767225600000002000n,
        values: ["steering.engaged", "self", "true", "boolean", undefined],
      },
      {
        table: "signalk_position",
        tsNanos: 1767225600000001000n,
        values: ["self", 47.5, 8.75, "gps.1"],
      },
      {
        table: "signalk_position",
        tsNanos: 1767225600000002000n,
        values: ["vessels.urn:mrn:imo:mmsi:269000001", 47.25, 8.5, undefined],
      },
      {
        table: "signalk_archive",
        tsNanos: 1767225600000001000n,
        values: ["environment.depth.belowTransducer", "self", 7.5, "nmea.1"],
      },
      {
        table: "signalk_archive",
        tsNanos: 1767225600000002000n,
        values: ["environment.depth.belowTransducer", "self", 7.6, undefined],
      },
      {
        table: "signalk_position_archive",
        tsNanos: 1767225600000001000n,
        values: ["self", 47.5, 8.75, "gps.1"],
      },
      {
        table: "signalk_position_archive",
        tsNanos: 1767225600000002000n,
        values: ["self", 47.25, 8.5, "import.gpx"],
      },
    ]);
    assert.equal(
      h.queries[0],
      "SELECT count() FROM signalk WHERE ts = '2026-01-01T00:00:00.000002Z' " +
        "AND path = 'environment.depth.belowTransducer' AND context = 'self' " +
        "AND source IS NULL",
    );
    assert.equal(
      h.queries[4],
      "SELECT count() FROM signalk_position_archive " +
        "WHERE ts = '2026-01-01T00:00:00.000002Z' " +
        "AND context = 'self' AND source = 'import.gpx'",
    );
    assert.equal(h.saved.at(-1)?.length, 5);
  });

  it("skips the files an earlier start loaded", async () => {
    const h = harness({
      files: [fixture("signalk"), fixture("signalk_position")],
      loaded: ["signalk.parquet"],
    });
    assert.equal(await loadBackupHistory(h.deps), 2);
    assert.deepEqual(
      new Set(h.rows.map((r) => r.table)),
      new Set(["signalk_position"]),
    );
    assert.deepEqual(h.saved, [
      ["signalk.parquet", "signalk_position.parquet"],
    ]);
  });

  it("counts only the files of this load as progress", async () => {
    const progress: string[] = [];
    const h = harness({
      files: [fixture("signalk"), fixture("signalk_position")],
      loaded: ["dropped_1.parquet", "dropped_2.parquet", "signalk.parquet"],
      progress: (done, total) => progress.push(`${done}/${total}`),
    });
    await loadBackupHistory(h.deps);
    assert.deepEqual(progress, ["1/2"]);
  });

  it("confirms the files of a table together, by their last row", async () => {
    const again = { ...fixture("signalk"), name: "signalk_2.parquet" };
    const h = harness({
      files: [fixture("signalk"), again, fixture("signalk_position")],
    });
    assert.equal(await loadBackupHistory(h.deps), 6);
    assert.equal(h.queries.length, 2);
    assert.deepEqual(h.saved, [
      ["signalk.parquet", "signalk_2.parquet"],
      ["signalk.parquet", "signalk_2.parquet", "signalk_position.parquet"],
    ]);
  });

  it("leaves out a file it cannot read, with an error, and goes on", async () => {
    const damaged = path.join(root, "damaged.parquet");
    await writeFile(damaged, "not parquet");
    const h = harness({
      files: [
        { table: "signalk", name: "damaged.parquet", path: damaged },
        fixture("signalk"),
      ],
    });
    assert.equal(await loadBackupHistory(h.deps), 2);
    assert.equal(h.errors.length, 1);
    assert.match(h.errors[0], /damaged\.parquet from the backup is left out/);
  });

  it("leaves out a file with a damaged ZSTD page", async () => {
    const damaged = path.join(root, "damaged.parquet");
    const content = await readFile(path.join(FIXTURES, "signalk_str.parquet"));
    const magic = Buffer.from([0x28, 0xb5, 0x2f, 0xfd]);
    content.fill(0xff, content.indexOf(magic), content.indexOf(magic) + 4);
    await writeFile(damaged, content);
    const h = harness({
      files: [{ table: "signalk_str", name: "damaged.parquet", path: damaged }],
    });
    assert.equal(await loadBackupHistory(h.deps), 0);
    assert.match(h.errors[0], /damaged\.parquet from the backup is left out/);
  });

  it("tries again a file the file system refuses for a moment", async () => {
    const late = path.join(root, "late.parquet");
    const h = harness({
      files: [{ table: "signalk", name: "late.parquet", path: late }],
      error: (message) => {
        h.errors.push(message);
        copyFileSync(path.join(FIXTURES, "signalk.parquet"), late);
      },
    });
    assert.equal(await loadBackupHistory(h.deps), 2);
    assert.equal(h.errors.length, 1);
    assert.match(h.errors[0], /ENOENT/);
  });

  it("writes no row after one the writer had to drop", async () => {
    const rows: Written[] = [];
    let dropped = 0;
    const writer = fakeWriter(rows);
    const h = harness({
      files: [fixture("signalk")],
      writer: Object.defineProperty(
        {
          ...writer,
          writeAtNanos: (...args: Parameters<typeof writer.writeAtNanos>) => {
            writer.writeAtNanos(...args);
            if (rows.length === 1) dropped = 1;
          },
        },
        "droppedLineCount",
        { get: () => dropped },
      ),
    });
    assert.equal(await loadBackupHistory(h.deps), 2);
    assert.match(h.errors[0], /dropped 1 lines/);
    // The first row, then both of them on the second try.
    assert.deepEqual(
      rows.map((r) => r.tsNanos % 10_000n),
      [1000n, 1000n, 2000n],
    );
  });

  it("tries a file again until QuestDB has stored it", async () => {
    let answers = 0;
    const h = harness({
      files: [fixture("signalk")],
      queryClient: {
        exec: async () => {
          if (++answers < 3) throw new Error("connection refused");
          return result([[1]]);
        },
      },
    });
    assert.equal(await loadBackupHistory(h.deps), 2);
    assert.equal(h.errors.length, 2);
    assert.deepEqual(h.saved, [["signalk.parquet"]]);
  });

  it("does not mark a file as loaded when the plugin stops meanwhile", async () => {
    let running = true;
    const h = harness({
      files: [fixture("signalk"), fixture("signalk_position")],
      active: () => running,
      queryClient: {
        exec: async () => {
          running = false;
          return result([[0]]);
        },
      },
    });
    assert.equal(await loadBackupHistory(h.deps), null);
    assert.deepEqual(h.saved, []);
  });
});
