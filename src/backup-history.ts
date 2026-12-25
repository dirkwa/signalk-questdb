// Loads the history back that signalk-backup exported: after a full restore on
// a new computer the export files are on disk again, but QuestDB's own data is
// not part of a backup, so the database starts empty.
//
// The files are read here and written over ILP like every other import, not
// with QuestDB's read_parquet(): that only reads below the container's import
// root, which an external QuestDB or a volume-backed install does not share
// with Signal K.

import { readdir, readFile, rm, stat } from "node:fs/promises";
import path from "node:path";
import {
  asyncBufferFromFile,
  parquetMetadataAsync,
  parquetReadObjects,
} from "hyparquet";
import { compressors } from "hyparquet-compressors";
import { ARCHIVE_TABLES } from "./archive.js";
import { WriterGate, type ImportWriter } from "./gpx-import.js";
import type { ILPWriter } from "./ilp-writer.js";
import { writeFileSynced } from "./migration-checkpoint.js";
import type { QueryClient } from "./query-client.js";

const EXPORT_SUBDIR = path.join(
  "signalk-backup",
  "database-exports",
  "signalk-questdb",
);
const WEEK_MS = 7 * 86_400_000;
const ROWS_PER_ROOM_CHECK = 1_000;
const STORED_TIMEOUT_MS = 120_000;
const RETRY_MS = 5 * 60_000;
const FILES_PER_BATCH = 20;

type HistoryWriter = ImportWriter &
  Pick<
    ILPWriter,
    | "atCapacity"
    | "writeAtNanos"
    | "writeStringAtNanos"
    | "writePositionAtNanos"
  >;
type Row = Record<string, unknown> & { ts: bigint };

const numeric =
  (table: "signalk" | "signalk_archive") => (w: HistoryWriter, r: Row) => {
    if (typeof r.value !== "number" || !Number.isFinite(r.value)) return false;
    w.writeAtNanos(
      String(r.path),
      String(r.context),
      r.value,
      r.ts * 1000n,
      optional(r.source),
      table,
    );
    return true;
  };

const position =
  (table: "signalk_position" | "signalk_position_archive") =>
  (w: HistoryWriter, r: Row) => {
    if (typeof r.lat !== "number" || typeof r.lon !== "number") return false;
    w.writePositionAtNanos(
      String(r.context),
      { latitude: r.lat, longitude: r.lon },
      r.ts * 1000n,
      optional(r.source),
      table,
    );
    return true;
  };

const text = (w: HistoryWriter, r: Row) => {
  if (typeof r.value_str !== "string") return false;
  w.writeStringAtNanos(
    String(r.path),
    String(r.context),
    r.value_str,
    r.ts * 1000n,
    optional(r.value_kind) as "boolean" | "identity" | undefined,
    optional(r.source),
  );
  return true;
};

const WRITE_ROW: Record<string, (w: HistoryWriter, r: Row) => boolean> = {
  signalk: numeric("signalk"),
  signalk_str: text,
  signalk_position: position("signalk_position"),
  [ARCHIVE_TABLES.signalk]: numeric("signalk_archive"),
  [ARCHIVE_TABLES.signalk_position]: position("signalk_position_archive"),
};
const TABLES = Object.keys(WRITE_ROW);
const POSITION_KEYS = ["context", "source", "ts"];
const VALUE_KEYS = ["context", "path", "source", "ts"];
const DEDUP_KEYS: Record<string, string[]> = {
  signalk: VALUE_KEYS,
  signalk_str: VALUE_KEYS,
  signalk_position: POSITION_KEYS,
  [ARCHIVE_TABLES.signalk]: VALUE_KEYS,
  [ARCHIVE_TABLES.signalk_position]: POSITION_KEYS,
};
const ARCHIVES: ReadonlySet<string> = new Set(Object.values(ARCHIVE_TABLES));

function optional(value: unknown): string | undefined {
  return typeof value === "string" && value !== "" ? value : undefined;
}

export interface BackupHistoryFile {
  table: string;
  name: string;
  path: string;
}

export interface BackupHistoryState {
  /** When the user last deleted the recorded data; older exports stay out. */
  purgedAt?: string;
  /** Names of the files loaded so far; absent when no load is under way. */
  loaded?: string[];
}

/**
 * The state beside the data directory. It is in the backup too, so a restored
 * one can name files loaded on another computer: it only counts while the
 * database has rows.
 */
export class BackupHistoryStateFile {
  private saving: Promise<void> = Promise.resolve();

  constructor(private readonly file: string) {}

  async load(): Promise<BackupHistoryState> {
    const content = await orIfMissing(readFile(this.file, "utf8"), "{}");
    try {
      const parsed: unknown = JSON.parse(content);
      if (typeof parsed !== "object" || parsed === null) return {};
      const { purgedAt, loaded } = parsed as Record<string, unknown>;
      return {
        ...(typeof purgedAt === "string" && !Number.isNaN(Date.parse(purgedAt))
          ? { purgedAt }
          : {}),
        ...(Array.isArray(loaded) && loaded.every((n) => typeof n === "string")
          ? { loaded }
          : {}),
      };
    } catch {
      return {};
    }
  }

  /**
   * One save at a time, and `wanted` is asked when it is this one's turn: a
   * load that a purge has ended must not write over what the purge saved.
   */
  save(
    state: BackupHistoryState,
    wanted: () => boolean = () => true,
  ): Promise<void> {
    const run = this.saving.then(async () => {
      if (!wanted()) return;
      if (state.purgedAt === undefined && state.loaded === undefined) {
        await rm(this.file, { force: true });
      } else {
        await writeFileSynced(this.file, JSON.stringify(state));
      }
    });
    this.saving = run.catch(() => {});
    return run;
  }
}

// Any other failure must be seen: "no export here" would let the next backup
// replace files that were only unreadable for a moment.
async function orIfMissing<T>(read: Promise<T>, missing: T): Promise<T> {
  try {
    return await read;
  } catch (err) {
    if ((err as NodeJS.ErrnoException).code === "ENOENT") return missing;
    throw err;
  }
}

/**
 * The export files worth loading, oldest week first within each table.
 * `retentionDays` leaves out weeks the base tables would drop again; what
 * retention keeps of them is in the archive tables, which are exported too.
 */
export async function backupHistoryFiles(
  dataDir: string,
  options: { purgedAt?: string; retentionDays: number; now?: number },
): Promise<BackupHistoryFile[]> {
  const now = options.now ?? Date.now();
  const purgedAt = options.purgedAt ? Date.parse(options.purgedAt) : null;
  const files: BackupHistoryFile[] = [];
  for (const table of TABLES) {
    const dir = path.join(path.dirname(dataDir), EXPORT_SUBDIR, table);
    const names = (await orIfMissing(readdir(dir), []))
      .filter((name) => name.endsWith(".parquet"))
      .sort();
    const manifest = await readManifest(dir);
    for (const name of names) {
      const file = path.join(dir, name);
      const shard = manifest.get(name);
      if (purgedAt !== null) {
        const exportedAt = shard?.exportedAt ?? (await stat(file)).mtimeMs;
        if (exportedAt <= purgedAt) continue;
      }
      if (
        options.retentionDays > 0 &&
        !ARCHIVES.has(table) &&
        shard !== undefined &&
        shard.weekStart + WEEK_MS < now - options.retentionDays * 86_400_000
      ) {
        continue;
      }
      files.push({ table, name, path: file });
    }
  }
  return files;
}

async function readManifest(
  dir: string,
): Promise<Map<string, { weekStart: number; exportedAt: number }>> {
  const shards = new Map<string, { weekStart: number; exportedAt: number }>();
  const content = await orIfMissing(
    readFile(path.join(dir, "MANIFEST.json"), "utf8"),
    "{}",
  );
  try {
    const parsed = JSON.parse(content) as {
      shards?: Record<string, unknown>[];
    };
    for (const shard of parsed.shards ?? []) {
      const weekStart = Date.parse(String(shard.weekStart));
      const exportedAt = Date.parse(String(shard.exportedAt));
      if (!Number.isNaN(weekStart) && !Number.isNaN(exportedAt)) {
        shards.set(String(shard.file), { weekStart, exportedAt });
      }
    }
  } catch {
    // Without a manifest every file is loaded: loading a row twice is harmless.
  }
  return shards;
}

/**
 * Tables of `files` that do not upsert on the plugin's keys: an external
 * QuestDB can hold one its migration could not change. Loading a file twice,
 * which every retry does, is only harmless with these keys.
 */
export async function tablesWithoutDedup(
  queryClient: Pick<QueryClient, "exec">,
  files: readonly BackupHistoryFile[],
): Promise<string[]> {
  const wrong: string[] = [];
  for (const table of new Set(files.map((f) => f.table))) {
    const { dataset } = await queryClient.exec(
      `SELECT "column" FROM table_columns('${table}') WHERE upsertKey`,
    );
    const keys = dataset.map(([column]) => String(column)).sort();
    if (keys.join() !== DEDUP_KEYS[table].join()) wrong.push(table);
  }
  return wrong;
}

export async function isDatabaseEmpty(
  queryClient: Pick<QueryClient, "exec">,
): Promise<boolean> {
  for (const table of TABLES) {
    const result = await queryClient.exec(`SELECT ts FROM ${table} LIMIT 1`);
    if (result.dataset.length > 0) return false;
  }
  return true;
}

export interface BackupHistoryDeps {
  queryClient: Pick<QueryClient, "exec">;
  writer: HistoryWriter;
  files: readonly BackupHistoryFile[];
  /** Names of files an earlier start has loaded already. */
  loaded: readonly string[];
  save(loaded: string[]): Promise<void>;
  /** False once the plugin has stopped; the load then ends where it is. */
  active(): boolean;
  progress(done: number, total: number): void;
  error(message: string): void;
  retryMs?: number;
  storedTimeoutMs?: number;
}

/** Resolves with the rows written, or null when the plugin stopped first. */
export async function loadBackupHistory(
  deps: BackupHistoryDeps,
): Promise<number | null> {
  const loaded = new Set(deps.loaded);
  let rows = 0;
  for (const batch of batches(deps.files.filter((f) => !loaded.has(f.name)))) {
    // Retention can have dropped a loaded file from the plan since.
    const done = deps.files.filter((f) => loaded.has(f.name)).length;
    deps.progress(done, deps.files.length);
    for (;;) {
      if (!deps.active()) return null;
      try {
        rows += await loadBatch(deps, batch);
        break;
      } catch (err) {
        if (!deps.active()) return null;
        deps.error(
          `Loading ${batch[0].name} and later files from the backup failed: ${messageOf(err)}`,
        );
        await new Promise((resolve) =>
          setTimeout(resolve, deps.retryMs ?? RETRY_MS),
        );
      }
    }
    if (!deps.active()) return null;
    for (const file of batch) loaded.add(file.name);
    await deps.save([...loaded]);
  }
  return rows;
}

// Files of one table that are confirmed together. Each confirmation waits for
// the writer's next flush, seconds that a year of small weeks would add up.
function batches(files: readonly BackupHistoryFile[]): BackupHistoryFile[][] {
  const result: BackupHistoryFile[][] = [];
  for (const file of files) {
    const current = result.at(-1);
    if (
      current &&
      current[0].table === file.table &&
      current.length < FILES_PER_BATCH
    ) {
      current.push(file);
    } else {
      result.push([file]);
    }
  }
  return result;
}

async function loadBatch(
  deps: BackupHistoryDeps,
  batch: readonly BackupHistoryFile[],
): Promise<number> {
  const gate = new WriterGate(deps.writer);
  let written = 0;
  let last: Row | null = null;
  for (const source of batch) {
    try {
      const result = await loadFile(deps, gate, source);
      written += result.written;
      last = result.last ?? last;
    } catch (err) {
      if (!(err instanceof UnreadableFile)) throw err;
      deps.error(`${source.name} from the backup is left out: ${err.message}`);
    }
    if (!deps.active()) return written;
  }
  if (last !== null) {
    await gate.settled();
    await waitForRow(deps, batch[0].table, last);
  }
  return written;
}

function messageOf(err: unknown): string {
  return err instanceof Error ? err.message : String(err);
}

class UnreadableFile extends Error {}

// A read the file system refused may work the next time; what cannot be
// decoded never will. File system codes are strings, the ZSTD decoder's are
// numbers.
async function readable<T>(read: Promise<T>): Promise<T> {
  try {
    return await read;
  } catch (err) {
    if (typeof (err as { code?: unknown }).code === "string") throw err;
    throw new UnreadableFile(messageOf(err));
  }
}

async function loadFile(
  deps: BackupHistoryDeps,
  gate: WriterGate,
  source: BackupHistoryFile,
): Promise<{ written: number; last: Row | null }> {
  const file = await readable(asyncBufferFromFile(source.path));
  const metadata = await readable(parquetMetadataAsync(file));
  let written = 0;
  let last: Row | null = null;
  let rowStart = 0;
  // One row group at a time: a busy week holds millions of rows.
  for (const group of metadata.row_groups) {
    const rowEnd = rowStart + Number(group.num_rows);
    const rows = (await readable(
      parquetReadObjects({
        file,
        metadata,
        compressors,
        rowStart,
        rowEnd,
        // The default makes a Date, which drops the microseconds that keep
        // rows apart in the dedup key.
        parsers: { timestampFromMicroseconds: (micros) => micros },
      }),
    )) as Row[];
    rowStart = rowEnd;
    for (const [i, row] of rows.entries()) {
      if (i % ROWS_PER_ROOM_CHECK === 0 || deps.writer.atCapacity) {
        if (!deps.active()) return { written, last };
        await gate.room();
      }
      // Never past a dropped line: a retry takes the last row's presence as
      // proof that all rows before it are stored.
      gate.checkDrops();
      if (WRITE_ROW[source.table](deps.writer, row)) {
        last = row;
        written++;
      }
    }
  }
  return { written, last };
}

// QuestDB applies a table's rows in order, so once the last one can be read,
// all of the batch is stored and it may be marked as loaded. Looked up by its
// whole dedup key: other rows can share its time.
async function waitForRow(
  deps: BackupHistoryDeps,
  table: string,
  row: Row,
): Promise<void> {
  const key = ["path", "context", "source"]
    .filter((column) => column in row)
    .map((column) => {
      const value = optional(row[column]);
      return value === undefined
        ? `${column} IS NULL`
        : `${column} = '${value.replace(/'/g, "''")}'`;
    });
  const deadline = Date.now() + (deps.storedTimeoutMs ?? STORED_TIMEOUT_MS);
  while (deps.active()) {
    const result = await deps.queryClient.exec(
      `SELECT count() FROM ${table} WHERE ts = '${isoMicros(row.ts)}' AND ${key.join(" AND ")}`,
    );
    if (Number(result.dataset[0]?.[0] ?? 0) > 0) return;
    if (Date.now() > deadline) {
      throw new Error("QuestDB has not stored the last rows");
    }
    await new Promise((resolve) => setTimeout(resolve, 500));
  }
}

function isoMicros(micros: bigint): string {
  const iso = new Date(Number(micros / 1000n)).toISOString();
  return `${iso.slice(0, -1)}${String(micros % 1000n).padStart(3, "0")}Z`;
}
