// The full export signalk-backup reads: every row of one table as Parquet,
// optionally limited to a half-open [from, to) range. It is served over HTTP
// at /api/full-export (index.ts) and offered in process under the
// PropertyValue BACKUP_EXPORT_PROPERTY, whose contract is signalk-backup's
// docs/export-offers.md. The in-process path needs no login, so exports work
// when server security is on. Both paths open the export here.

import { Readable } from "node:stream";
import { buildFullExportWhere } from "./full-export-range.js";
import { isMissingTable, isUnsupportedQuery } from "./schema-errors.js";

export const BACKUP_EXPORT_PROPERTY = "signalk-backup:exporters";
const PLUGIN_ID = "signalk-questdb";
// Cap for a runaway query; the export is cancelled at QuestDB after it.
const EXPORT_TIMEOUT_MS = 600_000;

// An export that failed, with the status the HTTP route answers.
export class ExportError extends Error {
  constructor(
    readonly status: number,
    message: string,
  ) {
    super(message);
  }
}

export interface FullExportDeps {
  tables: readonly string[];
  connected(): boolean;
  // While the history of a restored backup is being loaded: an export of the
  // half-filled tables would replace the very files it is loaded from.
  loadingHistory(): boolean;
  query(sql: string): Promise<{ dataset: unknown[][] }>;
  // QuestDB's /exp URL for the query, with the configured compression.
  exportUrl(sql: string): URL;
  // While QuestDB streams an export its one worker is busy, so the
  // watchdog does not judge it (questdbExportsRunning in index.ts).
  exportStarted(): void;
  exportEnded(): void;
  fetch?: typeof fetch;
  timeoutMs?: number;
}

function readyOrThrow(deps: FullExportDeps): void {
  if (!deps.connected()) throw new ExportError(503, "QuestDB not connected");
  if (deps.loadingHistory()) {
    throw new ExportError(
      503,
      "The history from a backup is still being loaded",
    );
  }
}

export interface TableList {
  tables: string[];
  /** Per table, the times of the first and last row of each partition. */
  ranges?: Record<string, [from: string, to: string][]>;
}

/**
 * The exported tables and when their rows are from, so that a reader can fetch
 * a long history in slices. A range per partition, not one per table: a single
 * row from 1970, written before the clock was set, would stretch that one over
 * thousands of empty weeks. Left out for a QuestDB too old to name them.
 */
export async function listTables(deps: FullExportDeps): Promise<TableList> {
  readyOrThrow(deps);
  const tables = [...deps.tables];
  const ranges: TableList["ranges"] = {};
  for (const table of tables) {
    try {
      const { dataset } = await deps.query(
        `SELECT minTimestamp, maxTimestamp FROM table_partitions('${table}') ` +
          `WHERE numRows > 0 AND minTimestamp IS NOT NULL AND maxTimestamp IS NOT NULL`,
      );
      ranges[table] = dataset.map(([from, to]) => [String(from), String(to)]);
    } catch (err) {
      if (isUnsupportedQuery(err)) return { tables };
      if (isMissingTable(err)) continue;
      // Without ranges the reader would take this for a QuestDB that never
      // names them, and leave out weeks or fetch empty ones.
      throw new ExportError(
        502,
        `QuestDB did not list its partitions: ${err instanceof Error ? err.message : String(err)}`,
      );
    }
  }
  return { tables, ranges };
}

/**
 * Starts the export at QuestDB and returns its body once QuestDB has
 * answered. Destroying the stream, `signal` aborting or the timeout
 * cancels the query at QuestDB.
 */
export async function openTableExport(
  deps: FullExportDeps,
  table: string,
  from: string | undefined,
  to: string | undefined,
  signal?: AbortSignal,
): Promise<Readable> {
  readyOrThrow(deps);
  if (!deps.tables.includes(table)) {
    throw new ExportError(404, `Unknown table: ${table}`);
  }
  const range = buildFullExportWhere(from, to);
  if (!range.ok) throw new ExportError(400, range.error);

  // No ORDER BY — QuestDB rows are already returned in designated-
  // timestamp order, and adding ORDER BY forces a sort over the full
  // table that's slow on the Pi for the wide signalk table.
  const url = deps.exportUrl(`SELECT * FROM ${table}${range.where}`);

  const controller = new AbortController();
  let stream: Readable | null = null;
  // Destroying the stream as well does not rely on fetch failing the body
  // once its request is aborted.
  const abort = () => {
    controller.abort();
    stream?.destroy(new Error("full export cancelled"));
  };
  const timeoutId = setTimeout(abort, deps.timeoutMs ?? EXPORT_TIMEOUT_MS);
  signal?.addEventListener("abort", abort, { once: true });
  const release = () => {
    clearTimeout(timeoutId);
    signal?.removeEventListener("abort", abort);
  };

  let res: Response;
  try {
    res = await (deps.fetch ?? fetch)(url.toString(), {
      signal: controller.signal,
    });
  } catch (err) {
    release();
    const msg = err instanceof Error ? err.message : String(err);
    throw new ExportError(502, `QuestDB unreachable: ${msg}`);
  }
  if (!res.ok || !res.body) {
    // Read under the timeout and the caller's signal, so a stalled error answer is cancelled too.
    const body = await res.text().catch(() => "");
    release();
    throw new ExportError(502, `QuestDB export failed: ${body}`);
  }

  deps.exportStarted();
  stream = Readable.fromWeb(res.body as Parameters<typeof Readable.fromWeb>[0]);
  stream.once("close", () => {
    release();
    // Cancels the query when the stream was destroyed before its end.
    controller.abort();
    deps.exportEnded();
  });
  return stream;
}

export interface BackupExportOffer {
  apiVersion: 1;
  pluginId: string;
  getJson(path: readonly string[]): Promise<unknown>;
  getStream(
    path: readonly string[],
    opts: {
      signal: AbortSignal;
      query?: Readonly<Record<string, string>>;
    },
  ): Promise<Readable>;
}

export function backupExportOffer(deps: FullExportDeps): BackupExportOffer {
  const unknownPath = (path: readonly string[]) =>
    new Error(`unknown export path: ${path.join("/")}`);
  return {
    apiVersion: 1,
    pluginId: PLUGIN_ID,
    getJson: async (path) => {
      if (path.length !== 1 || path[0] !== "tables") throw unknownPath(path);
      return listTables(deps);
    },
    getStream: async (path, { signal, query }) => {
      if (path.length !== 1) throw unknownPath(path);
      signal.throwIfAborted();
      return openTableExport(deps, path[0], query?.from, query?.to, signal);
    },
  };
}
