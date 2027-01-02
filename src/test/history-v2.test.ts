import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { Temporal } from "@js-temporal/polyfill";
import type { Path, history as HistoryApi } from "@signalk/server-api";
import { createHistoryProviderV2 } from "../history-v2.js";

interface CapturedQuery {
  sql: string;
}

function makeMockClient(captured: CapturedQuery[]) {
  return {
    exec: async (sql: string) => {
      captured.push({ sql });
      return { columns: [], dataset: [], count: 0, timestamp: 0 };
    },
  } as any;
}

const SELF_CONTEXT = "vessels.urn:mrn:imo:mmsi:123456789";

describe("history-v2 context normalization", () => {
  it("translates vessels.self to stored 'self'", async () => {
    const captured: CapturedQuery[] = [];
    const provider = createHistoryProviderV2(
      makeMockClient(captured),
      SELF_CONTEXT,
    );

    await provider.getValues({
      from: { toString: () => "2024-01-01T00:00:00Z" },
      to: { toString: () => "2024-01-01T01:00:00Z" },
      context: "vessels.self",
      pathSpecs: [
        {
          path: "navigation.speedOverGround",
          aggregate: "average",
          parameter: [],
        },
      ],
    } as any);

    assert.ok(
      captured[0].sql.includes("context = 'self'"),
      `Expected query to use stored context 'self', got: ${captured[0].sql}`,
    );
  });

  it("translates fully-qualified self context to stored 'self'", async () => {
    const captured: CapturedQuery[] = [];
    const provider = createHistoryProviderV2(
      makeMockClient(captured),
      SELF_CONTEXT,
    );

    await provider.getValues({
      from: { toString: () => "2024-01-01T00:00:00Z" },
      to: { toString: () => "2024-01-01T01:00:00Z" },
      context: SELF_CONTEXT,
      pathSpecs: [
        {
          path: "navigation.speedOverGround",
          aggregate: "average",
          parameter: [],
        },
      ],
    } as any);

    assert.ok(
      captured[0].sql.includes("context = 'self'"),
      `Expected query to use stored context 'self', got: ${captured[0].sql}`,
    );
  });

  it("passes through 'self' context unchanged", async () => {
    const captured: CapturedQuery[] = [];
    const provider = createHistoryProviderV2(
      makeMockClient(captured),
      SELF_CONTEXT,
    );

    await provider.getValues({
      from: { toString: () => "2024-01-01T00:00:00Z" },
      to: { toString: () => "2024-01-01T01:00:00Z" },
      context: "self",
      pathSpecs: [
        {
          path: "navigation.speedOverGround",
          aggregate: "average",
          parameter: [],
        },
      ],
    } as any);

    assert.ok(captured[0].sql.includes("context = 'self'"));
  });

  it("passes through other vessel contexts unchanged", async () => {
    const captured: CapturedQuery[] = [];
    const provider = createHistoryProviderV2(
      makeMockClient(captured),
      SELF_CONTEXT,
    );

    const otherVessel = "vessels.urn:mrn:imo:mmsi:987654321";
    await provider.getValues({
      from: { toString: () => "2024-01-01T00:00:00Z" },
      to: { toString: () => "2024-01-01T01:00:00Z" },
      context: otherVessel,
      pathSpecs: [
        {
          path: "navigation.speedOverGround",
          aggregate: "average",
          parameter: [],
        },
      ],
    } as any);

    assert.ok(
      captured[0].sql.includes(`context = '${otherVessel}'`),
      `Expected query to use other vessel context, got: ${captured[0].sql}`,
    );
  });

  it("defaults to vessels.self in response when context omitted", async () => {
    const captured: CapturedQuery[] = [];
    const provider = createHistoryProviderV2(
      makeMockClient(captured),
      SELF_CONTEXT,
    );

    const result = await provider.getValues({
      from: { toString: () => "2024-01-01T00:00:00Z" },
      to: { toString: () => "2024-01-01T01:00:00Z" },
      pathSpecs: [
        {
          path: "navigation.speedOverGround",
          aggregate: "average",
          parameter: [],
        },
      ],
    } as any);

    assert.equal(result.context, "vessels.self");
    assert.ok(captured[0].sql.includes("context = 'self'"));
  });
});

describe("history-v2 navigation.position aggregate", () => {
  async function capturePositionSql(aggregate: string): Promise<string> {
    const captured: CapturedQuery[] = [];
    const provider = createHistoryProviderV2(
      makeMockClient(captured),
      SELF_CONTEXT,
    );

    await provider.getValues({
      from: { toString: () => "2024-01-01T00:00:00Z" },
      to: { toString: () => "2024-01-01T01:00:00Z" },
      resolution: 60,
      pathSpecs: [{ path: "navigation.position", aggregate, parameter: [] }],
    } as any);

    return captured[0].sql;
  }

  it("uses first(lat)/first(lon) for aggregate 'first'", async () => {
    const sql = await capturePositionSql("first");
    assert.ok(
      sql.includes("first(lat)") && sql.includes("first(lon)"),
      `Expected first(lat)/first(lon), got: ${sql}`,
    );
  });

  it("honors aggregate 'last' with last(lat)/last(lon)", async () => {
    const sql = await capturePositionSql("last");
    assert.ok(
      sql.includes("last(lat)") && sql.includes("last(lon)"),
      `Expected last(lat)/last(lon), got: ${sql}`,
    );
  });

  it("falls back to first for non-pair-preserving aggregates", async () => {
    for (const aggregate of ["average", "min", "max", "mid"]) {
      const sql = await capturePositionSql(aggregate);
      assert.ok(
        sql.includes("first(lat)") && sql.includes("first(lon)"),
        `Expected first(lat)/first(lon) for '${aggregate}', got: ${sql}`,
      );
    }
  });
});

describe("history-v2 navigation.position value shape", () => {
  // The History API's schema, and the other providers, hand a position out
  // as a [longitude, latitude] pair in GeoJSON order; a consumer written to
  // the docs reads it that way. A bucket without a fix is null.
  it("emits a [longitude, latitude] pair, null for a bucket without a fix", async () => {
    const client = {
      exec: async () => ({
        columns: [],
        dataset: [
          ["2024-01-01T00:00:00.000000Z", 60.17, 24.94],
          ["2024-01-01T00:01:00.000000Z", null, null],
          // The equator and the prime meridian are positions, not gaps.
          ["2024-01-01T00:02:00.000000Z", 0, 0],
          ["2024-01-01T00:03:00.000000Z", 51.48, 0],
        ],
        count: 4,
        timestamp: 0,
      }),
    } as any;
    const provider = createHistoryProviderV2(client, SELF_CONTEXT);

    const result = await provider.getValues({
      from: { toString: () => "2024-01-01T00:00:00Z" },
      to: { toString: () => "2024-01-01T01:00:00Z" },
      resolution: 60,
      pathSpecs: [
        { path: "navigation.position", aggregate: "first", parameter: [] },
      ],
    } as any);

    assert.deepEqual(result.data, [
      ["2024-01-01T00:00:00.000000Z", [24.94, 60.17]],
      ["2024-01-01T00:01:00.000000Z", null],
      ["2024-01-01T00:02:00.000000Z", [0, 0]],
      ["2024-01-01T00:03:00.000000Z", [0, 51.48]],
    ]);
  });
});

describe("history-v2 sample bucket guard", () => {
  it("rejects a resolution that would fabricate millions of FILL(NULL) rows", async () => {
    const captured: CapturedQuery[] = [];
    const provider = createHistoryProviderV2(
      makeMockClient(captured),
      SELF_CONTEXT,
    );

    // 60 days at 1s resolution = 5.18M buckets — over the 1M cap.
    await assert.rejects(
      provider.getValues({
        from: { toString: () => "2024-01-01T00:00:00Z" },
        to: { toString: () => "2024-03-01T00:00:00Z" },
        resolution: 1,
        pathSpecs: [
          { path: "navigation.position", aggregate: "first", parameter: [] },
        ],
      } as any),
      /sample buckets/,
    );
    // The guard must fire before any SQL reaches QuestDB.
    assert.equal(captured.length, 0);
  });

  it("allows the same range at a sane resolution", async () => {
    const captured: CapturedQuery[] = [];
    const provider = createHistoryProviderV2(
      makeMockClient(captured),
      SELF_CONTEXT,
    );

    await provider.getValues({
      from: { toString: () => "2024-01-01T00:00:00Z" },
      to: { toString: () => "2024-03-01T00:00:00Z" },
      resolution: 2600, // ~2000 buckets, the well-behaved-client budget
      pathSpecs: [
        { path: "navigation.position", aggregate: "first", parameter: [] },
      ],
    } as any);

    assert.equal(captured.length, 1);
    assert.ok(captured[0].sql.includes("SAMPLE BY 2600s"));
  });

  it("clamps fractional resolutions to 1s instead of SAMPLE BY 0s", async () => {
    const captured: CapturedQuery[] = [];
    const provider = createHistoryProviderV2(
      makeMockClient(captured),
      SELF_CONTEXT,
    );

    await provider.getValues({
      from: { toString: () => "2024-01-01T00:00:00Z" },
      to: { toString: () => "2024-01-01T01:00:00Z" },
      resolution: 0.5,
      pathSpecs: [
        {
          path: "navigation.speedOverGround",
          aggregate: "average",
          parameter: [],
        },
      ],
    } as any);

    // The mock returns no rows, so the string-table fallback also runs; both
    // queries must carry the clamped period, never `SAMPLE BY 0s`. Assert the
    // fallback actually fired, so this cannot pass by silently skipping it.
    const stringQuery = captured.find(({ sql }) => sql.includes("signalk_str"));
    assert.ok(stringQuery, "expected a string-table fallback query");
    for (const { sql } of captured) {
      assert.ok(
        sql.includes("SAMPLE BY 1s"),
        `expected SAMPLE BY 1s, got: ${sql}`,
      );
    }
  });

  it("caps the fabricated total across multiple sampled paths", async () => {
    const captured: CapturedQuery[] = [];
    const provider = createHistoryProviderV2(
      makeMockClient(captured),
      SELF_CONTEXT,
    );

    // 7 days at 1s = ~605K buckets per series: one series passes the 1M cap,
    // two series must not slip past it (1.21M fabricated rows total).
    await assert.rejects(
      provider.getValues({
        from: { toString: () => "2024-01-01T00:00:00Z" },
        to: { toString: () => "2024-01-08T00:00:00Z" },
        resolution: 1,
        pathSpecs: [
          { path: "navigation.position", aggregate: "first", parameter: [] },
          {
            path: "navigation.speedOverGround",
            aggregate: "average",
            parameter: [],
          },
        ],
      } as any),
      /sample buckets/,
    );
    assert.equal(captured.length, 0);
  });

  it("budgets the string-table fallback's second SAMPLE BY", async () => {
    // A non-numeric path costs two SAMPLE BY queries (numeric miss, then the
    // signalk_str fallback). Counting only the first would let a request of
    // boolean/string paths run at ~2x the cap this guard exists to enforce.
    // 7 days at 1s = ~605k buckets: one query fits under 1M, two do not.
    const captured: CapturedQuery[] = [];
    const provider = createHistoryProviderV2(
      makeMockClient(captured),
      SELF_CONTEXT,
    );

    await assert.rejects(
      provider.getValues({
        from: { toString: () => "2024-01-01T00:00:00Z" },
        to: { toString: () => "2024-01-08T00:00:00Z" },
        resolution: 1,
        pathSpecs: [
          {
            path: "electrical.switches.bilgePump.state",
            aggregate: "first",
            parameter: [],
          },
        ],
      } as any),
      /sample buckets/,
    );
    assert.equal(captured.length, 0, "must reject before querying QuestDB");
  });

  it("does not double-count navigation.position, which never falls back", async () => {
    // Position is served by its own table, so it costs exactly one query —
    // budgeting it as two would reject requests that are actually fine.
    const captured: CapturedQuery[] = [];
    const provider = createHistoryProviderV2(
      makeMockClient(captured),
      SELF_CONTEXT,
    );

    await provider.getValues({
      from: { toString: () => "2024-01-01T00:00:00Z" },
      to: { toString: () => "2024-01-08T00:00:00Z" },
      resolution: 1,
      pathSpecs: [
        { path: "navigation.position", aggregate: "first", parameter: [] },
      ],
    } as any);

    assert.ok(captured.length >= 1, "expected the position query to run");
  });

  it("counts a moving average and middle_index as sampled columns", async () => {
    // A moving average runs over resolution buckets and middle_index picks
    // one row per bucket, so the cap applies to them as it does to average.
    for (const [aggregate, parameter] of [
      ["sma", ["5"]],
      ["ema", ["0.2"]],
      ["middle_index", []],
    ] as [string, string[]][]) {
      const captured: CapturedQuery[] = [];
      const provider = createHistoryProviderV2(
        makeMockClient(captured),
        SELF_CONTEXT,
      );

      await assert.rejects(
        provider.getValues({
          from: { toString: () => "2024-01-01T00:00:00Z" },
          to: { toString: () => "2024-03-01T00:00:00Z" },
          resolution: 1,
          pathSpecs: [
            { path: "navigation.speedOverGround", aggregate, parameter },
          ],
        } as any),
        /sample buckets/,
        `expected the cap to reject '${aggregate}'`,
      );
      assert.equal(captured.length, 0, `'${aggregate}' queried before the cap`);
    }
  });
});

describe("history-v2 aggregation method", () => {
  it("rejects an unknown method before any query", async () => {
    const captured: CapturedQuery[] = [];
    const provider = createHistoryProviderV2(
      makeMockClient(captured),
      SELF_CONTEXT,
    );

    for (const path of ["navigation.speedOverGround", "navigation.position"]) {
      await assert.rejects(
        provider.getValues({
          from: { toString: () => "2024-01-01T00:00:00Z" },
          to: { toString: () => "2024-01-01T01:00:00Z" },
          resolution: 60,
          pathSpecs: [
            {
              path: "navigation.headingTrue",
              aggregate: "last",
              parameter: [],
            },
            { path, aggregate: "median", parameter: [] },
          ],
        } as any),
        new RegExp(`${path}:median — unknown aggregation method`),
      );
    }
    assert.equal(captured.length, 0, "must reject before querying QuestDB");
  });

  it("answers avg, as KIP asks for it, with average", async () => {
    const captured: string[] = [];
    const provider = createHistoryProviderV2(
      {
        exec: async (sql: string) => {
          captured.push(sql);
          return {
            columns: [
              { name: "ts", type: "TIMESTAMP" },
              { name: "value", type: "DOUBLE" },
            ],
            dataset: [["2024-01-01T00:00:00.000000Z", 4.2]],
            count: 1,
            timestamp: 0,
          };
        },
      } as any,
      SELF_CONTEXT,
    );

    const { values, data } = await provider.getValues({
      from: { toString: () => "2024-01-01T00:00:00Z" },
      to: { toString: () => "2024-01-01T01:00:00Z" },
      resolution: 60,
      pathSpecs: [
        {
          path: "navigation.speedOverGround",
          aggregate: "avg",
          parameter: [],
        },
      ],
    } as any);

    assert.match(captured[0] ?? "", /avg\(value\)/);
    assert.equal(values[0]?.method, "average");
    assert.equal(data[0]?.[1], 4.2);
  });
});

describe("history-v2 string-table fallback", () => {
  // Values live in `signalk` (numeric) or `signalk_str` (strings, and
  // booleans stored as "true"/"false" since #79). getValues only ever queried
  // the numeric table, so every non-numeric path was listed by getPaths but
  // returned no data at all.
  function mockClient(
    captured: CapturedQuery[],
    responder: (sql: string) => unknown[][],
  ) {
    return {
      exec: async (sql: string) => {
        captured.push({ sql });
        const dataset = responder(sql);
        return { columns: [], dataset, count: dataset.length, timestamp: 0 };
      },
    } as any;
  }

  const query = (path: string, extra: Record<string, unknown> = {}): any => {
    const { aggregate = "first", ...rest } = extra;
    return {
      from: { toString: () => "2024-01-01T00:00:00Z" },
      to: { toString: () => "2024-01-01T01:00:00Z" },
      context: "self",
      pathSpecs: [{ path, aggregate, parameter: [] }],
      ...rest,
    };
  };

  it("serves a boolean path from signalk_str", async () => {
    const captured: CapturedQuery[] = [];
    const provider = createHistoryProviderV2(
      mockClient(captured, (sql) =>
        sql.includes("signalk_str")
          ? [["2024-01-01T00:00:01.000000Z", "true"]]
          : [],
      ),
      SELF_CONTEXT,
    );

    const result = await provider.getValues(
      query("watermaker.brineomatic.high_pressure_pump_on"),
    );

    assert.deepEqual(result.data, [["2024-01-01T00:00:01.000000Z", "true"]]);
    assert.ok(captured.some((c) => c.sql.includes("signalk_str")));
  });

  it("does not query the string table when numeric data exists", async () => {
    const captured: CapturedQuery[] = [];
    const provider = createHistoryProviderV2(
      mockClient(captured, () => [["2024-01-01T00:00:01.000000Z", 4.2]]),
      SELF_CONTEXT,
    );

    const result = await provider.getValues(
      query("environment.depth.belowKeel"),
    );

    assert.deepEqual(result.data, [["2024-01-01T00:00:01.000000Z", 4.2]]);
    assert.ok(
      !captured.some((c) => c.sql.includes("signalk_str")),
      "numeric paths must not pay for a second query",
    );
  });

  it("falls back when SAMPLE BY fabricated only FILL(NULL) rows", async () => {
    // A downsampled numeric query returns a row per bucket even with no data,
    // so emptiness has to be judged on values, not row count.
    const captured: CapturedQuery[] = [];
    const provider = createHistoryProviderV2(
      mockClient(captured, (sql) =>
        sql.includes("signalk_str")
          ? [["2024-01-01T00:00:00.000000Z", "false"]]
          : [
              ["2024-01-01T00:00:00.000000Z", null],
              ["2024-01-01T00:10:00.000000Z", null],
            ],
      ),
      SELF_CONTEXT,
    );

    const result = await provider.getValues(
      query("electrical.switches.bilgePump.state", { resolution: 600 }),
    );

    assert.deepEqual(result.data, [["2024-01-01T00:00:00.000000Z", "false"]]);
  });

  it("reports last() as the method actually applied when downsampling", async () => {
    // The response's `method` labels the series for consumers like Grafana;
    // echoing the requested "average" would name an aggregate that never ran.
    const captured: CapturedQuery[] = [];
    const provider = createHistoryProviderV2(
      mockClient(captured, (sql) =>
        sql.includes("signalk_str")
          ? [["2024-01-01T00:00:00.000000Z", "on"]]
          : [],
      ),
      SELF_CONTEXT,
    );

    const result = await provider.getValues(
      query("navigation.state", { resolution: 600, aggregate: "average" }),
    );

    assert.equal(result.values[0].method, "last");
  });

  it("applies first() to text when first is requested", async () => {
    const captured: CapturedQuery[] = [];
    const provider = createHistoryProviderV2(
      mockClient(captured, (sql) =>
        sql.includes("signalk_str")
          ? [["2024-01-01T00:00:00.000000Z", "on"]]
          : [],
      ),
      SELF_CONTEXT,
    );

    const result = await provider.getValues(
      query("navigation.state", { resolution: 600, aggregate: "first" }),
    );

    assert.equal(result.values[0].method, "first");
    const strSql = captured.find((c) => c.sql.includes("signalk_str"))!.sql;
    assert.ok(
      strSql.includes("first(value_str) as value_str"),
      `expected first() on the string table, got: ${strSql}`,
    );
  });

  it("keeps the requested method for raw (non-downsampled) string reads", async () => {
    // Without a resolution no aggregate is applied at all, so nothing is
    // being misreported and the caller's choice stands.
    const provider = createHistoryProviderV2(
      mockClient([], (sql) =>
        sql.includes("signalk_str")
          ? [["2024-01-01T00:00:00.000000Z", "on"]]
          : [],
      ),
      SELF_CONTEXT,
    );

    const result = await provider.getValues(query("navigation.state"));
    assert.equal(result.values[0].method, "first");
  });

  it("replays a tagged boolean as a boolean, matching v1", async () => {
    // The same path must not read `true` through v1 and `"true"` through v2.
    const provider = createHistoryProviderV2(
      mockClient([], (sql) =>
        sql.includes("signalk_str")
          ? [["2024-01-01T00:00:00.000000Z", "true", "boolean"]]
          : [],
      ),
      SELF_CONTEXT,
    );

    const result = await provider.getValues(
      query("electrical.switches.bilgePump.state"),
    );
    assert.equal(result.data[0][1], true);
  });

  it('leaves an untagged "true" as text', async () => {
    // A path whose value genuinely is the word "true" carries no tag, as do
    // all rows written before value_kind existed.
    const provider = createHistoryProviderV2(
      mockClient([], (sql) =>
        sql.includes("signalk_str")
          ? [["2024-01-01T00:00:00.000000Z", "true", null]]
          : [],
      ),
      SELF_CONTEXT,
    );

    const result = await provider.getValues(query("navigation.state"));
    assert.equal(result.data[0][1], "true");
  });

  it("degrades to text when value_kind is not migrated yet", async () => {
    // A read racing ensureTables(), or an external QuestDB, must not lose the
    // whole response to "Invalid column: value_kind".
    const captured: CapturedQuery[] = [];
    const provider = createHistoryProviderV2(
      mockClient(captured, (sql) => {
        if (sql.includes("value_kind") && !sql.includes("NULL as value_kind")) {
          throw new Error(
            "QuestDB query failed (400): Invalid column: value_kind",
          );
        }
        return sql.includes("signalk_str")
          ? [["2024-01-01T00:00:00.000000Z", "true", null]]
          : [];
      }),
      SELF_CONTEXT,
    );

    const result = await provider.getValues(query("some.path"));
    assert.equal(result.data[0][1], "true");
  });

  it("degrades a downsampled read without aggregating a bare NULL", async () => {
    // QuestDB rejects first(NULL) and last(NULL) ("NullConstant cannot be
    // cast to SymbolFunction"), so the degraded kind stays a plain literal.
    const captured: CapturedQuery[] = [];
    const provider = createHistoryProviderV2(
      mockClient(captured, (sql) => {
        if (/\bvalue_kind\)/.test(sql)) {
          throw new Error(
            "QuestDB query failed (400): Invalid column: value_kind",
          );
        }
        return sql.includes("signalk_str")
          ? [["2024-01-01T00:00:00.000000Z", "on", null, "on", null, "x"]]
          : [];
      }),
      SELF_CONTEXT,
    );

    const result = await provider.getValues(
      query("navigation.state", { resolution: 600, aggregate: "first" }),
    );

    const retry = captured.at(-1)!.sql;
    assert.ok(
      retry.includes("signalk_str") && !/(first|last)\(NULL\)/.test(retry),
      `expected no aggregate over NULL, got: ${retry}`,
    );
    assert.equal(result.data[0][1], "on");
  });

  it("aggregates a downsampled string path with last(), not avg()", async () => {
    const captured: CapturedQuery[] = [];
    const provider = createHistoryProviderV2(
      mockClient(captured, (sql) =>
        sql.includes("signalk_str")
          ? [["2024-01-01T00:00:00.000000Z", "on"]]
          : [],
      ),
      SELF_CONTEXT,
    );

    await provider.getValues(query("navigation.state", { resolution: 600 }));

    const strSql = captured.find((c) => c.sql.includes("signalk_str"))!.sql;
    assert.ok(
      strSql.includes("last(value_str)"),
      `expected last(value_str), got: ${strSql}`,
    );
    assert.ok(!strSql.includes("avg("));
  });
});

describe("history-v2 path and context discovery", () => {
  type QueryClientArg = Parameters<typeof createHistoryProviderV2>[0];
  type RangeArg = Parameters<
    ReturnType<typeof createHistoryProviderV2>["getPaths"]
  >[0];

  function captureClient(captured: CapturedQuery[]): QueryClientArg {
    return {
      exec: async (sql: string) => {
        captured.push({ sql });
        return { columns: [], dataset: [], count: 0, timestamp: 0 };
      },
    } as unknown as QueryClientArg;
  }

  const range: RangeArg = {
    from: Temporal.Instant.from("2024-01-01T00:00:00Z"),
    to: Temporal.Instant.from("2024-01-01T01:00:00Z"),
  };

  it("advertises navigation.position in getPaths", async () => {
    // The track table has no `path` column, so it was omitted entirely:
    // getValues served the position series while getPaths never listed it,
    // leaving clients unable to discover the one series they most want.
    const captured: CapturedQuery[] = [];
    const provider = createHistoryProviderV2(
      captureClient(captured),
      SELF_CONTEXT,
    );

    await provider.getPaths(range);

    assert.ok(
      captured[0].sql.includes("signalk_position"),
      `getPaths must consult the track table, got: ${captured[0].sql}`,
    );
    assert.ok(captured[0].sql.includes("'navigation.position'"));
  });

  it("includes the track table in getContexts", async () => {
    // A vessel can be position-only (an AIS target whose other paths are
    // filtered out), and would otherwise be invisible.
    const captured: CapturedQuery[] = [];
    const provider = createHistoryProviderV2(
      captureClient(captured),
      SELF_CONTEXT,
    );

    await provider.getContexts(range);

    assert.ok(
      captured[0].sql.includes("signalk_position"),
      `getContexts must consult the track table, got: ${captured[0].sql}`,
    );
  });

  it("answers getContexts with LATEST ON, not a DISTINCT scan", async () => {
    // Callers probe from the epoch; DISTINCT read every row in range and took
    // >30s per probe on a 2-billion-row install, where LATEST ON stops once
    // each known context has been seen.
    const captured: CapturedQuery[] = [];
    const provider = createHistoryProviderV2(
      captureClient(captured),
      SELF_CONTEXT,
    );

    await provider.getContexts(range);

    const sql = captured[0].sql;
    assert.ok(!sql.includes("DISTINCT"), `expected no DISTINCT, got: ${sql}`);
    for (const table of ["signalk", "signalk_str", "signalk_position"]) {
      assert.match(
        sql,
        new RegExp(
          `FROM ${table} WHERE ts >= '[^']+' AND ts <= '[^']+' LATEST ON ts PARTITION BY context\\)`,
        ),
        `expected a range-filtered LATEST ON over ${table}`,
      );
    }
  });
});

describe("history-v2 sourceRef filtering", () => {
  // The server delivers `paths=<path>|<sourceRef>` (signalk-server #2737) as
  // PathSpec.sourceRef. Filtering happens in SQL — the rows carry a `source`
  // column since the same-named migration — and the spec's sourceRef is
  // echoed in the response metadata so a caller can tell the columns apart.
  function mockClient(
    captured: CapturedQuery[],
    responder: (sql: string) => unknown[][],
  ) {
    return {
      exec: async (sql: string) => {
        captured.push({ sql });
        const dataset = responder(sql);
        return { columns: [], dataset, count: dataset.length, timestamp: 0 };
      },
    } as any;
  }

  const range = {
    from: { toString: () => "2024-01-01T00:00:00Z" },
    to: { toString: () => "2024-01-01T01:00:00Z" },
    context: "self",
  };

  it("adds a source clause when the spec carries a sourceRef", async () => {
    const captured: CapturedQuery[] = [];
    const provider = createHistoryProviderV2(
      mockClient(captured, () => [["2024-01-01T00:00:01.000000Z", 4.2]]),
      SELF_CONTEXT,
    );

    await provider.getValues({
      ...range,
      pathSpecs: [
        {
          path: "navigation.speedOverGround",
          aggregate: "average",
          parameter: [],
          sourceRef: "n2k-on-ve.can0.115",
        },
      ],
    } as any);

    assert.ok(
      captured[0].sql.includes("AND source = 'n2k-on-ve.can0.115'"),
      `expected a source filter, got: ${captured[0].sql}`,
    );
  });

  it("omits the source clause when no sourceRef is given", async () => {
    const captured: CapturedQuery[] = [];
    const provider = createHistoryProviderV2(
      mockClient(captured, () => [["2024-01-01T00:00:01.000000Z", 4.2]]),
      SELF_CONTEXT,
    );

    await provider.getValues({
      ...range,
      pathSpecs: [
        {
          path: "navigation.speedOverGround",
          aggregate: "average",
          parameter: [],
        },
      ],
    } as any);

    assert.ok(
      !captured[0].sql.includes("source ="),
      `expected no source filter, got: ${captured[0].sql}`,
    );
  });

  it("filters the position table by source too", async () => {
    const captured: CapturedQuery[] = [];
    const provider = createHistoryProviderV2(
      mockClient(captured, () => [["2024-01-01T00:00:01.000000Z", 60.1, 24.9]]),
      SELF_CONTEXT,
    );

    await provider.getValues({
      ...range,
      pathSpecs: [
        {
          path: "navigation.position",
          aggregate: "first",
          parameter: [],
          sourceRef: "gps.main",
        },
      ],
    } as any);

    assert.ok(
      captured[0].sql.includes("signalk_position") &&
        captured[0].sql.includes("AND source = 'gps.main'"),
      `expected a source-filtered position query, got: ${captured[0].sql}`,
    );
  });

  it("keeps the source clause on the string-table fallback", async () => {
    const captured: CapturedQuery[] = [];
    const provider = createHistoryProviderV2(
      mockClient(captured, (sql) =>
        sql.includes("signalk_str")
          ? [["2024-01-01T00:00:01.000000Z", "true"]]
          : [],
      ),
      SELF_CONTEXT,
    );

    await provider.getValues({
      ...range,
      pathSpecs: [
        {
          path: "switches.bilge.state",
          aggregate: "first",
          parameter: [],
          sourceRef: "n2k-on-ve.can0.42",
        },
      ],
    } as any);

    const fallback = captured.find((c) => c.sql.includes("signalk_str"));
    assert.ok(fallback, "expected the string-table fallback to run");
    assert.ok(
      fallback.sql.includes("AND source = 'n2k-on-ve.can0.42'"),
      `fallback must keep the source filter, got: ${fallback.sql}`,
    );
  });

  it("echoes the sourceRef in the values metadata", async () => {
    const provider = createHistoryProviderV2(
      mockClient([], () => [["2024-01-01T00:00:01.000000Z", 4.2]]),
      SELF_CONTEXT,
    );

    const result = await provider.getValues({
      ...range,
      pathSpecs: [
        {
          path: "navigation.speedOverGround",
          aggregate: "average",
          parameter: [],
          sourceRef: "gps.main",
        },
        {
          path: "navigation.speedOverGround",
          aggregate: "average",
          parameter: [],
        },
      ],
    } as any);

    // signalk-server #2817 renamed the RESPONSE-side field to `$source`
    // while the request-side PathSpec kept `sourceRef`. Emitting the old key
    // left consumers unable to tell the columns apart.
    assert.equal(result.values[0].$source, "gps.main");
    assert.ok(
      !("$source" in result.values[1]),
      "an unfiltered spec must not grow a $source",
    );
    assert.ok(
      !("sourceRef" in result.values[0]),
      "the pre-#2817 key must not linger alongside $source",
    );
  });

  it("serves the same path from two sources as two distinct columns", async () => {
    // sourceRef filtering is what makes the same path twice in one request
    // meaningful; keyed by path the second spec's rows would overwrite the
    // first's and both columns would show the same series.
    const provider = createHistoryProviderV2(
      mockClient([], (sql) => {
        if (sql.includes("source = 'gps.main'"))
          return [["2024-01-01T00:00:01.000000Z", 1.1]];
        if (sql.includes("source = 'gps.backup'"))
          return [["2024-01-01T00:00:01.000000Z", 2.2]];
        return [];
      }),
      SELF_CONTEXT,
    );

    const result = await provider.getValues({
      ...range,
      pathSpecs: [
        {
          path: "navigation.speedOverGround",
          aggregate: "average",
          parameter: [],
          sourceRef: "gps.main",
        },
        {
          path: "navigation.speedOverGround",
          aggregate: "average",
          parameter: [],
          sourceRef: "gps.backup",
        },
      ],
    } as any);

    assert.deepEqual(result.data, [["2024-01-01T00:00:01.000000Z", 1.1, 2.2]]);
  });

  it("rejects a sourceRef that is not a safe identifier", async () => {
    const provider = createHistoryProviderV2(
      mockClient([], () => []),
      SELF_CONTEXT,
    );

    await assert.rejects(() =>
      provider.getValues({
        ...range,
        pathSpecs: [
          {
            path: "navigation.speedOverGround",
            aggregate: "average",
            parameter: [],
            sourceRef: "x'; DROP TABLE signalk",
          },
        ],
      } as any),
    );
  });
});

/** Mock whose responses depend on the SQL, so DISTINCT can be answered. */
function makeSourceAwareClient(
  captured: CapturedQuery[],
  sourcesByTable: Record<string, (string | null)[]>,
  dataRows: [string, unknown][] = [],
) {
  return {
    exec: async (sql: string) => {
      captured.push({ sql });
      if (/SELECT DISTINCT source FROM (\w+)/.test(sql)) {
        const table = /FROM (\w+)/.exec(sql)![1];
        const list = sourcesByTable[table];
        if (list === undefined)
          throw new Error(`table does not exist: ${table}`);
        return {
          columns: [],
          dataset: list.map((s) => [s]),
          count: list.length,
          timestamp: 0,
        };
      }
      return {
        columns: [],
        dataset: dataRows.map(([ts, v]) => [ts, v]),
        count: dataRows.length,
        timestamp: 0,
      };
    },
  } as any;
}

describe("history-v2 sourcePolicy=all", () => {
  const RANGE = {
    from: { toString: () => "2024-01-01T00:00:00Z" },
    to: { toString: () => "2024-01-01T01:00:00Z" },
  };
  const SPEC = {
    path: "navigation.speedOverGround",
    aggregate: "average",
    parameter: [],
  };

  it("is inert until the operator enables it", async () => {
    const captured: CapturedQuery[] = [];
    // Third argument omitted = disabled, which is the shipped default.
    const provider = createHistoryProviderV2(
      makeSourceAwareClient(captured, { signalk: ["gps.main", "gps.aux"] }),
      SELF_CONTEXT,
    );

    const result = await provider.getValues({
      ...RANGE,
      sourcePolicy: "all",
      pathSpecs: [SPEC],
    } as any);

    assert.equal(result.values.length, 1, "must not expand while disabled");
    assert.ok(!("$source" in result.values[0]));
    assert.ok(
      !captured.some((c) => /SELECT DISTINCT source/.test(c.sql)),
      "a disabled provider must not even probe for sources",
    );
  });

  it("expands one path into one column per source when enabled", async () => {
    const captured: CapturedQuery[] = [];
    const provider = createHistoryProviderV2(
      makeSourceAwareClient(captured, {
        signalk: ["gps.aux", "gps.main"],
        signalk_str: [],
      }),
      SELF_CONTEXT,
      true,
    );

    const result = await provider.getValues({
      ...RANGE,
      sourcePolicy: "all",
      pathSpecs: [SPEC],
    } as any);

    assert.deepEqual(
      result.values.map((v) => v.$source),
      ["gps.aux", "gps.main"],
      "one column per source, named sources sorted for stable order",
    );
    // Each column must be FILTERED to its own source, or every column would
    // carry identical merged data under different labels.
    assert.ok(captured.some((c) => /source = 'gps.main'/.test(c.sql)));
    assert.ok(captured.some((c) => /source = 'gps.aux'/.test(c.sql)));
  });

  // The data array must be as wide as `values`. Assembling rows against the
  // REQUESTED spec count instead of the expanded column count leaves every
  // expanded column without a slot — the metadata promises N series and the
  // rows carry one.
  it("gives every expanded column its own slot in each data row", async () => {
    const captured: CapturedQuery[] = [];
    const provider = createHistoryProviderV2(
      makeSourceAwareClient(
        captured,
        { signalk: ["gps.aux", "gps.main"], signalk_str: [] },
        [
          ["2024-01-01T00:00:00.000Z", 1.5],
          ["2024-01-01T00:00:01.000Z", 2.5],
        ],
      ),
      SELF_CONTEXT,
      true,
    );

    const result = await provider.getValues({
      ...RANGE,
      sourcePolicy: "all",
      pathSpecs: [SPEC],
    } as any);

    assert.equal(result.values.length, 2);
    assert.ok(result.data.length > 0, "expected data rows");
    for (const row of result.data) {
      assert.equal(
        row.length - 1,
        result.values.length,
        `row has ${row.length - 1} value slots for ${result.values.length} columns`,
      );
    }
  });

  it("leaves an explicit sourceRef as a filter, not an expansion", async () => {
    const captured: CapturedQuery[] = [];
    const provider = createHistoryProviderV2(
      makeSourceAwareClient(captured, { signalk: ["gps.main", "gps.aux"] }),
      SELF_CONTEXT,
      true,
    );

    const result = await provider.getValues({
      ...RANGE,
      sourcePolicy: "all",
      pathSpecs: [{ ...SPEC, sourceRef: "gps.main" }],
    } as any);

    assert.equal(result.values.length, 1);
    assert.equal(result.values[0].$source, "gps.main");
    assert.ok(
      !captured.some((c) => /SELECT DISTINCT source/.test(c.sql)),
      "an explicit source needs no discovery",
    );
  });

  it("does nothing without the policy, even when enabled", async () => {
    const captured: CapturedQuery[] = [];
    const provider = createHistoryProviderV2(
      makeSourceAwareClient(captured, { signalk: ["gps.main", "gps.aux"] }),
      SELF_CONTEXT,
      true,
    );

    const result = await provider.getValues({
      ...RANGE,
      pathSpecs: [SPEC],
    } as any);

    assert.equal(result.values.length, 1);
    assert.ok(!("$source" in result.values[0]));
  });

  it("treats an unrecognised policy as absent", async () => {
    const captured: CapturedQuery[] = [];
    const provider = createHistoryProviderV2(
      makeSourceAwareClient(captured, { signalk: ["gps.main", "gps.aux"] }),
      SELF_CONTEXT,
      true,
    );

    const result = await provider.getValues({
      ...RANGE,
      sourcePolicy: "none",
      pathSpecs: [SPEC],
    } as any);

    assert.equal(result.values.length, 1, "only 'all' expands");
    assert.ok(!("$source" in result.values[0]));
    assert.ok(
      !captured.some((c) => /SELECT DISTINCT source/.test(c.sql)),
      "an unknown policy must not probe for sources",
    );
  });

  // The per-path cap alone is not enough: many paths at many sources each is
  // hundreds of queries from one request.
  it("refuses a request whose total expansion is too wide", async () => {
    const captured: CapturedQuery[] = [];
    const eight = ["s1", "s2", "s3", "s4", "s5", "s6", "s7", "s8"];
    const provider = createHistoryProviderV2(
      makeSourceAwareClient(captured, { signalk: eight, signalk_str: [] }),
      SELF_CONTEXT,
      true,
    );

    // 9 paths x 8 sources = 72 columns, past the 64 request ceiling.
    const specs = Array.from({ length: 9 }, (_, i) => ({
      path: `nav.p${i}`,
      aggregate: "average",
      parameter: [],
    }));

    await assert.rejects(
      () =>
        provider.getValues({
          ...RANGE,
          sourcePolicy: "all",
          pathSpecs: specs,
        } as any),
      /expands these paths into 72 columns/,
    );
  });

  // Discovery is a query per path per table, so a request far past the
  // ceiling must be rejected BEFORE issuing hundreds of DISTINCT probes.
  it("stops probing once the column budget is blown", async () => {
    const captured: CapturedQuery[] = [];
    const eight = ["s1", "s2", "s3", "s4", "s5", "s6", "s7", "s8"];
    const provider = createHistoryProviderV2(
      makeSourceAwareClient(captured, { signalk: eight, signalk_str: [] }),
      SELF_CONTEXT,
      true,
    );
    const specs = Array.from({ length: 100 }, (_, i) => ({
      path: `nav.p${i}`,
      aggregate: "average",
      parameter: [],
    }));

    await assert.rejects(
      () =>
        provider.getValues({
          ...RANGE,
          sourcePolicy: "all",
          pathSpecs: specs,
        } as any),
      /more than 64 columns/,
    );

    const probes = captured.filter((c) =>
      /SELECT DISTINCT source/.test(c.sql),
    ).length;
    // 100 paths x 2 tables would be 200 if discovery ran to completion.
    assert.ok(
      probes < 40,
      `issued ${probes} discovery probes before giving up`,
    );
  });

  // The two value tables migrate independently, so `signalk` can have a
  // `source` column while `signalk_str` does not. Expansion is driven by
  // whichever table answered and then applied to both, so the string fallback
  // carried `AND source = '...'` into a table with no such column and failed
  // the WHOLE request — verified against a live QuestDB.
  it("degrades the string fallback when only signalk_str lacks source", async () => {
    const warnings: string[] = [];
    const captured: CapturedQuery[] = [];
    const client = {
      exec: async (sql: string) => {
        captured.push({ sql });
        if (/DISTINCT source FROM signalk_str/.test(sql)) {
          throw new Error("Invalid column: source");
        }
        if (/DISTINCT source FROM signalk/.test(sql)) {
          return {
            columns: [],
            dataset: [["gps.main"]],
            count: 1,
            timestamp: 0,
          };
        }
        // The numeric table holds nothing, forcing the string fallback.
        if (/FROM signalk WHERE/.test(sql)) {
          return { columns: [], dataset: [], count: 0, timestamp: 0 };
        }
        // The string table rejects any query carrying a source predicate.
        if (/FROM signalk_str/.test(sql) && /source/.test(sql)) {
          throw new Error("Invalid column: source");
        }
        return {
          columns: [],
          dataset: [["2024-01-01T00:00:00.000Z", "docked", null]],
          count: 1,
          timestamp: 0,
        };
      },
    } as any;

    const provider = createHistoryProviderV2(client, SELF_CONTEXT, true, (m) =>
      warnings.push(m),
    );

    const result = await provider.getValues({
      ...RANGE,
      sourcePolicy: "all",
      pathSpecs: [
        { path: "navigation.state", aggregate: "last", parameter: [] },
      ],
    } as any);

    // The request succeeds rather than failing outright...
    assert.equal(result.values.length, 1);
    assert.deepEqual(result.data, [["2024-01-01T00:00:00.000Z", "docked"]]);
    // ...and the column withdraws its $source claim, because the rows it
    // returned were never filtered by source.
    assert.ok(
      !("$source" in result.values[0]),
      "unfiltered rows must not be labelled as one source's",
    );
    assert.ok(
      warnings.some((w) => /signalk_str has no 'source'/.test(w)),
      "the degradation must be reported",
    );
  });

  it("gives unattributed rows their own column, ordered last", async () => {
    const captured: CapturedQuery[] = [];
    const provider = createHistoryProviderV2(
      makeSourceAwareClient(captured, {
        signalk: [null, "gps.main"],
        signalk_str: [],
      }),
      SELF_CONTEXT,
      true,
    );

    const result = await provider.getValues({
      ...RANGE,
      sourcePolicy: "all",
      pathSpecs: [SPEC],
    } as any);

    assert.equal(result.values.length, 2);
    assert.equal(result.values[0].$source, "gps.main");
    assert.ok(
      !("$source" in result.values[1]),
      "the unattributed column carries no source claim",
    );
    // The unattributed column must select `source IS NULL`, NOT run unfiltered.
    // An unfiltered query returns EVERY source's rows, so the "no source"
    // column silently duplicates all the others — verified against a live
    // QuestDB, where it returned 60 rows instead of its own 20.
    const dataQueries = captured.filter(
      (c) => !/DISTINCT source/.test(c.sql) && /FROM signalk\b/.test(c.sql),
    );
    assert.ok(
      dataQueries.some((c) => /AND source IS NULL/.test(c.sql)),
      "the unattributed column must filter on source IS NULL",
    );
    assert.equal(
      dataQueries.filter(
        (c) =>
          !/AND source = /.test(c.sql) && !/AND source IS NULL/.test(c.sql),
      ).length,
      0,
      "no expanded column may run without a source predicate",
    );
    assert.ok(
      !dataQueries.some((c) => /source = 'null'/.test(c.sql)),
      "a null source must never become the literal string 'null'",
    );
  });

  it("falls back to a single column when nothing was recorded in range", async () => {
    const captured: CapturedQuery[] = [];
    const provider = createHistoryProviderV2(
      makeSourceAwareClient(captured, { signalk: [], signalk_str: [] }),
      SELF_CONTEXT,
      true,
    );

    const result = await provider.getValues({
      ...RANGE,
      sourcePolicy: "all",
      pathSpecs: [SPEC],
    } as any);

    assert.equal(result.values.length, 1, "the path must not vanish");
    assert.ok(!("$source" in result.values[0]));
  });

  // A legacy table with no `source` column must not make expansion quietly
  // do nothing: the request still succeeds with one merged column, but the
  // operator is told why, naming the column and the table.
  it("warns, rather than silently degrading, on a missing source column", async () => {
    const warnings: string[] = [];
    const client = {
      exec: async (sql: string) => {
        if (/DISTINCT source/.test(sql)) {
          throw new Error("Invalid column: source");
        }
        return { columns: [], dataset: [], count: 0, timestamp: 0 };
      },
    } as any;
    const provider = createHistoryProviderV2(client, SELF_CONTEXT, true, (m) =>
      warnings.push(m),
    );

    const result = await provider.getValues({
      ...RANGE,
      sourcePolicy: "all",
      pathSpecs: [SPEC],
    } as any);

    assert.equal(result.values.length, 1, "still answers, unexpanded");
    assert.ok(warnings.length > 0, "the degradation must not be silent");
    assert.match(warnings[0], /source/);
    assert.match(warnings[0], /signalk/, "the warning names the table");
  });

  // A timeout or 5xx is NOT "no sources". Reporting it as an empty result
  // would hand back a plausible single column built on a failure nobody saw.
  it("propagates a real query failure instead of reporting no sources", async () => {
    const client = {
      exec: async (sql: string) => {
        if (/DISTINCT source/.test(sql)) {
          throw new Error("connection reset by peer");
        }
        return { columns: [], dataset: [], count: 0, timestamp: 0 };
      },
    } as any;
    const provider = createHistoryProviderV2(client, SELF_CONTEXT, true);

    await assert.rejects(
      () =>
        provider.getValues({
          ...RANGE,
          sourcePolicy: "all",
          pathSpecs: [SPEC],
        } as any),
      /connection reset/,
    );
  });

  // A table that does not exist yet (no string values recorded) is normal,
  // not a schema fault, and must not produce a warning.
  it("stays quiet when a value table simply does not exist", async () => {
    const warnings: string[] = [];
    const client = {
      exec: async (sql: string) => {
        if (/DISTINCT source FROM signalk_str/.test(sql)) {
          throw new Error("table does not exist [table=signalk_str]");
        }
        if (/DISTINCT source/.test(sql)) {
          return {
            columns: [],
            dataset: [["gps.main"]],
            count: 1,
            timestamp: 0,
          };
        }
        return { columns: [], dataset: [], count: 0, timestamp: 0 };
      },
    } as any;
    const provider = createHistoryProviderV2(client, SELF_CONTEXT, true, (m) =>
      warnings.push(m),
    );

    const result = await provider.getValues({
      ...RANGE,
      sourcePolicy: "all",
      pathSpecs: [SPEC],
    } as any);

    assert.equal(result.values[0].$source, "gps.main");
    assert.equal(warnings.length, 0, "an absent table is not a fault");
  });

  // A STORED sourceRef need not satisfy the identifier guard — "tcp://gw:2000"
  // is an ordinary Signal K source containing characters the guard rejects.
  // Letting it reach the query builder throws and takes the WHOLE request
  // down, so expansion would break a query that works today.
  it("skips a source whose name cannot be used as a filter", async () => {
    const warnings: string[] = [];
    const captured: CapturedQuery[] = [];
    const provider = createHistoryProviderV2(
      makeSourceAwareClient(captured, {
        signalk: ["gps.main", "tcp://gw:2000"],
        signalk_str: [],
      }),
      SELF_CONTEXT,
      true,
      (m) => warnings.push(m),
    );

    const result = await provider.getValues({
      ...RANGE,
      sourcePolicy: "all",
      pathSpecs: [SPEC],
    } as any);

    assert.deepEqual(
      result.values.map((v) => v.$source),
      ["gps.main"],
      "the usable source still expands",
    );
    assert.ok(
      warnings.some((w) => w.includes("tcp://gw:2000")),
      "the skipped source must be reported",
    );
  });

  it("keeps the path as one column when every source is unusable", async () => {
    const captured: CapturedQuery[] = [];
    const provider = createHistoryProviderV2(
      makeSourceAwareClient(captured, {
        signalk: ["tcp://a", "tcp://b"],
        signalk_str: [],
      }),
      SELF_CONTEXT,
      true,
    );

    const result = await provider.getValues({
      ...RANGE,
      sourcePolicy: "all",
      pathSpecs: [SPEC],
    } as any);

    assert.equal(result.values.length, 1, "the path must not vanish");
    assert.ok(!("$source" in result.values[0]));
  });

  // The bucket cap only bites when a resolution was named. An unresolved
  // request runs one raw query per source with nothing else bounding it.
  it("refuses a path that would expand into more columns than one may", async () => {
    const captured: CapturedQuery[] = [];
    const many = Array.from(
      { length: 40 },
      (_, i) => `src${String(i).padStart(2, "0")}`,
    );
    const provider = createHistoryProviderV2(
      makeSourceAwareClient(captured, { signalk: many, signalk_str: [] }),
      SELF_CONTEXT,
      true,
    );

    await assert.rejects(
      provider.getValues({
        ...RANGE,
        sourcePolicy: "all",
        pathSpecs: [SPEC],
      } as any),
      /40 sources[\s\S]*16[\s\S]*paths=<path>\|<sourceRef>/,
      "the request must fail, naming the count, the ceiling and the way out",
    );
    // Only the DISTINCT probes ran: no per-source series was read for a
    // response that is not going to be sent.
    assert.ok(
      captured.every((q) => /SELECT DISTINCT source/.test(q.sql)),
      `expected only source probes, got: ${captured.map((q) => q.sql).join(" | ")}`,
    );
  });

  it("survives a database where no value table exists yet", async () => {
    const captured: CapturedQuery[] = [];
    // No table answers DISTINCT: the mock throws for both.
    const provider = createHistoryProviderV2(
      makeSourceAwareClient(captured, {}),
      SELF_CONTEXT,
      true,
    );

    const result = await provider.getValues({
      ...RANGE,
      sourcePolicy: "all",
      pathSpecs: [SPEC],
    } as any);

    assert.equal(result.values.length, 1);
    assert.ok(!("$source" in result.values[0]));
  });

  it("consults the string table so boolean paths expand too", async () => {
    const captured: CapturedQuery[] = [];
    const provider = createHistoryProviderV2(
      makeSourceAwareClient(captured, {
        signalk: [],
        signalk_str: ["switch.a"],
      }),
      SELF_CONTEXT,
      true,
    );

    const result = await provider.getValues({
      ...RANGE,
      sourcePolicy: "all",
      pathSpecs: [
        {
          path: "electrical.switches.nav.state",
          aggregate: "last",
          parameter: [],
        },
      ],
    } as any);

    assert.equal(result.values[0].$source, "switch.a");
  });

  it("counts EXPANDED columns against the sample-bucket cap", async () => {
    // Four sources over a range that is just under the cap for ONE column.
    // Counting requested paths instead of columns would run at 4x the ceiling.
    const captured: CapturedQuery[] = [];
    const provider = createHistoryProviderV2(
      makeSourceAwareClient(captured, {
        signalk: ["a", "b", "c", "d"],
        signalk_str: [],
      }),
      SELF_CONTEXT,
      true,
    );

    await assert.rejects(
      () =>
        provider.getValues({
          from: { toString: () => "2024-01-01T00:00:00Z" },
          // 400_000s at 1s = 400k buckets per series; 4 sources fall back too,
          // so 8 queries x 400k = 3.2M, past the 1M cap.
          to: { toString: () => "2024-01-05T15:06:40Z" },
          resolution: 1,
          sourcePolicy: "all",
          pathSpecs: [SPEC],
        } as any),
      /sample buckets/,
    );
  });

  it("position expands from its own table", async () => {
    const captured: CapturedQuery[] = [];
    const provider = createHistoryProviderV2(
      makeSourceAwareClient(captured, {
        signalk_position: ["gps.main", "gps.aux"],
      }),
      SELF_CONTEXT,
      true,
    );

    const result = await provider.getValues({
      ...RANGE,
      sourcePolicy: "all",
      pathSpecs: [
        { path: "navigation.position", aggregate: "first", parameter: [] },
      ],
    } as any);

    assert.deepEqual(
      result.values.map((v) => v.$source),
      ["gps.aux", "gps.main"],
    );
    assert.ok(
      captured.some((c) => /DISTINCT source FROM signalk_position/.test(c.sql)),
      "position must be probed in its own table, not signalk",
    );
  });
});

describe("history-v2 moving averages", () => {
  // A sample is one row of the series the window runs over: a resolution
  // bucket (its average) when the request names a resolution, a raw row
  // otherwise.
  function client(captured: CapturedQuery[], dataset: unknown[][]) {
    return {
      exec: async (sql: string) => {
        captured.push({ sql });
        return { columns: [], dataset, count: dataset.length, timestamp: 0 };
      },
    } as any;
  }
  const ts = (i: number) =>
    `2024-01-01T00:${String(i * 3).padStart(2, "0")}:00.000000Z`;
  const buckets: unknown[][] = [1, 2, 3, null, 5, 6].map((v, i) => [ts(i), v]);
  const request = (
    aggregate: string,
    parameter: string[],
    extra: Record<string, unknown> = { resolution: 180 },
  ): any => ({
    from: { toString: () => "2024-01-01T00:00:00Z" },
    to: { toString: () => "2024-01-01T00:18:00Z" },
    pathSpecs: [{ path: "navigation.speedOverGround", aggregate, parameter }],
    ...extra,
  });
  const close = (actual: unknown[], expected: (number | null)[]) => {
    assert.equal(actual.length, expected.length);
    expected.forEach((e, i) => {
      const a = actual[i];
      if (e === null) assert.equal(a, null, `row ${i}`);
      else
        assert.ok(Math.abs((a as number) - e) < 1e-9, `row ${i}: ${a} ≠ ${e}`);
    });
  };

  it("runs sma over averaged resolution buckets, not raw rows", async () => {
    const captured: CapturedQuery[] = [];
    const provider = createHistoryProviderV2(
      client(captured, buckets),
      SELF_CONTEXT,
    );
    const response = await provider.getValues(request("sma", ["3"]));

    assert.equal(captured.length, 1);
    assert.ok(
      captured[0].sql.includes("avg(value)") &&
        captured[0].sql.includes("SAMPLE BY 180s") &&
        !captured[0].sql.includes("LIMIT"),
      `expected a SAMPLE BY average, got: ${captured[0].sql}`,
    );
    assert.deepEqual(response.values, [
      { path: "navigation.speedOverGround", method: "sma" },
    ]);
    assert.deepEqual(
      response.data.map((r) => r[0]),
      buckets.map((b) => b[0]),
    );
    // An empty bucket takes its place in the window: the result there is
    // the mean of what the window still holds.
    close(
      response.data.map((r) => r[1]),
      [1, 1.5, 2, 2.5, 4, 5.5],
    );
  });

  it("runs ema over the same buckets, alpha per bucket", async () => {
    const captured: CapturedQuery[] = [];
    const provider = createHistoryProviderV2(
      client(captured, buckets),
      SELF_CONTEXT,
    );
    const response = await provider.getValues(request("ema", ["0.5"]));

    assert.ok(captured[0].sql.includes("SAMPLE BY 180s"), captured[0].sql);
    close(
      response.data.map((r) => r[1]),
      [1, 1.5, 2.25, 2.25, 3.625, 4.8125],
    );
  });

  it("ages a value out of the sma window across empty buckets", async () => {
    // A gap must not stretch the window back in time: n samples after a
    // value arrived it is gone, whether or not anything followed it.
    const gap: unknown[][] = [4, null, null, null, null].map((v, i) => [
      ts(i),
      v,
    ]);
    const response = await createHistoryProviderV2(
      client([], gap),
      SELF_CONTEXT,
    ).getValues(request("sma", ["3"]));
    close(
      response.data.map((r) => r[1]),
      [4, 4, 4, null, null],
    );
  });

  it("defaults to sma:5 and ema:0.2", async () => {
    const series: unknown[][] = [1, 2, 3, 4, 5, 6].map((v, i) => [ts(i), v]);
    const sma = await createHistoryProviderV2(
      client([], series),
      SELF_CONTEXT,
    ).getValues(request("sma", []));
    close(
      sma.data.map((r) => r[1]),
      [1, 1.5, 2, 2.5, 3, 4],
    );
    const ema = await createHistoryProviderV2(
      client([], series),
      SELF_CONTEXT,
    ).getValues(request("ema", []));
    close(
      ema.data.map((r) => r[1]),
      [1, 1.2, 1.56, 2.048, 2.6384, 3.31072],
    );
  });

  it("lines up with the other columns of the same request", async () => {
    const provider = createHistoryProviderV2(client([], buckets), SELF_CONTEXT);
    const response = await provider.getValues({
      ...request("average", []),
      pathSpecs: [
        {
          path: "navigation.speedOverGround",
          aggregate: "average",
          parameter: [],
        },
        {
          path: "navigation.speedOverGround",
          aggregate: "sma",
          parameter: ["2"],
        },
      ],
    });

    assert.equal(response.data.length, buckets.length);
    for (const row of response.data) {
      assert.equal(row.length, 3, `row ${row[0]} is missing a column`);
    }
    close(
      response.data.map((r) => r[2]),
      [1, 1.5, 2.5, 3, 5, 5.5],
    );
  });

  it("reads raw rows when no resolution is given, like every method", async () => {
    const captured: CapturedQuery[] = [];
    const provider = createHistoryProviderV2(
      client(captured, buckets),
      SELF_CONTEXT,
    );
    await provider.getValues(request("sma", ["2"], {}));

    assert.ok(
      captured[0].sql.includes("LIMIT 10000") &&
        !captured[0].sql.includes("SAMPLE BY") &&
        !captured[0].sql.includes("avg("),
      `expected the raw-row query, got: ${captured[0].sql}`,
    );
  });

  it("rejects a bad window before any query runs", async () => {
    for (const [aggregate, parameter, reason] of [
      ["sma", ["0"], /whole number of samples/],
      ["sma", ["2.5"], /whole number of samples/],
      ["sma", ["abc"], /whole number of samples/],
      ["sma", [""], /whole number of samples/],
      ["ema", ["0"], /above 0 and up to 1/],
      ["ema", ["1.5"], /above 0 and up to 1/],
      ["ema", ["x"], /above 0 and up to 1/],
    ] as [string, string[], RegExp][]) {
      const captured: CapturedQuery[] = [];
      const provider = createHistoryProviderV2(
        client(captured, buckets),
        SELF_CONTEXT,
      );
      await assert.rejects(
        provider.getValues(request(aggregate, parameter)),
        reason,
        `${aggregate}:${parameter[0]} was accepted`,
      );
      assert.equal(captured.length, 0, `${aggregate}:${parameter[0]} queried`);
    }
  });

  it("does not read the string table for a text path", async () => {
    // A text path has no rows in the numeric table; SAMPLE BY over none
    // yields none. The column is then empty rather than filled from
    // signalk_str, as average would be — text has no moving average.
    const captured: CapturedQuery[] = [];
    const provider = createHistoryProviderV2(
      client(captured, []),
      SELF_CONTEXT,
    );
    const response = await provider.getValues({
      ...request("sma", ["2"]),
      pathSpecs: [
        { path: "navigation.state", aggregate: "sma", parameter: ["2"] },
      ],
    });

    assert.equal(captured.length, 1, "expected no signalk_str fallback");
    assert.ok(!captured[0].sql.includes("signalk_str"), captured[0].sql);
    assert.equal(response.values[0].method, "sma");
    assert.deepEqual(response.data, []);
  });
});

describe("history-v2 middle_index", () => {
  // The middle row of each resolution bucket, by time — a recorded row,
  // not a computed value — and of the whole range without a resolution.
  type QueryClientArg = Parameters<typeof createHistoryProviderV2>[0];
  type ValuesArg = Parameters<
    ReturnType<typeof createHistoryProviderV2>["getValues"]
  >[0];
  function client(
    captured: CapturedQuery[],
    dataset: unknown[][],
  ): QueryClientArg {
    return {
      exec: async (sql: string) => {
        captured.push({ sql });
        return { columns: [], dataset, count: dataset.length, timestamp: 0 };
      },
    } as unknown as QueryClientArg;
  }
  const request = (
    path: string,
    extra: { resolution?: number } = {},
  ): ValuesArg => ({
    from: Temporal.Instant.from("2024-01-01T00:00:00Z"),
    to: Temporal.Instant.from("2024-01-01T01:00:00Z"),
    resolution: 180,
    pathSpecs: [
      { path: path as Path, aggregate: "middle_index", parameter: [] },
    ],
    ...extra,
  });

  it("picks the middle row of each bucket in one query", async () => {
    const captured: CapturedQuery[] = [];
    const rows: unknown[][] = [
      ["2024-01-01T00:00:00.000000Z", 3],
      ["2024-01-01T00:03:00.000000Z", 4],
    ];
    const response = await createHistoryProviderV2(
      client(captured, rows),
      SELF_CONTEXT,
    ).getValues(request("navigation.speedOverGround"));

    assert.equal(captured.length, 1);
    const sql = captured[0].sql;
    assert.ok(
      sql.includes("row_number() OVER (PARTITION BY b ORDER BY ts)") &&
        sql.includes("count(*) OVER (PARTITION BY b)") &&
        sql.includes(
          "timestamp_floor('180s', ts, '2024-01-01T00:00:00.000Z')",
        ) &&
        sql.includes("rn = n / 2 + 1") &&
        sql.includes("FROM signalk ") &&
        !sql.includes("LIMIT"),
      `expected a per-bucket middle-row query, got: ${sql}`,
    );
    assert.deepEqual(response.values, [
      { path: "navigation.speedOverGround", method: "middle_index" },
    ]);
    assert.deepEqual(response.data, rows);
  });

  it("picks the middle row of the whole range without a resolution", async () => {
    const captured: CapturedQuery[] = [];
    await createHistoryProviderV2(client(captured, []), SELF_CONTEXT).getValues(
      request("navigation.speedOverGround", { resolution: undefined }),
    );

    const sql = captured[0].sql;
    // Bounded like every raw read: the middle of the first 50000 rows.
    assert.ok(
      sql.includes("row_number() OVER (ORDER BY ts)") &&
        sql.includes("count(*) OVER ()") &&
        !sql.includes("PARTITION BY") &&
        sql.includes("ORDER BY ts LIMIT 50000)"),
      `expected a bounded whole-range middle-row query, got: ${sql}`,
    );
  });

  it("answers it for navigation.position from the position table", async () => {
    const captured: CapturedQuery[] = [];
    const response = await createHistoryProviderV2(
      client(captured, [["2024-01-01T00:00:00.000000Z", 60.17, 24.94]]),
      SELF_CONTEXT,
    ).getValues(request("navigation.position"));

    const sql = captured[0].sql;
    assert.ok(
      sql.includes("FROM signalk_position ") &&
        sql.includes("row_number() OVER (PARTITION BY b ORDER BY ts)") &&
        sql.includes("lat, lon"),
      `expected the position table's middle row, got: ${sql}`,
    );
    assert.equal(response.values[0].method, "middle_index");
    assert.deepEqual(response.data, [
      ["2024-01-01T00:00:00.000000Z", [24.94, 60.17]],
    ]);
  });

  it("picks the middle recorded text of each bucket for a text path", async () => {
    const captured: CapturedQuery[] = [];
    const response = await createHistoryProviderV2(
      {
        exec: async (sql: string) => {
          captured.push({ sql });
          const dataset = sql.includes("FROM signalk_str")
            ? [["2024-01-01T00:00:00.000000Z", "true", "boolean"]]
            : [];
          return { columns: [], dataset, count: dataset.length, timestamp: 0 };
        },
      } as unknown as QueryClientArg,
      SELF_CONTEXT,
    ).getValues(request("electrical.switches.a.state"));

    assert.equal(captured.length, 2, "expected one signalk_str fallback");
    const sql = captured[1].sql;
    assert.ok(
      sql.includes("FROM signalk_str ") &&
        sql.includes("row_number() OVER (PARTITION BY b ORDER BY ts)") &&
        sql.includes("value_str, value_kind"),
      `expected the string table's middle row, got: ${sql}`,
    );
    assert.equal(response.values[0].method, "middle_index");
    assert.deepEqual(response.data, [["2024-01-01T00:00:00.000000Z", true]]);
  });

  it("keeps a numeric middle row without reading the string table", async () => {
    const captured: CapturedQuery[] = [];
    await createHistoryProviderV2(
      client(captured, [["2024-01-01T00:00:00.000000Z", 3]]),
      SELF_CONTEXT,
    ).getValues(request("navigation.speedOverGround"));

    assert.equal(captured.length, 1);
    assert.ok(!captured[0].sql.includes("signalk_str"), captured[0].sql);
  });
});

describe("history-v2 position method", () => {
  // Only first, last and middle_index keep a point the vessel was at.
  // Anything else runs first (the SQL is asserted above), and the column
  // says which method ran.
  type QueryClientArg = Parameters<typeof createHistoryProviderV2>[0];
  type ValuesArg = Parameters<
    ReturnType<typeof createHistoryProviderV2>["getValues"]
  >[0];
  function client(captured: CapturedQuery[]): QueryClientArg {
    return {
      exec: async (sql: string) => {
        captured.push({ sql });
        return { columns: [], dataset: [], count: 0, timestamp: 0 };
      },
    } as unknown as QueryClientArg;
  }
  const request = (aggregate: HistoryApi.AggregateMethod): ValuesArg => ({
    from: Temporal.Instant.from("2024-01-01T00:00:00Z"),
    to: Temporal.Instant.from("2024-01-01T01:00:00Z"),
    resolution: 60,
    pathSpecs: [
      { path: "navigation.position" as Path, aggregate, parameter: [] },
    ],
  });

  for (const [aggregate, ran] of [
    ["first", "first"],
    ["last", "last"],
    ["middle_index", "middle_index"],
    ["average", "first"],
    ["mid", "first"],
    ["max", "first"],
  ] as [HistoryApi.AggregateMethod, HistoryApi.AggregateMethod][]) {
    it(`reports ${ran} for ${aggregate}`, async () => {
      const response = await createHistoryProviderV2(
        client([]),
        SELF_CONTEXT,
      ).getValues(request(aggregate));

      assert.deepEqual(response.values, [
        { path: "navigation.position", method: ran },
      ]);
    });
  }
});

describe("history-v2 angular paths", () => {
  // A path recorded in radians is averaged as a vector — the angle of the
  // mean sine and cosine — and put back into the convention its samples
  // used: [0, 2π) unless one was negative.
  type QueryClientArg = Parameters<typeof createHistoryProviderV2>[0];
  type ValuesArg = Parameters<
    ReturnType<typeof createHistoryProviderV2>["getValues"]
  >[0];
  const rad = (degrees: number) => (degrees * Math.PI) / 180;
  const ts = (i: number) =>
    `2024-01-01T00:${String(i * 3).padStart(2, "0")}:00.000000Z`;
  function client(
    captured: CapturedQuery[],
    dataset: unknown[][],
  ): QueryClientArg {
    return {
      exec: async (sql: string) => {
        captured.push({ sql });
        return { columns: [], dataset, count: dataset.length, timestamp: 0 };
      },
    } as unknown as QueryClientArg;
  }
  const unitsOf = (path: string) =>
    path === "navigation.headingTrue" ||
    path === "environment.wind.angleApparent"
      ? "rad"
      : "m/s";
  const provider = (
    captured: CapturedQuery[],
    dataset: unknown[][],
    seen: string[] = [],
  ) =>
    createHistoryProviderV2(
      client(captured, dataset),
      SELF_CONTEXT,
      false,
      () => {},
      (path, context) => {
        seen.push(`${context} ${path}`);
        return unitsOf(path);
      },
    );
  const request = (
    path: string,
    aggregate: HistoryApi.AggregateMethod,
    parameter: string[] = [],
    extra: { context?: string; resolution?: number } = {},
  ): ValuesArg => ({
    from: Temporal.Instant.from("2024-01-01T00:00:00Z"),
    to: Temporal.Instant.from("2024-01-01T01:00:00Z"),
    resolution: 180,
    pathSpecs: [{ path: path as Path, aggregate, parameter }],
    ...(extra as object),
  });
  const close = (actual: unknown[], expected: (number | null)[]) => {
    assert.equal(actual.length, expected.length);
    expected.forEach((e, i) => {
      const a = actual[i];
      if (e === null) assert.equal(a, null, `row ${i}`);
      else
        assert.ok(Math.abs((a as number) - e) < 1e-9, `row ${i}: ${a} ≠ ${e}`);
    });
  };
  const VECTOR_SQL =
    "ELSE atan2(avg(sin(value)), avg(cos(value))) END as agg_value, min(value) as agg_floor";

  it("averages a radian path as a vector, in its own convention", async () => {
    const captured: CapturedQuery[] = [];
    // [ts, the bucket's vector mean, its lowest sample]
    const rows: unknown[][] = [
      [ts(0), rad(-1), rad(355)],
      [ts(1), rad(-1), rad(-5)],
      [ts(2), null, null],
    ];
    const response = await provider(captured, rows).getValues(
      request("navigation.headingTrue", "average"),
    );

    assert.ok(
      captured[0].sql.includes(VECTOR_SQL) &&
        captured[0].sql.includes("SAMPLE BY 180s"),
      captured[0].sql,
    );
    // Lowest sample 355°: the mean is 359°, not −1°. Lowest −5°: −1° stays.
    close(
      response.data.map((r) => r[1]),
      [rad(359), rad(-1), null],
    );
    assert.equal(response.values[0].method, "average");
  });

  it("leaves a linear path to avg(value)", async () => {
    const captured: CapturedQuery[] = [];
    await provider(captured, []).getValues(
      request("navigation.speedOverGround", "average"),
    );
    assert.ok(
      captured[0].sql.includes("avg(value) as agg_value") &&
        !captured[0].sql.includes("atan2"),
      captured[0].sql,
    );
  });

  it("keeps min, max and mid arithmetic on a radian path", async () => {
    for (const [aggregate, expr] of [
      ["max", "max(value)"],
      ["min", "min(value)"],
      ["mid", "(min(value) + max(value)) / 2"],
    ] as [HistoryApi.AggregateMethod, string][]) {
      const captured: CapturedQuery[] = [];
      await provider(captured, []).getValues(
        request("navigation.headingTrue", aggregate),
      );
      assert.ok(
        captured[0].sql.includes(expr) && !captured[0].sql.includes("atan2"),
        `${aggregate}: ${captured[0].sql}`,
      );
    }
  });

  it("asks the metadata for the path in the request's context", async () => {
    const seen: string[] = [];
    await provider([], [], seen).getValues(
      request("navigation.headingTrue", "average"),
    );
    await provider([], [], seen).getValues(
      request("navigation.headingTrue", "average", [], {
        context: "vessels.urn:mrn:imo:mmsi:244813009",
      }),
    );
    assert.deepEqual(seen, [
      "vessels.self navigation.headingTrue",
      "vessels.urn:mrn:imo:mmsi:244813009 navigation.headingTrue",
    ]);
  });

  it("runs sma over the vector means, across north", async () => {
    const captured: CapturedQuery[] = [];
    const buckets = [355, 3, 10].map((d, i) => [ts(i), rad(d), rad(d)]);
    const response = await provider(captured, buckets).getValues(
      request("navigation.headingTrue", "sma", ["2"]),
    );

    assert.ok(captured[0].sql.includes(VECTOR_SQL), captured[0].sql);
    const vector = (...degrees: number[]) => {
      const s = degrees.reduce((a, d) => a + Math.sin(rad(d)), 0);
      const c = degrees.reduce((a, d) => a + Math.cos(rad(d)), 0);
      const m = Math.atan2(s / degrees.length, c / degrees.length);
      return m < 0 ? m + 2 * Math.PI : m;
    };
    // 355° and 3° average to 359°, not 179°.
    close(
      response.data.map((r) => r[1]),
      [rad(355), vector(355, 3), vector(3, 10)],
    );
    assert.ok(Math.abs(vector(355, 3) - rad(359)) < 1e-9);
  });

  it("runs ema over sine and cosine, holding across an empty bucket", async () => {
    const captured: CapturedQuery[] = [];
    const buckets: unknown[][] = [
      [ts(0), rad(350), rad(350)],
      [ts(1), rad(10), rad(10)],
      [ts(2), null, null],
    ];
    const response = await provider(captured, buckets).getValues(
      request("navigation.headingTrue", "ema", ["0.5"]),
    );
    // Equal weights on 350° and 10° meet at 0°, and the empty bucket keeps it.
    close(
      response.data.map((r) => r[1]),
      [rad(350), 0, 0],
    );
  });

  it("keeps a negative convention for a path that uses one", async () => {
    const captured: CapturedQuery[] = [];
    const buckets = [-170, 170].map((d, i) => [ts(i), rad(d), rad(d)]);
    const response = await provider(captured, buckets).getValues(
      request("environment.wind.angleApparent", "sma", ["2"]),
    );
    // −170° and 170° average to 180°, reported as 180° in (−π, π].
    close(
      response.data.map((r) => r[1]),
      [rad(-170), Math.PI],
    );
  });

  it("has no mean direction for samples that cancel", async () => {
    // 0° and 180° in equal measure: no direction, so null — in the SQL
    // (a guard on the resultant's length) and in the window.
    const captured: CapturedQuery[] = [];
    const sma = await provider(
      captured,
      [0, 180].map((d, i) => [ts(i), rad(d), rad(d)]),
    ).getValues(request("navigation.headingTrue", "sma", ["2"]));
    assert.ok(
      captured[0].sql.includes(
        "CASE WHEN sqrt(avg(sin(value)) * avg(sin(value)) + avg(cos(value)) * avg(cos(value))) < 1e-9 THEN NULL",
      ),
      captured[0].sql,
    );
    close(
      sma.data.map((r) => r[1]),
      [0, null],
    );
    const ema = await provider(
      [],
      [90, 270].map((d, i) => [ts(i), rad(d), rad(d)]),
    ).getValues(request("navigation.headingTrue", "ema", ["0.5"]));
    close(
      ema.data.map((r) => r[1]),
      [rad(90), null],
    );
  });

  it("does not read the string table when every bucket cancelled", async () => {
    // All-null is what a linear path with no numeric rows looks like, and
    // that falls back to signalk_str; here the nulls are cancelled buckets.
    const captured: CapturedQuery[] = [];
    const rows: unknown[][] = [
      [ts(0), null, 0],
      [ts(1), null, 0],
    ];
    const response = await provider(captured, rows).getValues(
      request("navigation.headingTrue", "average"),
    );
    assert.equal(captured.length, 1, "expected no signalk_str fallback");
    assert.ok(!captured[0].sql.includes("signalk_str"), captured[0].sql);
    assert.equal(response.values[0].method, "average");
    assert.deepEqual(
      response.data.map((r) => r[1]),
      [null, null],
    );
  });

  it("reports a mean of exactly 180° as π, never −π", async () => {
    // A hair of negative sine makes atan2 return −π; the convention says π.
    const captured: CapturedQuery[] = [];
    const rows: unknown[][] = [[ts(0), -Math.PI, rad(-179)]];
    const response = await provider(captured, rows).getValues(
      request("environment.wind.angleApparent", "average"),
    );
    close(
      response.data.map((r) => r[1]),
      [Math.PI],
    );
  });
});

describe("history-v2 holding unchanged values across empty buckets", () => {
  // The recorder writes an unchanged value only once per heartbeat, so an
  // empty bucket means "unchanged" for up to holdMs after the last sample,
  // and a real gap after that.
  const FROM = "2024-01-01T00:00:00Z";
  const TO = "2024-01-01T00:30:00Z";
  const HOLD = 10 * 60_000;
  type QueryClientArg = Parameters<typeof createHistoryProviderV2>[0];
  type ValuesArg = Parameters<
    ReturnType<typeof createHistoryProviderV2>["getValues"]
  >[0];
  const minute = (m: number) =>
    `2024-01-01T00:${String(m).padStart(2, "0")}:00.000000Z`;
  // A numeric bucket row: its aggregate(s), then last(value) and last(ts) —
  // taken at the bucket start here unless a test says otherwise.
  const bucket = (m: number, ...values: (number | null)[]) => [
    minute(m),
    ...values,
    values[values.length - 1] === null ? null : minute(m),
  ];

  function holdingClient(
    numeric: unknown[][],
    opts: { seed?: unknown[]; strings?: unknown[][]; stringSeed?: unknown[] },
    captured: string[] = [],
  ): QueryClientArg {
    return {
      exec: async (sql: string) => {
        captured.push(sql);
        let dataset: unknown[][] = [];
        if (sql.includes("LIMIT -1")) {
          const seed = sql.includes("signalk_str")
            ? opts.stringSeed
            : opts.seed;
          dataset = seed ? [seed] : [];
        } else if (sql.includes("FROM signalk_str")) {
          dataset = opts.strings ?? [];
        } else if (sql.includes("FROM signalk ")) {
          dataset = numeric;
        }
        return { columns: [], dataset, count: dataset.length, timestamp: 0 };
      },
    } as unknown as QueryClientArg;
  }

  const request = (
    aggregate: string,
    path = "electrical.switches.a.state",
  ): ValuesArg =>
    ({
      from: Temporal.Instant.from(FROM),
      to: Temporal.Instant.from(TO),
      resolution: 60,
      pathSpecs: [{ path, aggregate, parameter: [] }],
    }) as unknown as ValuesArg;

  it("carries the last sample into empty buckets, then stops at holdMs", async () => {
    const numeric = [
      bucket(0, 2.5, 3),
      ...[1, 5, 9, 10, 11].map((m) => bucket(m, null, null)),
    ];
    const provider = createHistoryProviderV2(
      holdingClient(numeric, {}),
      SELF_CONTEXT,
      false,
      undefined,
      undefined,
      HOLD,
    );

    const result = await provider.getValues(request("average"));

    // The bucket's own average stays; empty buckets take its LAST sample,
    // which is what an unchanged value was. At 10 minutes the hold ends.
    assert.deepEqual(
      result.data.map((r) => r[1]),
      [2.5, 3, 3, 3, null, null],
    );
  });

  it("measures the hold from the sample, not from its bucket's start", async () => {
    // 10-minute buckets and a 10-minute hold: a sample one second before its
    // bucket ends is one second old at the next bucket, not ten minutes.
    const numeric = [
      [minute(0), 5, 5, "2024-01-01T00:09:59.000000Z"],
      bucket(10, null, null),
      bucket(20, null, null),
    ];
    const provider = createHistoryProviderV2(
      holdingClient(numeric, {}),
      SELF_CONTEXT,
      false,
      undefined,
      undefined,
      HOLD,
    );

    const result = await provider.getValues({
      ...request("average"),
      resolution: 600,
    });

    assert.deepEqual(
      result.data.map((r) => r[1]),
      [5, 5, null],
    );
  });

  it("does not hold into buckets that have not started yet", async () => {
    const start = Math.floor(Date.now() / 60_000) * 60_000 - 2 * 60_000;
    const at = (m: number) => new Date(start + m * 60_000).toISOString();
    const numeric = [
      [at(0), 3, 3, at(0)],
      [at(1), null, null, null],
      [at(4), null, null, null],
    ];
    const provider = createHistoryProviderV2(
      holdingClient(numeric, {}),
      SELF_CONTEXT,
      false,
      undefined,
      undefined,
      HOLD,
    );

    const result = await provider.getValues(request("average"));

    // One minute ago is held; two minutes from now is not.
    assert.deepEqual(
      result.data.map((r) => r[1]),
      [3, 3, null],
    );
  });

  it("holds the first buckets from the last sample before the range", async () => {
    const captured: string[] = [];
    const numeric = [
      bucket(0, null, null),
      bucket(1, null, null),
      bucket(2, 7, 7),
    ];
    const provider = createHistoryProviderV2(
      holdingClient(
        numeric,
        { seed: [6, "2023-12-31T23:55:00.000000Z"] },
        captured,
      ),
      SELF_CONTEXT,
      false,
      undefined,
      undefined,
      HOLD,
    );

    const result = await provider.getValues(request("max"));

    assert.deepEqual(
      result.data.map((r) => r[1]),
      [6, 6, 7],
    );
    const seedSql = captured.find((sql) => sql.includes("LIMIT -1"));
    assert.ok(seedSql, "expected a seed query");
    assert.ok(
      seedSql.includes("ts >= '2023-12-31T23:50:00.000Z'") &&
        seedSql.includes("ts < '2024-01-01T00:00:00.000Z'") &&
        seedSql.includes("path = 'electrical.switches.a.state'"),
      `seed window should be the holdMs before the range: ${seedSql}`,
    );
  });

  it("does not look before the range when the first bucket has data", async () => {
    const captured: string[] = [];
    const provider = createHistoryProviderV2(
      holdingClient([bucket(0, 1, 1)], {}, captured),
      SELF_CONTEXT,
      false,
      undefined,
      undefined,
      HOLD,
    );
    await provider.getValues(request("average"));
    assert.equal(captured.filter((sql) => sql.includes("LIMIT -1")).length, 0);
  });

  it("leaves empty buckets null when holding is off", async () => {
    const captured: string[] = [];
    const numeric = [bucket(0, 1, 1), bucket(1, null, null)];
    const provider = createHistoryProviderV2(
      holdingClient(numeric, { seed: [1, minute(0)] }, captured),
      SELF_CONTEXT,
    );
    const result = await provider.getValues(request("average"));
    assert.deepEqual(
      result.data.map((r) => r[1]),
      [1, null],
    );
    assert.equal(captured.filter((sql) => sql.includes("LIMIT -1")).length, 0);
  });

  it("holds a boolean state from the string table, kind included", async () => {
    const strings = [
      [minute(0), null, null, null, null, null],
      [minute(1), "true", "boolean", "true", "boolean", minute(1)],
      [minute(2), null, null, null, null, null],
    ];
    const provider = createHistoryProviderV2(
      holdingClient([], {
        strings,
        stringSeed: [
          "2023-12-31T23:58:00.000000Z",
          "false",
          "boolean",
          "false",
          "boolean",
          "2023-12-31T23:58:00.000000Z",
        ],
      }),
      SELF_CONTEXT,
      false,
      undefined,
      undefined,
      HOLD,
    );

    const result = await provider.getValues(request("last"));

    assert.deepEqual(
      result.data.map((r) => r[1]),
      [false, true, true],
    );
  });

  it("holds a text bucket's last sample when the column picks first", async () => {
    // The state in force after a bucket is its last sample, whichever value
    // the bucket itself reports.
    const strings = [
      [minute(0), "anchored", null, "moored", null, minute(0)],
      [minute(1), null, null, null, null, null],
    ];
    const captured: string[] = [];
    const provider = createHistoryProviderV2(
      holdingClient([], { strings }, captured),
      SELF_CONTEXT,
      false,
      undefined,
      undefined,
      HOLD,
    );

    const result = await provider.getValues(
      request("first", "navigation.state"),
    );

    assert.deepEqual(
      result.data.map((r) => r[1]),
      ["anchored", "moored"],
    );
    const strSql = captured.find((sql) => sql.includes("FROM signalk_str"));
    assert.ok(
      strSql?.includes("first(value_str) as value_str") &&
        strSql.includes("last(value_str) as held_str"),
      `expected first() with the last sample alongside, got: ${strSql}`,
    );
  });

  it("feeds held buckets to a moving average as samples", async () => {
    const numeric = [bucket(0, 4, 4), bucket(1, null, null), bucket(2, 1, 1)];
    const provider = createHistoryProviderV2(
      holdingClient(numeric, {}),
      SELF_CONTEXT,
      false,
      undefined,
      undefined,
      HOLD,
    );

    const result = await provider.getValues({
      ...request("sma", "tanks.fuel.0.currentLevel"),
      pathSpecs: [
        {
          path: "tanks.fuel.0.currentLevel" as Path,
          aggregate: "sma",
          parameter: ["2"],
        },
      ],
    });

    // sma:2 over 4, 4 (held), 1.
    assert.deepEqual(
      result.data.map((r) => r[1]),
      [4, 4, 2.5],
    );
  });

  it("holds an angular average in its own convention", async () => {
    const heading = 6.2;
    const numeric = [
      // agg_value, agg_floor, held, held_ts
      bucket(0, heading, heading, heading),
      bucket(1, null, null, null),
    ];
    const provider = createHistoryProviderV2(
      holdingClient(numeric, {}),
      SELF_CONTEXT,
      false,
      undefined,
      () => "rad",
      HOLD,
    );

    const result = await provider.getValues(
      request("average", "navigation.headingTrue"),
    );

    // Normalised into [0, 2π) like any angular bucket, to rounding.
    for (const row of result.data) {
      assert.ok(Math.abs((row[1] as number) - heading) < 1e-9, String(row));
    }
  });
});

describe("history-v2 bucket grid", () => {
  type ValuesArg = Parameters<
    ReturnType<typeof createHistoryProviderV2>["getValues"]
  >[0];
  // Without FROM … TO, QuestDB's FILL(NULL) only fills between the first and
  // last bucket holding a row, so leading and trailing empty buckets vanish.
  it("samples over the whole range, aligned to its start", async () => {
    const captured: CapturedQuery[] = [];
    const provider = createHistoryProviderV2(
      makeMockClient(captured),
      SELF_CONTEXT,
    );
    await provider.getValues({
      from: Temporal.Instant.from("2024-01-01T00:00:17Z"),
      to: Temporal.Instant.from("2024-01-01T01:00:00Z"),
      resolution: 60,
      pathSpecs: [
        {
          path: "environment.depth.belowKeel",
          aggregate: "average",
          parameter: [],
        },
        { path: "navigation.position", aggregate: "first", parameter: [] },
        {
          path: "environment.depth.belowKeel",
          aggregate: "sma",
          parameter: [],
        },
      ],
    } as unknown as ValuesArg);

    const sampled = captured.filter((q) => q.sql.includes("SAMPLE BY"));
    // average, its string-table fallback, position, sma.
    assert.equal(sampled.length, 4);
    for (const { sql } of sampled) {
      assert.ok(
        sql.includes(
          "SAMPLE BY 60s FROM '2024-01-01T00:00:17.000Z' TO '2024-01-01T01:00:00.000Z' FILL(NULL)",
        ),
        sql,
      );
    }
  });

  it("floors middle_index buckets from the range start too", async () => {
    const captured: CapturedQuery[] = [];
    const provider = createHistoryProviderV2(
      makeMockClient(captured),
      SELF_CONTEXT,
    );
    await provider.getValues({
      from: Temporal.Instant.from("2024-01-01T00:00:17Z"),
      to: Temporal.Instant.from("2024-01-01T01:00:00Z"),
      resolution: 60,
      pathSpecs: [
        {
          path: "environment.depth.belowKeel",
          aggregate: "middle_index",
          parameter: [],
        },
      ],
    } as unknown as ValuesArg);
    assert.ok(
      captured[0].sql.includes(
        "timestamp_floor('60s', ts, '2024-01-01T00:00:17.000Z')",
      ),
      captured[0].sql,
    );
  });
});

describe("history-v2 archive", () => {
  // An archive that covers everything up to the end of 2024.
  const archive = {
    covers: (_table: string, from: string) =>
      Date.parse(from) <= Date.parse("2024-12-31T23:59:59Z"),
  };
  const provider = (captured: CapturedQuery[]) =>
    createHistoryProviderV2(
      makeMockClient(captured),
      SELF_CONTEXT,
      false,
      () => {},
      () => undefined,
      0,
      archive,
    );
  const request = (from: string, to: string, path: string) =>
    ({
      from: { toString: () => from },
      to: { toString: () => to },
      context: "vessels.self",
      resolution: 60,
      pathSpecs: [{ path, aggregate: "first", parameter: [] }],
    }) as any;

  // QuestDB's answers to a merged read: `own` from the base table, `kept`
  // from its archive, each row the bucket's time, its row count and the
  // parts readSampled() asked for.
  const tables = (
    captured: CapturedQuery[],
    own: unknown[][],
    kept: unknown[][],
  ) =>
    ({
      exec: async (sql: string) => {
        captured.push({ sql });
        const dataset = /FROM signalk(_position)?_archive WHERE/.test(sql)
          ? kept
          : / FROM signalk(_position)? WHERE/.test(sql)
            ? own
            : [];
        return { columns: [], dataset, count: dataset.length, timestamp: 0 };
      },
    }) as any;
  const merged = (
    captured: CapturedQuery[],
    own: unknown[][],
    kept: unknown[][],
    units?: string,
  ) =>
    createHistoryProviderV2(
      tables(captured, own, kept),
      SELF_CONTEXT,
      false,
      () => {},
      () => units,
      0,
      archive,
    );
  const valuesOf = async (
    p: ReturnType<typeof merged>,
    path: string,
    aggregate: string,
    // null reads the raw rows.
    resolution: number | null = 60,
  ) =>
    (
      await p.getValues({
        ...request("2024-06-01T00:00:00Z", "2024-06-01T00:04:00Z", path),
        resolution: resolution ?? undefined,
        pathSpecs: [{ path, aggregate, parameter: [] }],
      })
    ).data;
  const T0 = "2024-06-01T00:00:00.000000Z";
  const T1 = "2024-06-01T00:01:00.000000Z";
  const T2 = "2024-06-01T00:02:00.000000Z";
  const T3 = "2024-06-01T00:03:00.000000Z";
  const at = (bucket: string, seconds: number) =>
    bucket.replace(
      ":00.000000Z",
      `:${String(seconds).padStart(2, "0")}.000000Z`,
    );

  it("samples a covered range from each table on its own, never their union", async () => {
    const captured: CapturedQuery[] = [];
    await merged(captured, [], []).getValues(
      request(
        "2024-06-01T00:00:00Z",
        "2024-06-02T00:00:00Z",
        "navigation.position",
      ),
    );
    assert.equal(captured.length, 2);
    assert.match(captured[0].sql, / FROM signalk_position WHERE ts >= /);
    assert.match(
      captured[1].sql,
      / FROM signalk_position_archive WHERE ts >= /,
    );
    for (const { sql } of captured) {
      assert.doesNotMatch(sql, /UNION/);
      assert.match(
        sql,
        /^SELECT ts, count\(\) p0, first\(lat\) p1, first\(lon\) p2, min\(ts\) p3 FROM /,
      );
      assert.match(
        sql,
        /SAMPLE BY 60s FROM '2024-06-01T00:00:00\.000Z' TO '2024-06-02T00:00:00\.000Z' FILL\(NULL\) ORDER BY ts$/,
      );
    }
  });

  it("samples a covered numeric path from each table on its own too", async () => {
    const captured: CapturedQuery[] = [];
    await merged(captured, [], []).getValues(
      request(
        "2024-06-01T00:00:00Z",
        "2024-06-02T00:00:00Z",
        "environment.depth.belowTransducer",
      ),
    );
    assert.match(captured[0].sql, / FROM signalk WHERE ts >= /);
    assert.match(captured[1].sql, / FROM signalk_archive WHERE ts >= /);
    for (const { sql } of captured.slice(0, 2)) {
      assert.doesNotMatch(sql, /UNION/);
      assert.match(
        sql,
        /^SELECT ts, count\(\) p0, first\(value\) p1, min\(ts\) p2, last\(value\) p3, last\(ts\) p4 FROM /,
      );
    }
  });

  it("takes each bucket's position from the table that has one, and the earlier fix where both do", async () => {
    const own = [
      [T0, 3, 10, 20, at(T0, 5)],
      [T1, null, null, null, null],
      [T2, 2, 12, 22, at(T2, 30)],
      [T3, null, null, null, null],
    ];
    const kept = [
      [T0, null, null, null, null],
      [T1, 1, 11, 21, at(T1, 40)],
      [T2, 4, 13, 23, at(T2, 10)],
      [T3, null, null, null, null],
    ];
    const data = await valuesOf(
      merged([], own, kept),
      "navigation.position",
      "first",
    );
    assert.deepEqual(data, [
      [T0, [20, 10]],
      [T1, [21, 11]],
      [T2, [23, 13]],
      [T3, null],
    ]);
  });

  it("takes the later fix for last, and never an empty bucket's", async () => {
    const own = [
      [T0, 2, 10, 20, at(T0, 50)],
      [T1, 1, 12, 22, at(T1, 5)],
      [T2, null, null, null, null],
    ];
    const kept = [
      [T0, 1, 11, 21, at(T0, 20)],
      [T1, null, null, null, null],
      [T2, 1, 13, 23, at(T2, 5)],
    ];
    const data = await valuesOf(
      merged([], own, kept),
      "navigation.position",
      "last",
    );
    assert.deepEqual(data, [
      [T0, [20, 10]],
      [T1, [22, 12]],
      [T2, [23, 13]],
    ]);
  });

  it("weighs a merged average by each table's row count", async () => {
    // [ts, count, sum(value), count(value), last(value), last(ts)]
    const own = [[T0, 1, 2, 1, 2, at(T0, 1)]];
    const kept = [[T0, 3, 30, 3, 10, at(T0, 2)]];
    const data = await valuesOf(
      merged([], own, kept),
      "environment.depth.belowTransducer",
      "average",
    );
    // (2 + 30) / 4, not the mean of 2 and 10.
    assert.deepEqual(data, [[T0, 8]]);
  });

  it("merges min, max, mid, first and last the way one table computes them", async () => {
    const depth = "environment.depth.belowTransducer";
    const held = (s: number) => [7, at(T0, s)];
    const cases: [string, unknown[][], unknown[][], number][] = [
      ["min", [[T0, 2, 5, ...held(1)]], [[T0, 2, 3, ...held(2)]], 3],
      ["max", [[T0, 2, 5, ...held(1)]], [[T0, 2, 3, ...held(2)]], 5],
      // (lowest of 6 and 4) + (highest of 9 and 7), halved.
      ["mid", [[T0, 2, 6, 9, ...held(1)]], [[T0, 2, 4, 7, ...held(2)]], 6.5],
      [
        "first",
        [[T0, 2, 1, at(T0, 9), ...held(1)]],
        [[T0, 2, 2, at(T0, 4), ...held(2)]],
        2,
      ],
      [
        "last",
        [[T0, 2, 1, at(T0, 9), ...held(1)]],
        [[T0, 2, 2, at(T0, 4), ...held(2)]],
        1,
      ],
    ];
    for (const [method, own, kept, expected] of cases) {
      const data = await valuesOf(merged([], own, kept), depth, method);
      assert.deepEqual(data, [[T0, expected]], method);
    }
  });

  it("averages an angle across both tables as one vector", async () => {
    // [ts, count, sum(sin), sum(cos), count(value), min(value), last(value), last(ts)]
    // Three samples east in the base table, one north in the archive: the
    // mean leans east by three to one, not half way.
    const own = [[T0, 3, 3, 0, 3, Math.PI / 2, 1, at(T0, 1)]];
    const kept = [[T0, 1, 0, 1, 1, 0, 0, at(T0, 2)]];
    const data = await valuesOf(
      merged([], own, kept, "rad"),
      "navigation.headingTrue",
      "average",
    );
    assert.equal(data.length, 1);
    assert.ok(Math.abs((data[0][1] as number) - Math.atan2(3, 1)) < 1e-12);
  });

  it("finds no direction where the two tables' angles cancel", async () => {
    const own = [[T0, 1, 1, 0, 1, Math.PI / 2, 1, at(T0, 1)]];
    const kept = [[T0, 1, -1, 0, 1, (3 * Math.PI) / 2, 0, at(T0, 2)]];
    const data = await valuesOf(
      merged([], own, kept, "rad"),
      "navigation.headingTrue",
      "average",
    );
    assert.deepEqual(data, [[T0, null]]);
  });

  it("holds an empty bucket from the table that took the last sample", async () => {
    const captured: CapturedQuery[] = [];
    // [ts, count, sum(value), count(value), last(value), last(ts)]
    const own = [
      [T0, 1, 4, 1, 4, at(T0, 10)],
      [T1, null, null, null, null, null],
    ];
    const kept = [
      [T0, 1, 6, 1, 6, at(T0, 50)],
      [T1, null, null, null, null, null],
    ];
    const p = createHistoryProviderV2(
      tables(captured, own, kept),
      SELF_CONTEXT,
      false,
      () => {},
      () => undefined,
      600_000,
      archive,
    );
    const { data } = await p.getValues({
      ...request(
        "2024-06-01T00:00:00Z",
        "2024-06-01T00:02:00Z",
        "environment.depth.belowTransducer",
      ),
      pathSpecs: [
        {
          path: "environment.depth.belowTransducer",
          aggregate: "average",
          parameter: [],
        },
      ],
    });
    assert.deepEqual(data, [
      [T0, 5],
      [T1, 6],
    ]);
  });

  it("reads raw rows from each table on its own, merged in time order", async () => {
    const captured: CapturedQuery[] = [];
    const own = [
      [at(T0, 1), 1],
      [at(T0, 3), 3],
    ];
    const kept = [
      [at(T0, 2), 2],
      [at(T0, 4), 4],
    ];
    const data = await valuesOf(
      merged(captured, own, kept),
      "environment.depth.belowTransducer",
      "average",
      null,
    );
    assert.deepEqual(data, [
      [at(T0, 1), 1],
      [at(T0, 2), 2],
      [at(T0, 3), 3],
      [at(T0, 4), 4],
    ]);
    assert.match(
      captured[0].sql,
      /^SELECT ts, value FROM signalk WHERE .* ORDER BY ts LIMIT 10000$/,
    );
    assert.match(
      captured[1].sql,
      /^SELECT ts, value FROM signalk_archive WHERE .* ORDER BY ts LIMIT 10000$/,
    );
  });

  it("keeps a merged raw read to the limit one table has", async () => {
    const rows = (offset: number) =>
      Array.from({ length: 10_000 }, (_, i) => [
        new Date(Date.parse(T0) + (2 * i + offset) * 10).toISOString(),
        offset,
      ]);
    const data = await valuesOf(
      merged([], rows(0), rows(1)),
      "environment.depth.belowTransducer",
      "average",
      null,
    );
    assert.equal(data.length, 10_000);
    assert.deepEqual(
      data.slice(0, 4).map((row) => row[1]),
      [0, 1, 0, 1],
    );
  });

  it("counts the archive's grid in the bucket budget, up to the cap", async () => {
    // One-second buckets of a numeric path: its own grid, the text
    // fallback's and, where the archive covers the range, the archive's.
    const ask = (from: string, buckets: number) =>
      merged([], [], []).getValues({
        ...request(
          from,
          new Date(Date.parse(from) + buckets * 1000).toISOString(),
          "environment.depth.belowTransducer",
        ),
        resolution: 1,
      });
    await ask("2024-06-01T00:00:00Z", 333_333);
    await assert.rejects(
      ask("2024-06-01T00:00:00Z", 333_334),
      /up to 1000002 sample buckets/,
    );
    await ask("2025-06-01T00:00:00Z", 500_000);
  });

  it("leaves the archive out of another vessel's reads, which it never holds", async () => {
    const other = "vessels.urn:mrn:imo:mmsi:987654321";
    for (const aggregate of ["first", "middle_index"]) {
      const captured: CapturedQuery[] = [];
      await merged(captured, [], []).getValues({
        ...request(
          "2024-06-01T00:00:00Z",
          "2024-06-02T00:00:00Z",
          "navigation.position",
        ),
        context: other,
        pathSpecs: [{ path: "navigation.position", aggregate, parameter: [] }],
      });
      assert.equal(captured.length, 1, aggregate);
      assert.doesNotMatch(captured[0].sql, /_archive/, aggregate);
    }
    // Nor do its hold seed and its source discovery: the base table's first
    // bucket is empty, so the seed is read, and sourcePolicy=all asks which
    // sources recorded the path.
    for (const [context, archived] of [
      [other, false],
      ["vessels.self", true],
    ] as const) {
      const captured: CapturedQuery[] = [];
      const own = [[T0, null, null, null]];
      await createHistoryProviderV2(
        tables(captured, own, []),
        SELF_CONTEXT,
        true,
        () => {},
        () => undefined,
        600_000,
        archive,
      ).getValues({
        ...request(
          "2024-06-01T00:00:00Z",
          "2024-06-01T00:01:00Z",
          "environment.depth.belowTransducer",
        ),
        context,
        sourcePolicy: "all",
      });
      const seed = captured.find(({ sql }) => / LIMIT -1$/.test(sql));
      const sources = captured.find(({ sql }) =>
        /SELECT DISTINCT source FROM signalk_archive /.test(sql),
      );
      assert.ok(seed, `${context}: the seed is read`);
      assert.equal(/_archive/.test(seed!.sql), archived, `${context}: seed`);
      assert.equal(sources !== undefined, archived, `${context}: sources`);
    }
    // Still within the budget at two grids, which the archive would make
    // three.
    await merged([], [], []).getValues({
      ...request(
        "2024-06-01T00:00:00Z",
        new Date(
          Date.parse("2024-06-01T00:00:00Z") + 400_000_000,
        ).toISOString(),
        "environment.depth.belowTransducer",
      ),
      context: other,
      resolution: 1,
    });
  });

  it("still reads the union for middle_index, which needs one order", async () => {
    const captured: CapturedQuery[] = [];
    await valuesOf(
      merged(captured, [], []),
      "navigation.position",
      "middle_index",
    );
    assert.equal(captured.length, 1);
    assert.match(
      captured[0].sql,
      /FROM \(\(SELECT ts, context, source, lat, lon FROM signalk_position UNION ALL SELECT ts, context, source, lat, lon FROM signalk_position_archive\) ORDER BY ts\) TIMESTAMP\(ts\) WHERE ts >= /,
    );
  });

  it("keeps a range the archive does not cover on the base table alone", async () => {
    const captured: CapturedQuery[] = [];
    await provider(captured).getValues(
      request(
        "2025-06-01T00:00:00Z",
        "2025-06-02T00:00:00Z",
        "navigation.position",
      ),
    );
    assert.match(captured[0].sql, /FROM signalk_position WHERE ts >= /);
    assert.doesNotMatch(captured[0].sql, /_archive/);
  });

  it("lists archived paths and contexts for a covered range", async () => {
    const captured: CapturedQuery[] = [];
    const p = provider(captured);
    const range = {
      from: { toString: () => "2024-01-01T00:00:00Z" },
      to: { toString: () => "2025-01-01T00:00:00Z" },
    } as any;
    await p.getPaths(range);
    await p.getContexts(range);
    assert.match(
      captured[0].sql,
      /SELECT DISTINCT path FROM signalk_archive WHERE/,
    );
    assert.match(
      captured[0].sql,
      /SELECT DISTINCT 'navigation\.position' path FROM signalk_position_archive WHERE/,
    );
    assert.match(
      captured[1].sql,
      /\(SELECT context FROM signalk_archive WHERE [^)]* LATEST ON ts PARTITION BY context\)/,
    );
    assert.match(
      captured[1].sql,
      /\(SELECT context FROM signalk_position_archive WHERE/,
    );
  });
});
