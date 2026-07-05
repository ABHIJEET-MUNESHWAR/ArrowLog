import { useCallback, useEffect, useState } from "react";
import {
  ResultRow,
  StoreStats,
  ingestScalar,
  runSql,
  storeStats,
} from "./api";

const box: React.CSSProperties = {
  border: "1px solid #d0d7de",
  borderRadius: 8,
  padding: 16,
  marginBottom: 16,
};

const stat: React.CSSProperties = {
  display: "inline-block",
  minWidth: 120,
  padding: "8px 16px",
  marginRight: 12,
  background: "#f6f8fa",
  borderRadius: 8,
  textAlign: "center",
};

export function App() {
  const [stats, setStats] = useState<StoreStats | null>(null);
  const [rows, setRows] = useState<ResultRow[]>([]);
  const [error, setError] = useState<string | null>(null);

  // ingest form
  const [entityPath, setEntityPath] = useState("/robot/imu");
  const [timeline, setTimeline] = useState("log_time");
  const [timePoint, setTimePoint] = useState(1);
  const [component, setComponent] = useState("accel_x");
  const [scalar, setScalar] = useState(9.81);

  // SQL box
  const [sql, setSql] = useState("SELECT * FROM records ORDER BY time_point DESC LIMIT 20");

  const refresh = useCallback(async () => {
    try {
      setStats(await storeStats());
      setError(null);
    } catch (e) {
      setError(String(e));
    }
  }, []);

  useEffect(() => {
    refresh();
    const t = setInterval(refresh, 4000);
    return () => clearInterval(t);
  }, [refresh]);

  const onIngest = async () => {
    await ingestScalar(entityPath, timeline, timePoint, component, scalar).catch((e) =>
      setError(String(e)),
    );
    setTimePoint((p) => p + 1);
    refresh();
  };

  const onRunSql = async () => {
    try {
      setRows(await runSql(sql));
      setError(null);
    } catch (e) {
      setError(String(e));
    }
  };

  return (
    <main style={{ fontFamily: "system-ui, sans-serif", maxWidth: 960, margin: "24px auto", padding: 16 }}>
      <h1>ArrowLog Console</h1>
      <p style={{ color: "#57606a" }}>Columnar multimodal telemetry store · Arrow + DataFusion</p>
      {error && <div style={{ ...box, color: "#cf222e" }}>Error: {error}</div>}

      <section style={box}>
        <h2>Store</h2>
        <div style={stat}>
          <div style={{ fontSize: 24, fontWeight: 700 }}>{stats?.rows ?? "—"}</div>
          <div style={{ color: "#57606a" }}>rows</div>
        </div>
        <div style={stat}>
          <div style={{ fontSize: 24, fontWeight: 700 }}>{stats?.entities ?? "—"}</div>
          <div style={{ color: "#57606a" }}>entities</div>
        </div>
        <div style={stat}>
          <div style={{ fontSize: 24, fontWeight: 700 }}>{stats?.timelines ?? "—"}</div>
          <div style={{ color: "#57606a" }}>timelines</div>
        </div>
        <div style={stat}>
          <div style={{ fontSize: 24, fontWeight: 700 }}>{stats?.partitions ?? "—"}</div>
          <div style={{ color: "#57606a" }}>partitions</div>
        </div>
      </section>

      <section style={box}>
        <h2>Ingest scalar record</h2>
        <input value={entityPath} onChange={(e) => setEntityPath(e.target.value)} placeholder="entityPath" />{" "}
        <input value={timeline} onChange={(e) => setTimeline(e.target.value)} placeholder="timeline" style={{ width: 100 }} />{" "}
        <input
          type="number"
          value={timePoint}
          onChange={(e) => setTimePoint(Number(e.target.value))}
          style={{ width: 80 }}
          title="timePoint"
        />{" "}
        <input value={component} onChange={(e) => setComponent(e.target.value)} placeholder="component" style={{ width: 110 }} />{" "}
        <input
          type="number"
          value={scalar}
          onChange={(e) => setScalar(Number(e.target.value))}
          style={{ width: 90 }}
          title="scalar"
        />{" "}
        <button onClick={onIngest}>Ingest</button>
      </section>

      <section style={box}>
        <h2>SQL (DataFusion)</h2>
        <textarea
          value={sql}
          onChange={(e) => setSql(e.target.value)}
          rows={3}
          style={{ width: "100%", fontFamily: "monospace" }}
        />
        <button onClick={onRunSql} style={{ marginTop: 8 }}>Run query</button>
        <table style={{ width: "100%", borderCollapse: "collapse", marginTop: 12 }}>
          <thead>
            <tr>
              <th align="left">Entity</th>
              <th>Timeline</th>
              <th>Time</th>
              <th>Component</th>
              <th>Kind</th>
              <th>Value</th>
            </tr>
          </thead>
          <tbody>
            {rows.map((r, i) => (
              <tr key={i}>
                <td>{r.entityPath}</td>
                <td align="center">{r.timeline}</td>
                <td align="center">{r.timePoint}</td>
                <td align="center">{r.component}</td>
                <td align="center">{r.valueKind}</td>
                <td align="center">
                  {r.scalar ?? r.text ?? (r.blobLen != null ? `${r.blobLen} B` : "—")}
                </td>
              </tr>
            ))}
          </tbody>
        </table>
        {rows.length === 0 && <p style={{ color: "#57606a" }}>No rows yet — run a query.</p>}
      </section>
    </main>
  );
}
