import { useCallback, useEffect, useMemo, useState } from "react";
import { api, type UetsCommand, type UetsStatus } from "../api";
import { useStore } from "../store";

const SELECTORS = ["pwf", "rpwf", "mc", "cpcv", "playback"];

/** Run the real UETS engine from SODOM: the command string is
 *  `strategy@selector`, exactly the grammar the engine dispatches on. */
export function UetsView() {
  const { databases, refreshSources } = useStore();
  const [status, setStatus] = useState<UetsStatus | null>(null);
  const [selected, setSelected] = useState<string | null>(null);
  const [strategy, setStrategy] = useState("");
  const [selector, setSelector] = useState("playback");
  const [symbol, setSymbol] = useState("btcusdt");
  const [replayPath, setReplayPath] = useState("");
  const [error, setError] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);
  const [historySource, setHistorySource] = useState<string>("store:live_db");
  const [historyDay, setHistoryDay] = useState("");
  const [historyResult, setHistoryResult] = useState<Record<string, unknown> | null>(null);

  const refresh = useCallback(async () => {
    try {
      const payload = await api.uets();
      setStatus(payload);
      setError(null);
      if (!strategy && payload.strategies.length) setStrategy(payload.strategies[0].name);
      if (!selected && payload.commands.length) setSelected(payload.commands[0].id);
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err));
    }
  }, [selected, strategy]);

  useEffect(() => {
    void refresh();
  }, [refresh]);

  // Poll while a command runs so the log and status stay true.
  useEffect(() => {
    if (!selected) return;
    const running = status?.commands.find((c) => c.id === selected)?.status === "running";
    if (!running) return;
    const handle = window.setInterval(() => void refresh(), 2000);
    return () => window.clearInterval(handle);
  }, [selected, status, refresh]);

  const command = useMemo<UetsCommand | null>(
    () => status?.commands.find((c) => c.id === selected) ?? null,
    [status, selected],
  );

  const stores = databases.filter((d) => d.kind === "store");
  const sourceStore = stores.find((d) => d.id === historySource);
  // Playback is a *mode* in the engine: the identity stays `strategy@asset`
  // and the mode comes from the generated execution YAML.
  const identity =
    selector === "live" || selector === "playback"
      ? `${strategy || "?"}@${symbol}${selector === "playback" ? " (mode: playback)" : ""}`
      : `${strategy || "?"}@${selector}`;

  const run = async () => {
    if (!strategy) return;
    setBusy(true);
    setError(null);
    try {
      const result = await api.uetsRun({
        strategy,
        selector: selector === "live" ? symbol : selector,
        replay_path: replayPath || null,
        asset: symbol,
      });
      setSelected(result.id);
      await refresh();
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err));
    } finally {
      setBusy(false);
    }
  };

  return (
    <div className="view">
      <div className="view-head">
        <h1>UETS</h1>
        <p>
          SODOM launches the real engine ({status?.engine.binary ?? "binary not found"}) and reports
          the process it started. Selectors:{" "}
          {Object.entries(status?.engine.selectors ?? {})
            .map(([key, label]) => `${key} (${label})`)
            .join(", ")}
          .
        </p>
        <div className="grow" />
        <button className="btn" onClick={() => void refresh()}>
          Refresh
        </button>
      </div>

      {error ? <div className="note err">{error}</div> : null}
      {status && !status.engine.available ? (
        <div className="note warn">
          Engine binary missing. Build it once with: <span className="mono">{status.engine.build}</span>
        </div>
      ) : null}

      <div className="grid-side">
        <div className="col" style={{ gap: 10 }}>
          <div className="panel">
            <div className="panel-head">Run a strategy</div>
            <div className="panel-body form-grid">
              <label className="field">
                <span>Strategy (scanned from uets_hot/strategy)</span>
                <select className="input" value={strategy} onChange={(e) => setStrategy(e.target.value)}>
                  {(status?.strategies ?? []).map((item) => (
                    <option key={item.id} value={item.name}>
                      {item.name} · {item.runtime} · type {item.engine_type || "unset"}
                    </option>
                  ))}
                </select>
                <small>
                  {(status?.strategies ?? []).length} bundles discovered: no list is maintained in
                  SODOM.
                </small>
              </label>
              <label className="field">
                <span>Selector</span>
                <select className="input" value={selector} onChange={(e) => setSelector(e.target.value)}>
                  {SELECTORS.map((item) => (
                    <option key={item} value={item}>
                      {item}
                    </option>
                  ))}
                  <option value="live">live (strategy@symbol)</option>
                </select>
              </label>
              {selector === "live" ? (
                <label className="field">
                  <span>Asset (live supervisor)</span>
                  <input className="input" value={symbol} onChange={(e) => setSymbol(e.target.value)} />
                </label>
              ) : null}
              {selector === "playback" ? (
                <label className="field full">
                  <span>Replay capture (blank = newest under uets_db/live_capture)</span>
                  <input
                    className="input"
                    placeholder="uets_db/live_capture/BTCUSDT_....jsonl"
                    value={replayPath}
                    onChange={(e) => setReplayPath(e.target.value)}
                  />
                </label>
              ) : null}
              <div className="field full row" style={{ gap: 10, alignItems: "center" }}>
                <span className="mono">{identity}</span>
                <div className="grow" />
                <button className="btn primary" onClick={() => void run()} disabled={busy || !strategy}>
                  {busy ? "Starting…" : "Run"}
                </button>
              </div>
            </div>
          </div>

          <div className="panel">
            <div className="panel-head">Commands</div>
            <table className="data">
              <thead>
                <tr>
                  <th>command</th>
                  <th>mode</th>
                  <th>status</th>
                  <th style={{ textAlign: "right" }}>pid</th>
                  <th>started</th>
                </tr>
              </thead>
              <tbody>
                {(status?.commands ?? []).map((item) => (
                  <tr
                    key={item.id}
                    className={`clickable${item.id === selected ? " selected" : ""}`}
                    onClick={() => setSelected(item.id)}
                  >
                    <td className="mono">{item.identity}</td>
                    <td className="mono faint">{item.mode}</td>
                    <td>
                      <span
                        className={`tag ${
                          item.status === "completed"
                            ? "ok"
                            : item.status === "failed"
                              ? "err"
                              : item.status === "running"
                                ? "accent"
                                : "warn"
                        }`}
                      >
                        {item.status}
                        {item.exit_code !== null ? ` (${item.exit_code})` : ""}
                      </span>
                    </td>
                    <td className="num">{item.pid ?? "—"}</td>
                    <td className="mono faint">{item.started_at.slice(11, 19)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
            {status?.commands.length === 0 ? (
              <div className="note" style={{ margin: 10 }}>
                No commands yet.
              </div>
            ) : null}
          </div>

          <div className="panel">
            <div className="panel-head">Playback history (live-session format)</div>
            <div className="panel-body col" style={{ gap: 8 }}>
              <div className="row" style={{ gap: 8, alignItems: "flex-end" }}>
                <label className="field" style={{ flex: 1 }}>
                  <span>Source store</span>
                  <select
                    className="input"
                    value={historySource}
                    onChange={(e) => {
                      setHistorySource(e.target.value);
                      setHistoryDay("");
                    }}
                  >
                    {stores.map((store) => (
                      <option key={store.id} value={store.id}>
                        {store.rel}
                      </option>
                    ))}
                  </select>
                </label>
                <label className="field" style={{ flex: 1 }}>
                  <span>Day</span>
                  <select className="input" value={historyDay} onChange={(e) => setHistoryDay(e.target.value)}>
                    <option value="">select…</option>
                    {(sourceStore?.days ?? []).map((day) => (
                      <option key={day} value={day}>
                        {day}
                      </option>
                    ))}
                  </select>
                </label>
                <button
                  className="btn"
                  disabled={!historyDay}
                  onClick={async () => {
                    try {
                      const result = await api.buildPlaybackHistory({
                        source: historySource,
                        day: historyDay,
                      });
                      setHistoryResult(result.record);
                      await refreshSources();
                    } catch (err) {
                      setError(err instanceof Error ? err.message : String(err));
                    }
                  }}
                >
                  Re-store
                </button>
              </div>
              <div className="faint" style={{ fontSize: 10 }}>
                Copies trades / portfolio / telemetry into{" "}
                <span className="mono">uets_db/playback_history/&lt;day&gt;/</span> with the schema a
                live session writes, so the session reader and the chart treat it identically.
              </div>
              {historyResult ? (
                <pre className="code" style={{ maxHeight: 160 }}>
                  {JSON.stringify(historyResult, null, 2)}
                </pre>
              ) : null}
            </div>
          </div>
        </div>

        <div className="panel">
          <div className="panel-head">
            {command ? command.identity : "Command"}
            <div className="grow" />
            {command?.status === "running" ? (
              <button
                className="btn sm danger"
                onClick={async () => {
                  await api.uetsStop(command.id);
                  await refresh();
                }}
              >
                Stop
              </button>
            ) : null}
          </div>
          {command ? (
            <div className="panel-body col" style={{ gap: 8 }}>
              <dl className="kv">
                <dt>argv</dt>
                <dd className="mono" style={{ fontSize: 10 }}>
                  {command.argv.join(" ")}
                </dd>
                <dt>mode</dt>
                <dd>
                  {command.mode}

                  {command.asset ? ` · ${command.asset}` : ""}
                </dd>
                <dt>config</dt>
                <dd className="mono" style={{ fontSize: 10 }}>
                  {command.execution_config ?? "engine default"}
                </dd>
                <dt>log</dt>
                <dd className="mono" style={{ fontSize: 10 }}>
                  {command.log_path}
                </dd>
                <dt>runtime</dt>
                <dd>
                  {command.started_at.slice(11, 19)}
                  {command.finished_at ? ` → ${command.finished_at.slice(11, 19)}` : ""}
                </dd>
              </dl>
              <pre className="code" style={{ maxHeight: 520 }}>
                {(command.log?.lines ?? []).join("\n") || "no output yet"}
              </pre>
            </div>
          ) : (
            <div className="panel-body faint">Start a command or select one.</div>
          )}
        </div>
      </div>

      <div className="panel" style={{ marginTop: 10 }}>
        <div className="panel-head">
          Discovered UETS bundles
          <div className="grow" />
          <span className="faint">{(status?.strategies ?? []).length} folders with trade.yaml</span>
        </div>
        <table className="data">
          <thead>
            <tr>
              <th>name</th>
              <th>runtime</th>
              <th>engine type</th>
              <th>version</th>
              <th>path</th>
              <th>read-only</th>
            </tr>
          </thead>
          <tbody>
            {(status?.strategies ?? []).map((item) => (
              <tr key={item.id}>
                <td className="mono">{item.name}</td>
                <td className="mono faint">{item.runtime}</td>
                <td className="mono">{item.engine_type || "—"}</td>
                <td className="mono faint">{item.version}</td>
                <td className="mono faint" style={{ fontSize: 10 }}>
                  {item.install_target}
                </td>
                <td>{item.read_only ? <span className="tag">uets</span> : <span className="tag accent">sodom</span>}</td>
              </tr>
            ))}
          </tbody>
        </table>
        <div className="note" style={{ margin: 10 }}>
          Databases on disk: {databases.length} · playback history root{" "}
          <span className="mono">uets_db/playback_history</span>
        </div>
      </div>
    </div>
  );
}

