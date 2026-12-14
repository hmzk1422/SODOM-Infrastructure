import { useEffect, useMemo, useState } from "react";
import {
  api,
  fmt,
  type DatabaseInfo,
  type PlaybackDetail,
  type SourceOption,
} from "../api";
import { MultiPathChart, groupPaths } from "../components/MultiPathChart";
import { useStore } from "../store";

type Tab = "databases" | "stores" | "runs";

export function DataView() {
  const { sources, databases, selectSource, setView, refreshSources } = useStore();
  const [tab, setTab] = useState<Tab>("databases");
  const parquet = databases.filter((d) => d.kind === "parquet");
  const stores = databases.filter((d) => d.kind === "store");
  const runs = databases.filter((d) => d.kind === "run");

  return (
    <div className="view">
      <div className="view-head">
        <h1>Data</h1>
        <p>
          Discovered from <span className="mono">uets_db</span> at scan time. Nothing here is a
          hard-coded list: a parquet tree, a daily store or a result directory appears on the next
          scan when it exists on disk.
        </p>
        <div className="grow" />
        <button className="btn" onClick={() => void refreshSources()}>
          Rescan
        </button>
      </div>

      <div className="tabs">
        <button className={tab === "databases" ? "active" : ""} onClick={() => setTab("databases")}>
          Databases <span className="badge-count">{parquet.length}</span>
        </button>
        <button className={tab === "stores" ? "active" : ""} onClick={() => setTab("stores")}>
          Session stores <span className="badge-count">{stores.length}</span>
        </button>
        <button className={tab === "runs" ? "active" : ""} onClick={() => setTab("runs")}>
          Research runs <span className="badge-count">{runs.length || sources?.playbacks.length || 0}</span>
        </button>
      </div>

      {tab === "databases" ? (
        <Databases
          databases={parquet}
          onOpen={(id) => {
            selectSource(id);
            setView("chart");
          }}
        />
      ) : null}
      {tab === "stores" ? (
        <StoreView
          stores={stores}
          onOpen={(id) => {
            selectSource(id);
            setView("chart");
          }}
        />
      ) : null}
      {tab === "runs" ? <Runs /> : null}
    </div>
  );
}

function Databases({ databases, onOpen }: { databases: DatabaseInfo[]; onOpen: (id: string) => void }) {
  const { sourceId } = useStore();
  const [selectedId, setSelectedId] = useState<string | null>(databases[0]?.id ?? null);
  useEffect(() => {
    if (!selectedId && databases.length) setSelectedId(databases[0].id);
  }, [databases, selectedId]);
  const selected = databases.find((d) => d.id === selectedId);

  return (
    <div className="grid-side">
      <div className="panel">
        <div className="panel-head">
          Parquet databases
          <div className="grow" />
          <span className="faint">columns detected from each file's own footer</span>
        </div>
        <div className="scroll-y" style={{ maxHeight: "66vh" }}>
          <table className="data">
            <thead>
              <tr>
                <th>database</th>
                <th>instrument</th>
                <th>coverage (UTC)</th>
                <th style={{ textAlign: "right" }}>days</th>
                <th style={{ textAlign: "right" }}>files</th>
                <th>time / price / qty</th>
                <th />
              </tr>
            </thead>
            <tbody>
              {databases.map((database) => (
                <tr
                  key={database.id}
                  className={`clickable${database.id === selectedId ? " selected" : ""}`}
                  onClick={() => setSelectedId(database.id)}
                >
                  <td className="mono">{database.rel}</td>
                  <td className="mono">{database.symbol ?? "—"}</td>
                  <td className="num">
                    {database.coverage ? `${database.coverage.start} → ${database.coverage.end}` : "—"}
                  </td>
                  <td className="num">{database.coverage?.days_available ?? 0}</td>
                  <td className="num">{database.file_count.toLocaleString("en-US")}</td>
                  <td className="mono faint" style={{ fontSize: 10 }}>
                    {database.time_column ?? "—"} / {database.price_column ?? "—"} /{" "}
                    {database.qty_column ?? "—"}
                  </td>
                  <td>
                    {database.capabilities.includes("candles") ? (
                      <button
                        className={`btn sm${sourceId === database.id ? " active" : ""}`}
                        onClick={(event) => {
                          event.stopPropagation();
                          onOpen(database.id);
                        }}
                      >
                        {sourceId === database.id ? "on chart" : "open"}
                      </button>
                    ) : (
                      <span className="faint" style={{ fontSize: 10 }}>
                        no price column
                      </span>
                    )}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
        {databases.length === 0 ? (
          <div className="note warn" style={{ margin: 10 }}>
            No parquet databases discovered under uets_db.
          </div>
        ) : null}
      </div>

      <div className="panel">
        <div className="panel-head">Database detail</div>
        {selected ? (
          <div className="panel-body col" style={{ gap: 10 }}>
            <dl className="kv">
              <dt>id</dt>
              <dd className="mono">{selected.id}</dd>
              <dt>layout</dt>
              <dd>{selected.layout}</dd>
              <dt>size</dt>
              <dd>{fmt.bytes(selected.size_bytes)}</dd>
              <dt>event filter</dt>
              <dd>
                {selected.event_column ? `${selected.event_column} = ${selected.event_value}` : "none"}
              </dd>
              <dt>capabilities</dt>
              <dd>{selected.capabilities.join(", ")}</dd>
            </dl>
            <div>
              <h4 style={{ margin: "0 0 4px", fontSize: 10, color: "var(--text-2)" }}>SCHEMA</h4>
              <div style={{ maxHeight: 260, overflow: "auto", border: "1px solid var(--line)" }}>
                <table className="data">
                  <tbody>
                    {selected.schema.map((column) => (
                      <tr key={column.name}>
                        <td className="mono">{column.name}</td>
                        <td className="mono faint" style={{ textAlign: "right" }}>
                          {column.type}
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            </div>
          </div>
        ) : null}
      </div>
    </div>
  );
}

function StoreView({
  stores,
  onOpen,
}: {
  stores: DatabaseInfo[];
  onOpen: (id: string) => void;
}) {
  const { sourceId, sources } = useStore();
  const [selectedStore, setSelectedStore] = useState<string | null>(stores[0]?.id ?? null);
  useEffect(() => {
    if (!stores.some((s) => s.id === selectedStore)) setSelectedStore(stores[0]?.id ?? null);
  }, [stores, selectedStore]);
  const store = stores.find((s) => s.id === selectedStore);
  const days = store?.days ?? [];
  const coverage = store?.coverage;

  return (
    <div className="grid-side">
      <div className="panel">
        <div className="panel-head">Session stores (live-session format)</div>
        <table className="data">
          <thead>
            <tr>
              <th>store</th>
              <th>layout</th>
              <th>days</th>
              <th>manifests</th>
            </tr>
          </thead>
          <tbody>
            {stores.map((item) => (
              <tr
                key={item.id}
                className={`clickable${item.id === selectedStore ? " selected" : ""}`}
                onClick={() => setSelectedStore(item.id)}
              >
                <td className="mono">{item.rel}</td>
                <td className="mono faint">{item.layout}</td>
                <td className="num">{item.coverage?.days_available ?? 0}</td>
                <td className="mono faint">
                  {item.detail?.manifest && Object.keys(item.detail.manifest as object).length
                    ? "playback_history manifest"
                    : "—"}
                </td>
              </tr>
            ))}
          </tbody>
        </table>
        {stores.length === 0 ? (
          <div className="note warn" style={{ margin: 10 }}>
            No session stores under uets_db.
          </div>
        ) : null}
      </div>

      <div className="panel">
        <div className="panel-head">
          {store ? store.rel : "Select a store"}
          <div className="grow" />
          <span className="faint">
            {coverage ? `${coverage.start} → ${coverage.end}` : ""}
          </span>
        </div>
        <div className="panel-body col" style={{ gap: 6 }}>
          {(sources?.sessions ?? [])
            .filter((option) => option.store === store?.rel)
            .map((option: SourceOption) => (
              <div key={option.id} className="row spread" style={{ gap: 8 }}>
                <span className="mono">{option.day}</span>
                <span className="faint mono">{option.symbol}</span>
                <button className={`btn sm${sourceId === option.id ? " active" : ""}`} onClick={() => onOpen(option.id)}>
                  {sourceId === option.id ? "on chart" : "load chart"}
                </button>
              </div>
            ))}
          {days.length === 0 ? <div className="faint">no day directories</div> : null}
          {store?.detail?.manifest ? (
            <pre className="code" style={{ maxHeight: 200 }}>
              {JSON.stringify(store.detail.manifest, null, 2)}
            </pre>
          ) : null}
        </div>
      </div>
    </div>
  );
}

function Runs() {
  const { sources } = useStore();
  const playbacks: SourceOption[] = sources?.playbacks ?? [];
  const [selectedId, setSelectedId] = useState<string | null>(playbacks[0]?.id ?? null);
  const [detail, setDetail] = useState<PlaybackDetail | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [filter, setFilter] = useState("");

  const filtered = useMemo(
    () =>
      playbacks.filter(
        (p) =>
          !filter ||
          p.id.toLowerCase().includes(filter.toLowerCase()) ||
          (p.strategy ?? "").toLowerCase().includes(filter.toLowerCase()) ||
          (p.method ?? "").toLowerCase().includes(filter.toLowerCase()),
      ),
    [playbacks, filter],
  );

  useEffect(() => {
    if (!selectedId) {
      setDetail(null);
      return;
    }
    let alive = true;
    setError(null);
    api
      .playback(selectedId)
      .then((payload) => alive && setDetail(payload))
      .catch((err) => alive && setError(String(err)));
    return () => {
      alive = false;
    };
  }, [selectedId]);

  const paths = detail ? groupPaths(detail.equity) : [];

  return (
    <div className="grid-side">
      <div className="panel" style={{ display: "flex", flexDirection: "column", minHeight: 0 }}>
        <div className="panel-head">
          Research runs
          <div className="grow" />
          <input
            className="input"
            placeholder="filter run / strategy / method"
            value={filter}
            onChange={(event) => setFilter(event.target.value)}
            style={{ width: 220, padding: "2px 6px", fontSize: 11 }}
          />
        </div>
        <div className="scroll-y" style={{ maxHeight: "60vh" }}>
          <table className="data">
            <thead>
              <tr>
                <th>run</th>
                <th>method</th>
                <th>strategy</th>
                <th style={{ textAlign: "right" }}>trades</th>
                <th style={{ textAlign: "right" }}>cum. return</th>
              </tr>
            </thead>
            <tbody>
              {filtered.slice(0, 400).map((playback) => (
                <tr
                  key={playback.id}
                  className={`clickable${playback.id === selectedId ? " selected" : ""}`}
                  onClick={() => setSelectedId(playback.id)}
                >
                  <td className="mono">{playback.id}</td>
                  <td className="mono faint">{playback.method}</td>
                  <td className="mono">{playback.strategy}</td>
                  <td className="num">{playback.total_trades ?? "—"}</td>
                  <td className="num">
                    {playback.cumulative_return_mean === null || playback.cumulative_return_mean === undefined
                      ? "—"
                      : fmt.pct(playback.cumulative_return_mean)}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
        <div className="note" style={{ margin: 8 }}>
          {filtered.length} of {playbacks.length} runs shown.
        </div>
      </div>

      <div className="panel">
        <div className="panel-head">Multi-path result</div>
        {error ? <div className="note err" style={{ margin: 10 }}>{error}</div> : null}
        {detail ? (
          <div className="panel-body col" style={{ gap: 10 }}>
            <dl className="kv">
              <dt>run</dt>
              <dd className="mono">{detail.run_id}</dd>
              <dt>method</dt>
              <dd>{detail.method}</dd>
              <dt>strategy</dt>
              <dd>{detail.strategy}</dd>
              <dt>paths</dt>
              <dd>{detail.paths_run ?? paths.length}</dd>
              <dt>trades</dt>
              <dd>{detail.total_trades ?? "—"}</dd>
              <dt>equity points</dt>
              <dd>{detail.equity.length.toLocaleString("en-US")}</dd>
            </dl>
            <MultiPathChart paths={paths} />
            {detail.report ? (
              <>
                <h4 style={{ margin: 0, fontSize: 10, color: "var(--text-2)" }}>REPORT</h4>
                <pre className="code" style={{ maxHeight: 220 }}>{detail.report}</pre>
              </>
            ) : null}
          </div>
        ) : (
          <div className="panel-body faint">Select a run to see every equity path and the report.</div>
        )}
      </div>
    </div>
  );
}
