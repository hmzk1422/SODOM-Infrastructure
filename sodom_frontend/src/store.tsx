import {
  createContext,
  useCallback,
  useContext,
  useEffect,
  useMemo,
  useRef,
  useState,
  type ReactNode,
} from "react";
import {
  ApiError,
  api,
  type Bar,
  type BookRangeResponse,
  type BookResponse,
  type CandleResponse,
  type DatabaseInfo,
  type FootprintResponse,
  type LiveTrade,
  type SourceOption,
  type SourcesResponse,
  type StoreSession,
} from "./api";

export type View = "chart" | "strategy" | "research" | "data" | "center" | "uets";

/** Timeframes the UI offers. Footprint/L2 sources are not limited to these. */
export const TIMEFRAMES: { label: string; seconds: number }[] = [
  { label: "1s", seconds: 1 },
  { label: "5s", seconds: 5 },
  { label: "15s", seconds: 15 },
  { label: "1m", seconds: 60 },
  { label: "5m", seconds: 300 },
  { label: "15m", seconds: 900 },
  { label: "1h", seconds: 3600 },
  { label: "4h", seconds: 14400 },
];

/** Target number of bars per loaded buffer. */
const BUFFER_BARS = 420;

export interface LayoutState {
  footprint: number;
  lob: number;
  inspectorOpen: boolean;
  footprintOpen: boolean;
  lobOpen: boolean;
  interval: number;
}

const DEFAULT_LAYOUT: LayoutState = {
  footprint: 260,
  lob: 330,
  inspectorOpen: true,
  footprintOpen: true,
  lobOpen: true,
  interval: 60,
};

const LAYOUT_KEY = "sodom.layout.v1";

function readLayout(): LayoutState {
  try {
    const raw = localStorage.getItem(LAYOUT_KEY);
    if (!raw) return DEFAULT_LAYOUT;
    return { ...DEFAULT_LAYOUT, ...(JSON.parse(raw) as Partial<LayoutState>) };
  } catch {
    return DEFAULT_LAYOUT;
  }
}

interface Store {
  view: View;
  setView: (view: View) => void;

  sources: SourcesResponse | null;
  databases: DatabaseInfo[];
  sourceId: string | null;
  source: SourceOption | null;
  selectSource: (id: string) => void;

  symbol: string;
  interval: number;
  setInterval: (seconds: number) => void;

  range: { start: number; end: number } | null;
  candles: CandleResponse | null;
  footprint: FootprintResponse | null;
  /** Why the footprint pane has no data, when the request failed. */
  footprintReason: string | null;
  bookRange: BookRangeResponse | null;

  /** Decoded session for a store source (trades + brackets). */
  session: StoreSession | null;
  trades: LiveTrade[];
  /** Market database the candles of a session source came from. */
  sessionMarket: string | null;

  loading: boolean;
  error: string | null;
  notice: string | null;
  reload: () => void;
  refreshSources: () => Promise<void>;

  selectedTs: number | null;
  setSelectedTs: (ts: number | null) => void;
  hoveredBar: Bar | null;
  setHoveredBar: (bar: Bar | null) => void;

  book: BookResponse | null;
  bookLoading: boolean;

  layout: LayoutState;
  setLayout: (patch: Partial<LayoutState>) => void;

  /** Total number of whole bars currently loaded. */
  barCount: number;
  /** Move the loading window by a multiple of its span. */
  shiftWindow: (fraction: number) => void;
  /** Centre the selection on a specific instant. */
  jumpTo: (ms: number) => void;
}

const StoreContext = createContext<Store | null>(null);

/** First market database whose coverage contains `day` for `symbol`. */
export function marketDatabaseFor(
  sources: SourcesResponse | null,
  symbol: string,
  day: string,
): string | null {
  const candidates = (sources?.market ?? []).filter(
    (option) =>
      (option.symbol ?? "").toUpperCase() === symbol.toUpperCase() &&
      option.coverage &&
      day >= option.coverage.start &&
      day <= option.coverage.end &&
      option.databases?.length,
  );
  return candidates[0]?.databases?.[0] ?? null;
}

export function StoreProvider({ children }: { children: ReactNode }) {
  const [view, setView] = useState<View>("chart");
  const [sources, setSources] = useState<SourcesResponse | null>(null);
  const [databases, setDatabases] = useState<DatabaseInfo[]>([]);
  const [sourceId, setSourceId] = useState<string | null>(null);
  const [interval, setInterval] = useState<number>(DEFAULT_LAYOUT.interval);
  const [range, setRange] = useState<{ start: number; end: number } | null>(null);
  const [candles, setCandles] = useState<CandleResponse | null>(null);
  const [footprint, setFootprint] = useState<FootprintResponse | null>(null);
  const [footprintReason, setFootprintReason] = useState<string | null>(null);
  const [bookRange, setBookRange] = useState<BookRangeResponse | null>(null);
  const [session, setSession] = useState<StoreSession | null>(null);
  const [sessionMarket, setSessionMarket] = useState<string | null>(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [notice, setNotice] = useState<string | null>(null);
  const [selectedTs, setSelectedTs] = useState<number | null>(null);
  const [hoveredBar, setHoveredBar] = useState<Bar | null>(null);
  const [book, setBook] = useState<BookResponse | null>(null);
  const [bookLoading, setBookLoading] = useState(false);
  const [layout, setLayoutState] = useState<LayoutState>(readLayout);

  const requestSeq = useRef(0);
  const datasetRef = useRef<string | undefined>(undefined);

  const source = useMemo(() => {
    if (!sources || !sourceId) return null;
    return (
      sources.market.find((s) => s.id === sourceId) ??
      sources.sessions.find((s) => s.id === sourceId) ??
      null
    );
  }, [sources, sourceId]);

  const symbol = source?.symbol ?? "BTCUSDT";

  const setLayout = useCallback((patch: Partial<LayoutState>) => {
    setLayoutState((prev) => {
      const next = { ...prev, ...patch };
      try {
        localStorage.setItem(LAYOUT_KEY, JSON.stringify(next));
      } catch {
        /* storage may be disabled; layout still applies for the session */
      }
      return next;
    });
  }, []);

  const loadSources = useCallback(async () => {
    const [sourceList, databaseList] = await Promise.all([api.sources(), api.databases()]);
    setSources(sourceList);
    setDatabases(databaseList.databases);
    return sourceList;
  }, []);

  const refreshSources = useCallback(async () => {
    try {
      const list = await loadSources();
      setSourceId((current) => current ?? list.default);
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err));
    }
  }, [loadSources]);

  /* ------------------------------------------------------------- bootstrap */

  useEffect(() => {
    let alive = true;
    (async () => {
      try {
        const list = await loadSources();
        if (!alive) return;
        setSourceId(list.default);
      } catch (err) {
        if (alive) setError(err instanceof Error ? err.message : String(err));
      }
    })();
    return () => {
      alive = false;
    };
  }, [loadSources]);

  /* ---------------------------------------------------------- window setup */

  const defaultWindow = useCallback(
    (secs: number): { start: number; end: number } | null => {
      if (!source?.coverage) return null;
      const end = Date.parse(`${source.coverage.end}T23:59:59Z`);
      if (Number.isNaN(end)) return null;
      return { start: end - secs * BUFFER_BARS * 1000, end };
    },
    [source],
  );

  const load = useCallback(
    async (window: { start: number; end: number }, secs: number, datasetId?: string) => {
      const seq = ++requestSeq.current;
      datasetRef.current = datasetId;
      setLoading(true);
      setError(null);
      setNotice(null);
      setRange(window);
      const startIso = new Date(window.start).toISOString();
      const endIso = new Date(window.end).toISOString();
      try {
        const candleData = await api.candles({
          symbol,
          start: startIso,
          end: endIso,
          interval: secs,
          dataset_id: datasetId,
        });
        if (seq !== requestSeq.current) return;
        setCandles(candleData);
        setHoveredBar(null);
        setSelectedTs((prev) => {
          if (prev && prev >= window.start && prev <= window.end) return prev;
          const last = candleData.bars.at(-1);
          return last ? last.t : candleData.window.end;
        });

        if (candleData.bars.length === 0) {
          setNotice("No trades in this window. The dataset may have a gap here.");
        }

        // Footprint tick: 10 USD for BTC-like prices, otherwise 0.01% of price.
        const lastClose = candleData.bars.at(-1)?.c ?? 1;
        const tick = lastClose > 1000 ? 10 : Number((lastClose * 0.0001).toPrecision(2));

        const footRequest = source?.capabilities?.includes("footprint")
          ? api.footprint({
              symbol,
              start: startIso,
              end: endIso,
              interval: secs,
              tick,
            })
          : Promise.resolve(null);
        const rangeRequest = api.bookRange({ symbol, start: startIso, end: endIso }).catch((err) => {
          // Book range is an enhancement; keep the chart usable and say why.
          return { symbol, source: "unavailable", states: [], reason: String(err) } as BookRangeResponse & {
            reason: string;
          };
        });

        const [foot, bookSeries] = await Promise.all([footRequest.catch((err) => err), rangeRequest]);
        if (seq !== requestSeq.current) return;

        if (foot instanceof Error) {
          setFootprint(null);
          setFootprintReason(foot.message);
          setNotice((prev) => prev ?? `Footprint unavailable: ${foot.message}`);
        } else if (foot) {
          setFootprint(foot);
          setFootprintReason(null);
        } else {
          setFootprint(null);
          setFootprintReason(
            source?.capabilities?.includes("footprint")
              ? null
              : `source ${source?.id ?? "?"} has no trade records, so there is no aggressor split to draw`,
          );
        }

        if (bookSeries instanceof Error) {
          setBookRange(null);
        } else {
          setBookRange(bookSeries);
          const reason = (bookSeries as { reason?: string }).reason;
          if (reason && bookSeries.states.length === 0) {
            setNotice((prev) => prev ?? `No reconstructed book in this window (${shortReason(reason)})`);
          }
        }
      } catch (err) {
        if (seq !== requestSeq.current) return;
        setCandles(null);
        setFootprint(null);
        setBookRange(null);
        setError(err instanceof ApiError ? err.message : String(err));
      } finally {
        if (seq === requestSeq.current) setLoading(false);
      }
    },
    [symbol, source],
  );

  /* --------------------------------------------------------------- session */

  useEffect(() => {
    if (!source || source.type !== "session" || !sources) {
      setSession(null);
      setSessionMarket(null);
      return;
    }
    let alive = true;
    (async () => {
      setLoading(true);
      setError(null);
      try {
        const store = source.store ?? "";
        const day = source.day ?? "";
        const detail = await api.storeSession({
          store,
          day,
          max_trades: 20000,
          max_portfolios: 4000,
        });
        if (!alive) return;
        setSession(detail);
        const market = marketDatabaseFor(sources, detail.symbol, day);
        setSessionMarket(market);
        if (detail.start_ms && detail.end_ms) {
          const pad = Math.max(60 * 60 * 1000, Math.round((detail.end_ms - detail.start_ms) * 0.15));
          await load(
            { start: detail.start_ms - pad, end: detail.end_ms + pad },
            interval,
            market ?? undefined,
          );
        } else {
          setNotice(`Session ${day} has no trades or portfolio snapshots to place on the chart.`);
        }
      } catch (err) {
        if (alive) setError(err instanceof Error ? err.message : String(err));
      } finally {
        if (alive) setLoading(false);
      }
    })();
    return () => {
      alive = false;
    };
  }, [source, sources, interval, load]);

  /* ---------------------------------------------------------- market source */

  useEffect(() => {
    if (!source || source.type === "session") return;
    const window = defaultWindow(interval);
    if (window) void load(window, interval, source.databases?.[0]);
  }, [source, interval, defaultWindow, load]);

  const reload = useCallback(() => {
    if (range) void load(range, interval, datasetRef.current);
  }, [range, interval, load]);

  const shiftWindow = useCallback(
    (fraction: number) => {
      if (!range) return;
      const span = range.end - range.start;
      const delta = Math.round(span * fraction);
      void load({ start: range.start + delta, end: range.end + delta }, interval, datasetRef.current);
    },
    [range, interval, load],
  );

  const jumpTo = useCallback(
    (ms: number) => {
      const window = defaultWindow(interval);
      const span = window ? window.end - window.start : interval * BUFFER_BARS * 1000;
      void load(
        { start: Math.round(ms - span / 2), end: Math.round(ms + span / 2) },
        interval,
        datasetRef.current,
      );
    },
    [defaultWindow, interval, load],
  );

  /* --------------------------------------------------------------- the book */

  useEffect(() => {
    if (!selectedTs || !layout.lobOpen) return;
    let alive = true;
    setBookLoading(true);
    const handle = window.setTimeout(async () => {
      try {
        const payload = await api.book({
          symbol,
          ts: Math.round(selectedTs),
          profile_window_ms: 60000,
        });
        if (alive) setBook(payload);
      } catch {
        if (alive) setBook(null);
      } finally {
        if (alive) setBookLoading(false);
      }
    }, 90);
    return () => {
      alive = false;
      window.clearTimeout(handle);
    };
  }, [selectedTs, symbol, layout.lobOpen]);

  const value: Store = {
    view,
    setView,
    sources,
    databases,
    sourceId,
    source,
    selectSource: setSourceId,
    symbol,
    interval,
    setInterval: (seconds) => setInterval(seconds),
    range,
    candles,
    footprint,
    footprintReason,
    bookRange,
    session,
    trades: session?.trades ?? [],
    sessionMarket,
    loading,
    error,
    notice,
    reload,
    refreshSources,
    selectedTs,
    setSelectedTs,
    hoveredBar,
    setHoveredBar,
    book,
    bookLoading,
    layout,
    setLayout,
    barCount: candles?.bars.length ?? 0,
    shiftWindow,
    jumpTo,
  };

  return <StoreContext.Provider value={value}>{children}</StoreContext.Provider>;
}

export function useStore(): Store {
  const store = useContext(StoreContext);
  if (!store) throw new Error("useStore must be used inside StoreProvider");
  return store;
}

function shortReason(reason: string): string {
  if (reason.includes("no reconstructed book dataset")) {
    return "run UETS lob_replay to produce book_state for this symbol";
  }
  return reason.length > 120 ? `${reason.slice(0, 117)}…` : reason;
}

/** Convert a footprint tick into a readable string. */
export function tickLabel(tick: number): string {
  if (tick >= 1) return `$${tick}`;
  return `$${tick.toFixed(4)}`;
}
