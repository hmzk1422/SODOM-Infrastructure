import { useEffect, useRef } from "react";
import {
  CandlestickSeries,
  HistogramSeries,
  createChart,
  createSeriesMarkers,
  type IChartApi,
  type IPriceLine,
  type ISeriesApi,
  type ISeriesMarkersPluginApi,
  type MouseEventParams,
  type SeriesMarker,
  type Time,
  type UTCTimestamp,
} from "lightweight-charts";
import { useStore } from "../store";

/** Index of the last bar start <= `ms` (0 when `ms` precedes the first bar). */
function barIndexAtOrBefore(times: number[], ms: number): number {
  let lo = 0;
  let hi = times.length - 1;
  let idx = 0;
  while (lo <= hi) {
    const mid = (lo + hi) >> 1;
    if (times[mid] <= ms) {
      idx = mid;
      lo = mid + 1;
    } else {
      hi = mid - 1;
    }
  }
  return idx;
}

/** Candlestick + volume chart. Owns zoom/pan and publishes the crosshair time. */
export function CandleChart({ onReady }: { onReady?: (chart: IChartApi | null) => void }) {
  const containerRef = useRef<HTMLDivElement | null>(null);
  const chartRef = useRef<IChartApi | null>(null);
  const candleRef = useRef<ISeriesApi<"Candlestick"> | null>(null);
  const volumeRef = useRef<ISeriesApi<"Histogram"> | null>(null);
  const markersRef = useRef<ISeriesMarkersPluginApi<Time> | null>(null);
  const priceLinesRef = useRef<IPriceLine[]>([]);
  const tradeOverlayRef = useRef<SVGSVGElement | null>(null);
  const { candles, trades, setSelectedTs, setHoveredBar, loading } = useStore();

  // Create the chart once.
  useEffect(() => {
    const container = containerRef.current;
    if (!container) return;

    const chart = createChart(container, {
      layout: {
        background: { color: "#101317" },
        textColor: "#a7b2bf",
        fontSize: 11,
        fontFamily: "JetBrains Mono, Cascadia Mono, Consolas, monospace",
        panes: { separatorColor: "#232b34", separatorHoverColor: "#2f3944" },
      },
      grid: {
        vertLines: { color: "#1a2027" },
        horzLines: { color: "#1a2027" },
      },
      rightPriceScale: {
        borderColor: "#232b34",
        scaleMargins: { top: 0.08, bottom: 0.26 },
      },
      timeScale: {
        borderColor: "#232b34",
        timeVisible: true,
        secondsVisible: false,
        rightOffset: 4,
        barSpacing: 6,
        minBarSpacing: 0.4,
      },
      crosshair: {
        mode: 0,
        vertLine: { color: "#4c9eff", width: 1, style: 2, labelBackgroundColor: "#1d3a5c" },
        horzLine: { color: "#4c9eff", width: 1, style: 2, labelBackgroundColor: "#1d3a5c" },
      },
      handleScale: { axisPressedMouseMove: true, mouseWheel: true, pinch: true },
      handleScroll: { mouseWheel: true, pressedMouseMove: true, horzTouchDrag: true, vertTouchDrag: false },
      autoSize: true,
      localization: {
        priceFormatter: (price: number) =>
          price.toLocaleString("en-US", { minimumFractionDigits: 1, maximumFractionDigits: 2 }),
      },
    });

    const candleSeries = chart.addSeries(CandlestickSeries, {
      upColor: "#26a69a",
      downColor: "#ef5350",
      borderUpColor: "#26a69a",
      borderDownColor: "#ef5350",
      wickUpColor: "#26a69a",
      wickDownColor: "#ef5350",
      priceLineColor: "#4c9eff",
      priceLineStyle: 2,
    });
    candleSeries.priceScale().applyOptions({ scaleMargins: { top: 0.06, bottom: 0.28 } });

    const volumeSeries = chart.addSeries(HistogramSeries, {
      priceFormat: { type: "volume" },
      priceScaleId: "vol",
      lastValueVisible: false,
      priceLineVisible: false,
    });
    chart.priceScale("vol").applyOptions({
      scaleMargins: { top: 0.78, bottom: 0 },
      visible: false,
    });

    markersRef.current = createSeriesMarkers(candleSeries, []);

    chart.subscribeCrosshairMove((param: MouseEventParams) => {
      if (!param.time) {
        setHoveredBar(null);
        return;
      }
      const ms = (param.time as number) * 1000;
      setSelectedTs(ms);
      const data = param.seriesData.get(candleSeries) as
        | { open: number; high: number; low: number; close: number }
        | undefined;
      if (data) {
        setHoveredBar({
          t: ms,
          o: data.open,
          h: data.high,
          l: data.low,
          c: data.close,
          v: 0,
          buyV: 0,
          sellV: 0,
          n: 0,
        });
      }
    });

    chartRef.current = chart;
    candleRef.current = candleSeries;
    volumeRef.current = volumeSeries;
    onReady?.(chart);

    return () => {
      onReady?.(null);
      markersRef.current = null;
      priceLinesRef.current = [];
      chart.remove();
      chartRef.current = null;
      candleRef.current = null;
      volumeRef.current = null;
    };
  }, [onReady, setHoveredBar, setSelectedTs]);

  // Push new data.
  useEffect(() => {
    const candleSeries = candleRef.current;
    const volumeSeries = volumeRef.current;
    if (!candleSeries || !volumeSeries || !candles) return;

    const bars = candles.bars;
    candleSeries.setData(
      bars.map((b) => ({
        time: (b.t / 1000) as UTCTimestamp,
        open: b.o,
        high: b.h,
        low: b.l,
        close: b.c,
      })),
    );
    volumeSeries.setData(
      bars.map((b) => ({
        time: (b.t / 1000) as UTCTimestamp,
        value: b.v,
        color: b.c >= b.o ? "rgba(38,166,154,0.42)" : "rgba(239,83,80,0.42)",
      })),
    );
    const chart = chartRef.current;
    if (!chart || bars.length === 0) return;

    // Show the tail of the loaded window. Scrolling inside it never reloads;
    // moving to another window is an explicit action (toolbar / arrow keys).
    // When a session's trades fall inside this window, frame on their span
    // instead, so entries/exits are seen at their own timestamps.
    let from = Math.max(0, bars.length - Math.min(bars.length, 160));
    let to = bars.length - 1;
    const barTimes = bars.map((b) => b.t);
    const lastBarEnd = bars[bars.length - 1].t + candles.interval_seconds * 1000;
    const tradeTimes = trades
      .map((trade) => trade.event_time?.ms ?? 0)
      .filter((ms) => ms >= bars[0].t && ms <= lastBarEnd);
    if (tradeTimes.length) {
      from = barIndexAtOrBefore(barTimes, Math.min(...tradeTimes));
      to = barIndexAtOrBefore(barTimes, Math.max(...tradeTimes));
      if (to - from < 8) {
        from = Math.max(0, from - 4);
        to = Math.min(bars.length - 1, to + 4);
      }
    }
    chart.timeScale().setVisibleLogicalRange({ from, to });
  }, [candles]);

  // Trades: entry/exit markers plus the bracket (entry / stop / target) of the
  // most recent entries. Every value comes from the session record or from the
  // derivation the backend reports in `brackets`.
  useEffect(() => {
    const series = candleRef.current;
    const markers = markersRef.current;
    const chart = chartRef.current;
    const overlay = tradeOverlayRef.current;
    if (!series || !markers || !chart || !overlay) return;

    for (const line of priceLinesRef.current) series.removePriceLine(line);
    priceLinesRef.current = [];

    if (!trades.length || !candles?.bars.length) {
      markers.setMarkers([]);
      overlay.replaceChildren();
      return;
    }
    const first = candles.bars[0]?.t ?? 0;
    const last = candles.bars.at(-1)?.t ?? Number.MAX_SAFE_INTEGER;
    const inWindow = trades.filter((trade) => {
      const t = trade.event_time?.ms ?? 0;
      return t >= first - 60_000 && t <= last + 60_000;
    });

    // lightweight-charts times are UTC SECONDS. Trade/event times are epoch
    // MILLISECONDS, so divide by 1000 (passing ms-counts-as-seconds puts every
    // marker past the last bar, where the library clamps them all together).
    // Snap to the bar that contains the event so the marker/bracket sits on
    // the rendered bar at its actual timestamp, not a neighbouring one.
    const barTimes = candles.bars.map((b) => b.t);
    const toChartTime = (ms: number): UTCTimestamp =>
      (barTimes[barIndexAtOrBefore(barTimes, ms)] / 1000) as UTCTimestamp;

    const entryMarkers: SeriesMarker<Time>[] = [];
    const exitMarkers: SeriesMarker<Time>[] = [];
    for (const trade of inWindow) {
      const t = toChartTime(trade.event_time?.ms ?? 0);
      const decision = (trade.decision ?? "").toLowerCase();
      if (decision === "long" || decision === "short") {
        entryMarkers.push({
          time: t,
          position: decision === "long" ? "belowBar" : "aboveBar",
          color: decision === "long" ? "#4c9eff" : "#e0a34a",
          shape: decision === "long" ? "arrowUp" : "arrowDown",
          text: decision === "long" ? "LONG" : "SHORT",
        });
      } else if (decision === "exit" && trade.exit_price) {
        exitMarkers.push({
          time: t,
          position: "aboveBar",
          color: "#8a95a1",
          shape: "circle",
          text: trade.realized_pnl >= 0 ? "TP" : "SL",
        });
      }
    }

    markers.setMarkers([...entryMarkers, ...exitMarkers].sort((a, b) => (a.time as number) - (b.time as number)));

    const drawBrackets = () => {
      const entries = inWindow
        .filter((trade) =>
          ["long", "short"].includes((trade.decision ?? "").toLowerCase()) &&
          trade.bracket &&
          (trade.bracket.stop || trade.bracket.target),
        )
        .sort((a, b) => (a.event_time?.ms ?? 0) - (b.event_time?.ms ?? 0));
      const exits = inWindow
        .filter((trade) => (trade.decision ?? "").toLowerCase() === "exit")
        .sort((a, b) => (a.event_time?.ms ?? 0) - (b.event_time?.ms ?? 0));
      const usedExits = new Set<number>();

      const ns = "http://www.w3.org/2000/svg";
      const svg = overlay;
      svg.replaceChildren();

      for (const entry of entries) {
        const bracket = entry.bracket!;
        const entryMs = entry.event_time?.ms ?? 0;
        const entryPrice = bracket.entry ?? entry.entry_price;
        if (!entryPrice || (!bracket.stop && !bracket.target)) continue;

        const exitIndex = exits.findIndex((exit, index) =>
          !usedExits.has(index) && (exit.event_time?.ms ?? 0) >= entryMs,
        );
        const exitMs = exitIndex >= 0
          ? (exits[exitIndex].event_time?.ms ?? entryMs)
          : entryMs + Number(bracket.parameters?.max_hold_seconds ?? 3000) * 1000;
        if (exitIndex >= 0) usedExits.add(exitIndex);

        const entryTime = toChartTime(entryMs);
        const exitTime = toChartTime(exitMs);
        const x1 = chart.timeScale().timeToCoordinate(entryTime);
        const x2 = chart.timeScale().timeToCoordinate(exitTime);
        if (x1 === null) continue;
        const x1Num = Number(x1);
        const xEnd = x2 === null ? x1Num + 48 : Number(x2);

        const stop = bracket.stop;
        const target = bracket.target;
        const yEntryCoord = series.priceToCoordinate(entryPrice);
        const yStopCoord = stop ? series.priceToCoordinate(stop) : null;
        const yTargetCoord = target ? series.priceToCoordinate(target) : null;
        if (yEntryCoord === null) continue;
        const yEntry = Number(yEntryCoord);
        const yStop = yStopCoord === null ? null : Number(yStopCoord);
        const yTarget = yTargetCoord === null ? null : Number(yTargetCoord);

        const values = [yEntry, yStop, yTarget].filter((value): value is number => value !== null);
        if (!values.length) continue;
        const yTop = Math.min(...values) - 2;
        const width = Math.max(12, xEnd - x1Num);

        const isLong = (entry.decision ?? "").toLowerCase() === "long";
        const accent = isLong ? "#4c9eff" : "#e0a34a";
        const targetColor = isLong ? "rgba(38,166,154,0.38)" : "rgba(224,163,74,0.30)";
        const stopColor = isLong ? "rgba(239,83,80,0.38)" : "rgba(239,83,80,0.38)";

        const createRect = (y: number, h: number, fill: string) => {
          const rect = document.createElementNS(ns, "rect");
          rect.setAttribute("x", String(Math.round(x1Num)));
          rect.setAttribute("y", String(Math.round(y)));
          rect.setAttribute("width", String(Math.round(width)));
          rect.setAttribute("height", String(Math.round(h)));
          rect.setAttribute("fill", fill);
          rect.setAttribute("stroke", accent);
          rect.setAttribute("stroke-width", "1");
          rect.setAttribute("rx", "2");
          svg.appendChild(rect);
        };

        if (yTarget !== null && yStop !== null) {
          const rewardTop = Math.min(yTarget, yEntry);
          const rewardHeight = Math.max(1, Math.abs(yEntry - yTarget));
          const stopTop = yEntry < yStop ? yEntry : yStop;
          const stopHeight = Math.max(1, Math.abs(yStop - yEntry));
          createRect(rewardTop, rewardHeight, targetColor);
          createRect(stopTop, stopHeight, stopColor);
        } else if (yTarget !== null) {
          createRect(Math.min(yTarget, yEntry), Math.max(1, Math.abs(yEntry - yTarget)), targetColor);
        } else if (yStop !== null) {
          createRect(Math.min(yStop, yEntry), Math.max(1, Math.abs(yStop - yEntry)), stopColor);
        }

        const rr = bracket.rr ?? entry.rr ?? null;
        const qty = Math.abs(Number(entry.fill_qty || 0));
        const stopFraction = bracket.stop_fraction;
        const loss = stopFraction && Number.isFinite(entryPrice) && qty
          ? stopFraction * entryPrice * qty
          : null;
        const targetPct = yTarget !== null
          ? (isLong
            ? ((target ?? entryPrice) / entryPrice - 1) * 100
            : (1 - (target ?? entryPrice) / entryPrice) * 100)
          : null;
        const stopPct = yStop !== null
          ? (isLong
            ? ((stop ?? entryPrice) / entryPrice - 1) * 100
            : (1 - (stop ?? entryPrice) / entryPrice) * 100)
          : null;

        const labelX = Math.min(Math.max(x1Num + 8, 8), Math.max(8, xEnd - 170));
        const labelY = Math.max(16, yTop + 14);
        const labels = [
          `${isLong ? "LONG" : "SHORT"}${rr ? ` · R:R ${Number(rr).toFixed(2)}` : ""}`,
          targetPct !== null ? `Target ${targetPct >= 0 ? "+" : ""}${targetPct.toFixed(2)}%` : null,
          stopPct !== null ? `Stop ${stopPct >= 0 ? "+" : ""}${stopPct.toFixed(2)}%` : null,
          qty ? `Qty ${qty.toLocaleString("en-US", { maximumFractionDigits: 6 })}` : null,
          loss !== null ? `Loss ${loss.toLocaleString("en-US", { maximumFractionDigits: 4 })}` : null,
        ].filter((label): label is string => label !== null);

        labels.forEach((label, index) => {
          const text = document.createElementNS(ns, "text");
          text.setAttribute("x", String(Math.round(labelX)));
          text.setAttribute("y", String(Math.round(labelY + index * 14)));
          text.setAttribute("fill", index === 0 ? "#ffffff" : "#dce4eb");
          text.setAttribute("font-size", index === 0 ? "11" : "9.5");
          text.setAttribute("font-family", "JetBrains Mono, Cascadia Mono, Consolas, monospace");
          text.setAttribute("paint-order", "stroke");
          text.setAttribute("stroke", "rgba(16,19,23,0.88)");
          text.setAttribute("stroke-width", "3");
          text.textContent = label;
          svg.appendChild(text);
        });
      }

    };

    drawBrackets();
    chart.timeScale().subscribeVisibleLogicalRangeChange(drawBrackets);
    chart.timeScale().subscribeVisibleTimeRangeChange(drawBrackets);
    return () => {
      chart.timeScale().unsubscribeVisibleLogicalRangeChange(drawBrackets);
      chart.timeScale().unsubscribeVisibleTimeRangeChange(drawBrackets);
    };
  }, [trades, candles]);

  return (
    <div className="chart-sweep" ref={containerRef} data-loading={loading || undefined}>
      <svg ref={tradeOverlayRef} style={{ position: "absolute", inset: 0, pointerEvents: "none", zIndex: 3 }} />
      {!candles && !loading ? (
        <div className="overlay-empty">
          <strong>No bars loaded</strong>
          <span className="hint">Select a source in the toolbar to load market data.</span>
        </div>
      ) : null}
    </div>
  );
}
