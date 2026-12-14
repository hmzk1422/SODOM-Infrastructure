/** Multi-path line chart: every path is one out-of-sample run (fold, Monte
 *  Carlo draw, CPCV combination or randomized PWF draw), plotted step by step.
 *  Nothing is smoothed or resampled — x is the recorded step index. */
export function MultiPathChart({
  paths,
  height = 220,
  label = "equity multiple",
}: {
  paths: number[][];
  height?: number;
  label?: string;
}) {
  const usable = paths.filter((p) => p.length > 1 && p.every((v) => Number.isFinite(v)));
  if (!usable.length) {
    return (
      <div className="note" style={{ margin: 0 }}>
        No equity paths recorded for this run.
      </div>
    );
  }
  const width = 640;
  const padding = { top: 8, right: 8, bottom: 16, left: 40 };
  const maxSteps = Math.max(...usable.map((p) => p.length));
  const flat = usable.flat();
  const min = Math.min(...flat, 1);
  const max = Math.max(...flat, 1);
  const span = max - min || 1;
  const x = (step: number) =>
    padding.left + (step / Math.max(1, maxSteps - 1)) * (width - padding.left - padding.right);
  const y = (value: number) =>
    padding.top + (1 - (value - min) / span) * (height - padding.top - padding.bottom);

  return (
    <div>
      <svg viewBox={`0 0 ${width} ${height}`} width="100%" height={height} role="img">
        <rect width={width} height={height} fill="#0d1014" />
        {[0, 0.25, 0.5, 0.75, 1].map((fraction) => {
          const value = min + span * fraction;
          return (
            <g key={fraction}>
              <line
                x1={padding.left}
                x2={width - padding.right}
                y1={y(value)}
                y2={y(value)}
                stroke="#1a2027"
                strokeWidth={1}
              />
              <text x={4} y={y(value) + 3} fill="#6b7785" fontSize={9} fontFamily="monospace">
                {value.toFixed(2)}
              </text>
            </g>
          );
        })}
        <line
          x1={padding.left}
          x2={width - padding.right}
          y1={y(1)}
          y2={y(1)}
          stroke="#3c4a58"
          strokeWidth={1}
          strokeDasharray="3 3"
        />
        {usable.map((path, index) => (
          <polyline
            key={index}
            fill="none"
            stroke={index === 0 ? "#4c9eff" : `hsla(${(index * 47) % 360}, 60%, 62%, 0.55)`}
            strokeWidth={index === 0 ? 1.6 : 1}
            points={path.map((value, step) => `${x(step)},${y(value)}`).join(" ")}
          />
        ))}
        <text x={padding.left} y={height - 4} fill="#6b7785" fontSize={9} fontFamily="monospace">
          step 0
        </text>
        <text x={width - padding.right - 56} y={height - 4} fill="#6b7785" fontSize={9} fontFamily="monospace">
          step {maxSteps - 1}
        </text>
      </svg>
      <div className="faint" style={{ fontSize: 10 }}>
        {usable.length} paths · {label} · y-axis {min.toFixed(3)} … {max.toFixed(3)}
      </div>
    </div>
  );
}

/** Group flat `{path, step, equity}` rows into per-path arrays. */
export function groupPaths(rows: { path: number; step: number; equity: number }[]): number[][] {
  const byPath = new Map<number, { step: number; equity: number }[]>();
  for (const row of rows) {
    if (!Number.isFinite(row.equity)) continue;
    byPath.set(row.path, [...(byPath.get(row.path) ?? []), row]);
  }
  return [...byPath.entries()]
    .sort((a, b) => a[0] - b[0])
    .map(([, rowsForPath]) =>
      rowsForPath.sort((a, b) => a.step - b.step).map((row) => row.equity),
    );
}
