import { scaleLinear, scaleUtc } from "d3-scale";
import { line } from "d3-shape";
import { type KeyboardEvent, type PointerEvent, useEffect, useRef, useState } from "react";
import { date } from "./format";

export interface Series {
  name: string;
  points: { x: string; y: number }[]; // x = ISO date
}

const M = { top: 12, right: 16, bottom: 28, left: 52 };
const HEIGHT = 280;

/** Weekly lines with a crosshair that reads every series at once, plus a table with all values. */
export function LineChart({
  title,
  series,
  format,
}: {
  title: string;
  series: Series[];
  format: (v: number) => string;
}) {
  const box = useRef<HTMLDivElement>(null);
  const [width, setWidth] = useState(640);
  const [at, setAt] = useState<number>();
  useEffect(() => {
    if (!box.current) return;
    const ro = new ResizeObserver(([e]) => e && setWidth(Math.max(280, e.contentRect.width)));
    ro.observe(box.current);
    return () => ro.disconnect();
  }, []);

  const xs = [...new Set(series.flatMap((s) => s.points.map((p) => p.x)))].sort();
  const first = xs[0];
  const last = xs.at(-1);
  if (!first || !last || first === last) return null; // one point is not a trend
  const value = (s: Series, x: string) => s.points.find((p) => p.x === x)?.y;
  const px = scaleUtc([new Date(first), new Date(last)], [M.left, width - M.right]);
  const top = Math.max(...series.flatMap((s) => s.points.map((p) => p.y)));
  const py = scaleLinear([0, top || 1], [HEIGHT - M.bottom, M.top]).nice(4);
  const path = line<{ x: string; y: number }>(
    (p) => px(new Date(p.x)),
    (p) => py(p.y),
  );
  const cur = at === undefined ? undefined : xs[at];

  const move = (e: PointerEvent<SVGSVGElement>) => {
    const x = e.clientX - e.currentTarget.getBoundingClientRect().left;
    const dist = xs.map((d) => Math.abs(px(new Date(d)) - x));
    setAt(dist.indexOf(Math.min(...dist)));
  };
  const key = (e: KeyboardEvent) => {
    const step = { ArrowLeft: -1, ArrowRight: 1 }[e.key];
    if (!step) return;
    e.preventDefault();
    setAt((i) => Math.min(xs.length - 1, Math.max(0, (i ?? (step > 0 ? -1 : xs.length)) + step)));
  };

  return (
    <figure className="chart">
      <figcaption>
        <h2>{title}</h2>
        {series.length > 1 && (
          <ul className="legend">
            {series.map((s, i) => (
              <li key={s.name}>
                <span className="key" style={{ background: `var(--series-${i + 1})` }} />
                {s.name}
              </li>
            ))}
          </ul>
        )}
      </figcaption>
      <div className="plot" ref={box}>
        <svg
          width={width}
          height={HEIGHT}
          role="img"
          aria-label={`${title}. Use the arrow keys to read values; all values are in the table below.`}
          tabIndex={0}
          onPointerMove={move}
          onPointerLeave={() => setAt(undefined)}
          onKeyDown={key}
          onBlur={() => setAt(undefined)}
        >
          {py.ticks(4).map((t) => (
            <g key={t} transform={`translate(0 ${py(t)})`}>
              <line className={t === 0 ? "axis" : "grid"} x1={M.left} x2={width - M.right} />
              <text x={M.left - 8} dy="0.32em" textAnchor="end">
                {format(t)}
              </text>
            </g>
          ))}
          {px.ticks(Math.min(xs.length, Math.floor(width / 110))).map((t) => (
            <text key={+t} x={px(t)} y={HEIGHT - 8} textAnchor="middle">
              {t.toLocaleDateString("en-GB", { day: "numeric", month: "short", timeZone: "UTC" })}
            </text>
          ))}
          {series.map((s, i) => (
            <path
              key={s.name}
              className="line"
              d={path(s.points) ?? undefined}
              stroke={`var(--series-${i + 1})`}
            />
          ))}
          {cur && (
            <g>
              <line className="cross" x1={px(new Date(cur))} x2={px(new Date(cur))} y1={M.top} y2={HEIGHT - M.bottom} />
              {series.map((s, i) => {
                const y = value(s, cur);
                return y === undefined ? null : (
                  <circle key={s.name} className="dot" r={5} cx={px(new Date(cur))} cy={py(y)} fill={`var(--series-${i + 1})`} />
                );
              })}
            </g>
          )}
        </svg>
        {cur && (
          <div
            className="tooltip"
            role="status"
            style={
              px(new Date(cur)) > width / 2
                ? { right: width - px(new Date(cur)) + 12 }
                : { left: px(new Date(cur)) + 12 }
            }
          >
            <p>Week of {date(cur)}</p>
            {series.map((s, i) => {
              const y = value(s, cur);
              return y === undefined ? null : (
                <p key={s.name}>
                  <span className="key" style={{ background: `var(--series-${i + 1})` }} />
                  <strong>{format(y)}</strong> {series.length > 1 && s.name}
                </p>
              );
            })}
          </div>
        )}
      </div>
      <details>
        <summary>All values</summary>
        <div className="scroll" role="region" aria-label={`${title}, all values`} tabIndex={0}>
          <table>
            <thead>
              <tr>
                <th scope="col">Week of</th>
                {series.map((s) => (
                  <th key={s.name} scope="col" className="num">
                    {s.name}
                  </th>
                ))}
              </tr>
            </thead>
            <tbody>
              {xs.map((x) => (
                <tr key={x}>
                  <th scope="row">{date(x)}</th>
                  {series.map((s) => {
                    const y = value(s, x);
                    return (
                      <td key={s.name} className="num">
                        {y === undefined ? "–" : format(y)}
                      </td>
                    );
                  })}
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </details>
    </figure>
  );
}
