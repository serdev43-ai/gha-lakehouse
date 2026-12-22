import { type ReactNode, useId, useMemo, useState } from "react";
import type { Loaded, Meta } from "./data";
import { count, date } from "./format";

export function Ready<T>({ state, children }: { state: Loaded<T>; children: (d: T) => ReactNode }) {
  if (state.error) {
    return (
      <p className="note" role="alert">
        The data did not load ({state.error}). Reload the page to try again.
      </p>
    );
  }
  return state.data ? children(state.data) : <p className="loading">Loading data…</p>;
}

/** What the numbers on the page cover. */
export function Coverage({ meta }: { meta: Meta }) {
  const days = meta.days_observed;
  return (
    <p className="coverage">
      {days === 1 ? date(meta.data_as_of) : `${date(meta.window_start)} – ${date(meta.data_as_of)}`}
      {`, ${count(days)} ${days === 1 ? "day" : "days"} of data, `}
      {meta.sample_pct === 100
        ? "all public repos"
        : `a fixed ${meta.sample_pct}% sample of public repos`}
      .
    </p>
  );
}

export function Tiles({ items }: { items: { label: string; value: string; note?: string }[] }) {
  return (
    <dl className="tiles">
      {items.map((t) => (
        <div key={t.label}>
          <dt>{t.label}</dt>
          <dd>
            {t.value}
            {t.note && <small>{t.note}</small>}
          </dd>
        </div>
      ))}
    </dl>
  );
}

export function RepoLink({ name }: { name: string }) {
  return <a href={`https://github.com/${name}`}>{name}</a>;
}

/** Horizontal bars as a table: every value is printed, so there is no separate table view. */
export function BarTable({
  caption,
  head,
  rows,
}: {
  caption: string;
  head: [string, string, string];
  rows: { label: string; value: number; text: string; extra: string; accent?: boolean }[];
}) {
  const max = Math.max(...rows.map((r) => r.value), 1);
  const emphasis = rows.some((r) => r.accent);
  return (
    <table className="bars">
      <caption>{caption}</caption>
      <thead>
        <tr>
          <th scope="col">{head[0]}</th>
          <th scope="col" className="num">
            {head[1]}
          </th>
          <th scope="col" className="num">
            {head[2]}
          </th>
        </tr>
      </thead>
      <tbody>
        {rows.map((r) => (
          <tr key={r.label}>
            <th scope="row">{r.label}</th>
            <td>
              <span className="track">
                <span
                  className={emphasis && !r.accent ? "bar muted" : "bar"}
                  style={{ width: `${(r.value / max) * 100}%` }}
                />
                <span className="tip">{r.text}</span>
              </span>
            </td>
            <td className="num">{r.extra}</td>
          </tr>
        ))}
      </tbody>
    </table>
  );
}

export interface Column<T> {
  key: keyof T & string;
  label: string;
  show?: (row: T) => ReactNode;
}

/** Repo table with a name filter and sortable number columns. */
export function RepoTable<T extends { repo_name: string }>({
  caption,
  rows,
  columns,
}: {
  caption: string;
  rows: T[];
  columns: Column<T>[];
}) {
  const id = useId();
  const [query, setQuery] = useState("");
  const [sort, setSort] = useState<{ key: keyof T & string; desc: boolean }>();
  const shown = useMemo(() => {
    const q = query.trim().toLowerCase();
    const list = q ? rows.filter((r) => r.repo_name.toLowerCase().includes(q)) : [...rows];
    if (sort) {
      const v = (r: T) => Number(r[sort.key] ?? Number.NEGATIVE_INFINITY);
      list.sort((a, b) => (sort.desc ? v(b) - v(a) : v(a) - v(b)));
    }
    return list;
  }, [rows, query, sort]);
  return (
    <section className="repo-table">
      <div className="table-head">
        <h2 id={`${id}-h`}>{caption}</h2>
        <label>
          Find a repo
          <input
            type="search"
            value={query}
            onChange={(e) => setQuery(e.target.value)}
            placeholder="owner/name"
          />
        </label>
      </div>
      <p className="visually-hidden" aria-live="polite">
        {query && `${shown.length} of ${rows.length} repos shown`}
      </p>
      <div className="scroll" role="region" aria-labelledby={`${id}-h`} tabIndex={0}>
        <table>
          <thead>
            <tr>
              <th scope="col">Repo</th>
              {columns.map((c) => {
                const on = sort?.key === c.key;
                return (
                  <th
                    key={c.key}
                    scope="col"
                    className="num"
                    aria-sort={on ? (sort.desc ? "descending" : "ascending") : undefined}
                  >
                    <button
                      type="button"
                      onClick={() => setSort({ key: c.key, desc: on ? !sort.desc : true })}
                    >
                      {c.label}
                      <span aria-hidden="true">{on ? (sort.desc ? " ↓" : " ↑") : ""}</span>
                    </button>
                  </th>
                );
              })}
            </tr>
          </thead>
          <tbody>
            {shown.map((r) => (
              <tr key={r.repo_name}>
                <th scope="row">
                  <RepoLink name={r.repo_name} />
                </th>
                {columns.map((c) => (
                  <td key={c.key} className="num">
                    {c.show ? c.show(r) : count(Number(r[c.key]))}
                  </td>
                ))}
              </tr>
            ))}
          </tbody>
        </table>
        {shown.length === 0 && <p className="empty">No repo in this list matches “{query}”.</p>}
      </div>
    </section>
  );
}
