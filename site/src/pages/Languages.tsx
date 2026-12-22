import { useData } from "../data";
import { count, date, percent } from "../format";
import { LineChart } from "../LineChart";
import { BarTable, Coverage, Ready } from "../ui";

const LINES = 5;

export function Languages() {
  return (
    <>
      <h1 tabIndex={-1}>Language trends</h1>
      <Ready state={useData("languages")}>
        {({ meta, weekly, coverage }) => {
          const weeks = [...new Set(weekly.map((r) => r.week))].sort();
          const last = weeks.at(-1);
          const totals = new Map<string, number>();
          for (const r of weekly) totals.set(r.language, (totals.get(r.language) ?? 0) + r.events);
          const names = [...totals].sort((a, b) => b[1] - a[1]).map(([name]) => name);
          return (
            <>
              <Coverage meta={meta} />
              <p className="note">
                <strong>
                  Only {percent(coverage.known_events / coverage.human_events)} of human activity
                  here has a known language.
                </strong>{" "}
                Since October 2025 the GitHub event feed names a language only when a repo is
                forked. The shares below describe those repos, not all of GitHub.
              </p>
              {weeks.length > 1 && (
                <LineChart
                  title={`Weekly share, top ${LINES} languages`}
                  format={percent}
                  series={names.slice(0, LINES).map((name) => ({
                    name,
                    points: weekly
                      .filter((r) => r.language === name)
                      .map((r) => ({ x: r.week, y: r.share })),
                  }))}
                />
              )}
              {last && (
                <BarTable
                  caption={`Share of activity among repos with a known language, week of ${date(last)}`}
                  head={["Language", "Share", "Repos"]}
                  rows={weekly
                    .filter((r) => r.week === last)
                    .map((r) => ({
                      label: r.language,
                      value: r.share,
                      text: percent(r.share),
                      extra: count(r.repos),
                    }))}
                />
              )}
              {weeks.length < 2 && (
                <p className="fine">
                  A trend needs at least two weeks. This export covers one, so there is no line yet.
                </p>
              )}
            </>
          );
        }}
      </Ready>
    </>
  );
}
