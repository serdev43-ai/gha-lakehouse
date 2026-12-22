import { useData } from "../data";
import { count, percent } from "../format";
import { BarTable, Coverage, Ready, RepoTable } from "../ui";

export function BusFactor() {
  return (
    <>
      <h1 tabIndex={-1}>Bus-factor watchlist</h1>
      <p className="lead">
        The bus factor is the smallest number of people who together make half of a repo’s
        contributions: pushes and merged pull requests. A low number means the project leans on very
        few people.
      </p>
      <Ready state={useData("bus_factor")}>
        {({ meta, distribution, watchlist }) => {
          const total = distribution.reduce((n, b) => n + b.repos, 0);
          return (
            <>
              <Coverage meta={meta} />
              <BarTable
                caption={`Bus factor of ${count(total)} repos with at least 5 contributors and 10 contributions`}
                head={["Bus factor", "Repos", "Share"]}
                rows={distribution.map((b) => ({
                  label: b.bus_factor === 11 ? "11 or more" : String(b.bus_factor),
                  value: b.repos,
                  text: count(b.repos),
                  extra: percent(b.repos / total),
                  accent: b.bus_factor <= 2,
                }))}
              />
              {meta.days_observed < 90 && (
                <p className="note">
                  The method uses the last 90 days, and this export has {count(meta.days_observed)}.
                  Someone who was away for those days does not count, so treat a low number as a
                  question to ask, not a finding.
                </p>
              )}
              <RepoTable
                caption="Busiest repos with a bus factor of 1 or 2"
                rows={watchlist}
                columns={[
                  { key: "bus_factor", label: "Bus factor" },
                  {
                    key: "top_contributor_share",
                    label: "Top contributor",
                    show: (r) => percent(r.top_contributor_share),
                  },
                  { key: "human_contributors", label: "People" },
                  { key: "contributions", label: "Contributions" },
                ]}
              />
              <p className="fine">
                Known automation accounts are left out. An automation account with an ordinary name
                can still look like a person here.
              </p>
            </>
          );
        }}
      </Ready>
    </>
  );
}
