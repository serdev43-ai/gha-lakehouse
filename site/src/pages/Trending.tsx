import { useData } from "../data";
import { count, percent, short } from "../format";
import { Coverage, Ready, RepoTable, Tiles } from "../ui";

const BASELINE_DAYS = 35; // 7 days + the 28-day baseline of mart_trending_repos

export function Trending() {
  const trending = useData("trending");
  const overview = useData("overview");
  return (
    <>
      <h1 tabIndex={-1}>Trending repos</h1>
      <Ready state={overview}>
        {({ meta, daily }) => {
          const sum = (k: "events" | "bot_events" | "stars" | "prs_merged") =>
            daily.reduce((n, d) => n + d[k], 0);
          return (
            <>
              <Coverage meta={meta} />
              <Tiles
                items={[
                  { label: "Events", value: short(sum("events")) },
                  {
                    label: "Made by bots",
                    value: percent(sum("bot_events") / sum("events")),
                    note: "left out of all human metrics",
                  },
                  { label: "Stars given", value: short(sum("stars")) },
                  { label: "Pull requests merged", value: short(sum("prs_merged")) },
                ]}
              />
            </>
          );
        }}
      </Ready>
      <Ready state={trending}>
        {({ meta, velocity, top_starred }) =>
          velocity.length > 0 ? (
            <RepoTable
              caption="Fastest-growing repos, last 7 days against the 7 before"
              rows={velocity}
              columns={[
                { key: "stars_7d", label: "Stars, 7 days" },
                { key: "stars_prev_7d", label: "Week before" },
                {
                  key: "velocity",
                  label: "Change",
                  show: (r) => `${r.velocity > 0 ? "+" : ""}${count(r.velocity)}`,
                },
                {
                  key: "z_score",
                  label: "z-score",
                  show: (r) => (r.z_score === null ? "–" : r.z_score.toFixed(1)),
                },
              ]}
            />
          ) : (
            <>
              <p className="note">
                Growth compares a week with the four weeks before it, so it needs {BASELINE_DAYS}{" "}
                days of data. This export has {count(meta.days_observed)}. Until then, the list is
                the most starred repos in the days it covers.
              </p>
              <RepoTable
                caption="Most starred repos"
                rows={top_starred}
                columns={[
                  { key: "stars", label: "Stars" },
                  { key: "forks", label: "Forks" },
                  { key: "prs_opened", label: "PRs opened" },
                  { key: "issues_opened", label: "Issues opened" },
                ]}
              />
            </>
          )
        }
      </Ready>
      <p className="fine">
        A star is a public click, and stars can be bought. Read this list as attention, not quality.
      </p>
    </>
  );
}
