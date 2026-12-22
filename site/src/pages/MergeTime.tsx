import { useData } from "../data";
import { count, duration, percent } from "../format";
import { LineChart } from "../LineChart";
import { BarTable, Coverage, Ready, RepoTable } from "../ui";

export function MergeTime() {
  return (
    <>
      <h1 tabIndex={-1}>Time to merge a pull request</h1>
      <Ready state={useData("pr_time_to_merge")}>
        {({ meta, weekly, distribution, censoring, repos }) => {
          const total = distribution.reduce((n, b) => n + b.merged_prs, 0);
          return (
            <>
              <Coverage meta={meta} />
              <p className="note">
                <strong>
                  {percent(censoring.censored_prs / censoring.merged_prs)} of the merged pull
                  requests are not timed,
                </strong>{" "}
                because they were opened before the first day of data. That removes the slow ones
                first, so real merge times are longer than shown here. The shorter the window, the
                stronger the effect.
              </p>
              <BarTable
                caption={`How long ${count(total)} pull requests were open before the merge`}
                head={["Open for", "Pull requests", "Share"]}
                rows={distribution.map((b) => ({
                  label: b.label,
                  value: b.merged_prs,
                  text: count(b.merged_prs),
                  extra: percent(b.merged_prs / total),
                }))}
              />
              <p className="fine">
                A merge within a minute leaves no time for a review. Scripts and people merging
                their own work are the likely reasons.
              </p>
              <LineChart
                title="Median time to merge by week"
                format={duration}
                series={[
                  { name: "Median", points: weekly.map((w) => ({ x: w.week, y: w.median_hours })) },
                ]}
              />
              <RepoTable
                caption="Repos with the most merged pull requests"
                rows={repos}
                columns={[
                  { key: "merged_prs", label: "Merged" },
                  { key: "median_hours", label: "Median", show: (r) => duration(r.median_hours) },
                  { key: "p90_hours", label: "90% merged within", show: (r) => duration(r.p90_hours) },
                ]}
              />
            </>
          );
        }}
      </Ready>
    </>
  );
}
