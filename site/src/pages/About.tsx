import { useData } from "../data";
import { count, date } from "../format";
import { Ready } from "../ui";

export const REPO = "https://github.com/serdev43-ai/gha-lakehouse";

export function About() {
  return (
    <>
      <h1 tabIndex={-1}>About the data</h1>
      <p className="lead">
        This site helps an open-source program office decide which dependencies to sponsor, which are
        risky and which ecosystems are rising. It is a portfolio project, and the code is{" "}
        <a href={REPO}>on GitHub</a>.
      </p>
      <Ready state={useData("overview")}>
        {({ meta, daily }) => (
          <>
            <h2>What this export covers</h2>
            <dl className="facts">
              <dt>Days of data</dt>
              <dd>
                {date(meta.window_start)} – {date(meta.data_as_of)} ({count(meta.days_observed)})
              </dd>
              <dt>Repos</dt>
              <dd>
                {meta.sample_pct === 100
                  ? "All public repos"
                  : `A fixed ${meta.sample_pct}% sample, chosen by a hash of the repo id`}
              </dd>
              <dt>Events</dt>
              <dd>{count(daily.reduce((n, d) => n + d.events, 0))}</dd>
              <dt>Computed by</dt>
              <dd>{meta.source === "databricks" ? "Databricks" : "Spark and Delta Lake, run locally"}</dd>
              <dt>Exported</dt>
              <dd>{date(meta.generated_at)}</dd>
            </dl>
            {meta.sample_pct < 100 && (
              <p>
                Numbers per repo are exact, because a sampled repo keeps all its events. A repo that
                is not in the sample does not appear at all, however popular it is.
              </p>
            )}
          </>
        )}
      </Ready>
      <h2>How it works</h2>
      <p>
        <a href="https://www.gharchive.org/">GH Archive</a> publishes every public GitHub event as
        hourly files. A pipeline loads them, removes duplicates, marks bots and builds a star schema
        with one table per question. Data checks run after every layer and stop the pipeline when
        they fail. This site reads small summary files from the last step.
      </p>
      <h2>What to keep in mind</h2>
      <ul>
        <li>
          In October 2025 GitHub removed most details from the feed. Merge times are measured from
          the open and merge events, and most repos have no language.
        </li>
        <li>
          Bots are found by name, by a list of known accounts and by unusual activity. Some are
          missed, and a very busy person can be marked as a bot.
        </li>
        <li>Only public activity is visible. Private repos and code review elsewhere are not.</li>
        <li>No contributor is listed. The files contain totals and repo names, and a repo name includes its
          owner.</li>
      </ul>
    </>
  );
}
