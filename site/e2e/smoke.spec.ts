import AxeBuilder from "@axe-core/playwright";
import { expect, type Page, test } from "@playwright/test";

const PAGES = [
  ["trending", "Trending repos"],
  ["languages", "Language trends"],
  ["merge-time", "Time to merge a pull request"],
  ["bus-factor", "Bus-factor watchlist"],
  ["about", "About the data"],
] as const;

test.beforeEach(({ page }) => {
  page.on("pageerror", (e) => {
    throw e;
  });
});

async function open(page: Page, key: string, heading: string) {
  await page.goto(`/#/${key}`);
  await expect(page.getByRole("heading", { level: 1, name: heading })).toBeVisible();
  await expect(page.getByText("Loading data…")).toHaveCount(0);
  await expect(page.getByRole("alert")).toHaveCount(0);
}

for (const [key, heading] of PAGES) {
  for (const colorScheme of ["light", "dark"] as const) {
    test(`${key}: loads and is accessible, ${colorScheme}`, async ({ page }) => {
      await page.emulateMedia({ colorScheme });
      await open(page, key, heading);
      const { violations } = await new AxeBuilder({ page }).analyze();
      expect(violations.map((v) => `${v.id}: ${v.nodes[0]?.html}`)).toEqual([]);
    });
  }

  test(`${key}: no sideways scroll on a phone`, async ({ page }) => {
    await page.setViewportSize({ width: 360, height: 740 });
    await open(page, key, heading);
    const extra = await page.evaluate(
      () => document.documentElement.scrollWidth - document.documentElement.clientWidth,
    );
    expect(extra).toBe(0);
  });
}

test("navigation changes the page, title and focus", async ({ page }) => {
  await open(page, "trending", "Trending repos");
  await page.getByRole("link", { name: "Bus factor", exact: true }).click();
  await expect(page.getByRole("heading", { level: 1 })).toHaveText("Bus-factor watchlist");
  await expect(page.getByRole("heading", { level: 1 })).toBeFocused();
  await expect(page).toHaveTitle(/^Bus factor/);
});

test("repo table filters and sorts", async ({ page }) => {
  await open(page, "bus-factor", "Bus-factor watchlist");
  const table = page.getByRole("region", { name: /Busiest repos/ });
  const rows = table.locator("tbody tr");
  await table.getByRole("button", { name: "People" }).click();
  const people = (await rows.locator("td:nth-child(4)").allTextContents()).map((t) =>
    Number(t.replace(/,/g, "")),
  );
  expect(people).toEqual([...people].sort((a, b) => b - a));

  const name = (await rows.first().getByRole("link").textContent()) ?? "";
  await page.getByLabel("Find a repo").fill(name);
  await expect(rows.first().getByRole("link")).toHaveText(name);
  await page.getByLabel("Find a repo").fill("no such repo");
  await expect(rows).toHaveCount(0);
  await expect(page.getByText("No repo in this list matches")).toBeVisible();
});

test("a failed download is reported", async ({ page }) => {
  await page.route("**/data/languages.json", (r) => r.fulfill({ status: 500 }));
  await page.goto("/#/languages");
  await expect(page.getByRole("alert")).toContainText("HTTP 500");
});

// The committed snapshot may cover only a few days, so the views that need weeks of history are
// tested with synthetic data. None of these numbers are published.
const meta = {
  window_start: "2025-12-01",
  data_as_of: "2026-02-28",
  days_observed: 90,
  sample_pct: 5,
  source: "databricks",
  generated_at: "2026-03-01T04:00:00+00:00",
};
const weeks = ["2025-12-01", "2025-12-08", "2025-12-15", "2025-12-22"];

test("velocity ranking replaces the fallback list when it exists", async ({ page }) => {
  const velocity = [
    { rank: 1, repo_name: "acme/one", stars_7d: 90, stars_prev_7d: 10, velocity: 80, growth_ratio: 8.3, z_score: 4.2 },
    { rank: 2, repo_name: "acme/two", stars_7d: 30, stars_prev_7d: 20, velocity: 10, growth_ratio: 1.5, z_score: null },
  ];
  await page.route("**/data/trending.json", (r) =>
    r.fulfill({ json: { meta, velocity, top_starred: [] } }),
  );
  await open(page, "trending", "Trending repos");
  await expect(page.getByRole("heading", { name: /Fastest-growing/ })).toBeVisible();
  await expect(page.getByRole("row", { name: /acme\/one/ })).toContainText("+80");
  await expect(page.getByText("Most starred repos")).toHaveCount(0);
});

test("language lines: legend, keyboard readout and table", async ({ page }) => {
  const weekly = weeks.flatMap((week, i) => [
    { language: "Go", week, events: 100 + i, repos: 9, share: 0.6 - i * 0.05 },
    { language: "Rust", week, events: 50 + i, repos: 4, share: 0.4 + i * 0.05 },
  ]);
  await page.route("**/data/languages.json", (r) =>
    r.fulfill({ json: { meta, weekly, coverage: { human_events: 1000, known_events: 600 } } }),
  );
  await open(page, "languages", "Language trends");
  await expect(page.locator(".legend li")).toHaveText(["Go", "Rust"]);
  const chart = page.getByRole("img", { name: /Weekly share/ });
  await chart.focus();
  await page.keyboard.press("ArrowRight");
  await page.keyboard.press("ArrowRight");
  await expect(page.getByRole("status")).toContainText("Week of 8 Dec 2025");
  await expect(page.getByRole("status")).toContainText("55.0% Go");
  await page.getByText("All values").click();
  await expect(page.getByRole("region", { name: /all values/ }).locator("tbody tr")).toHaveCount(4);
  const { violations } = await new AxeBuilder({ page }).analyze();
  expect(violations.map((v) => v.id)).toEqual([]);
});
