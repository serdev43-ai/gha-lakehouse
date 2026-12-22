// Types of public/data/*.json, written by src/gha_lakehouse/export/export_static.py.
import { useEffect, useState } from "react";

export interface Meta {
  window_start: string;
  data_as_of: string;
  days_observed: number;
  sample_pct: number;
  source: string;
  generated_at: string;
}

export interface Overview {
  meta: Meta;
  daily: {
    event_date: string;
    active_repos: number;
    events: number;
    bot_events: number;
    stars: number;
    prs_merged: number;
  }[];
}

export interface Velocity {
  rank: number;
  repo_name: string;
  stars_7d: number;
  stars_prev_7d: number;
  velocity: number;
  growth_ratio: number;
  z_score: number | null;
}

export interface Starred {
  repo_name: string;
  stars: number;
  forks: number;
  prs_opened: number;
  issues_opened: number;
}

export interface Trending {
  meta: Meta;
  velocity: Velocity[];
  top_starred: Starred[];
}

export interface LanguageWeek {
  language: string;
  week: string;
  events: number;
  repos: number;
  share: number;
}

export interface Languages {
  meta: Meta;
  weekly: LanguageWeek[];
  coverage: { human_events: number; known_events: number };
}

export interface MergeRepo {
  repo_name: string;
  merged_prs: number;
  median_hours: number;
  p90_hours: number;
}

export interface MergeTime {
  meta: Meta;
  weekly: { week: string; merged_prs: number; median_hours: number; p90_hours: number }[];
  distribution: { bucket: number; label: string; merged_prs: number }[];
  censoring: { merged_prs: number; censored_prs: number };
  repos: MergeRepo[];
}

export interface WatchlistRepo {
  repo_name: string;
  bus_factor: number;
  top_contributor_share: number;
  human_contributors: number;
  contributions: number;
}

export interface BusFactor {
  meta: Meta;
  distribution: { bus_factor: number; repos: number }[];
  watchlist: WatchlistRepo[];
}

interface Files {
  overview: Overview;
  trending: Trending;
  languages: Languages;
  pr_time_to_merge: MergeTime;
  bus_factor: BusFactor;
}

const cache = new Map<string, Promise<unknown>>();

function load<K extends keyof Files>(name: K): Promise<Files[K]> {
  let hit = cache.get(name);
  if (!hit) {
    hit = fetch(`${import.meta.env.BASE_URL}data/${name}.json`).then((r) => {
      if (!r.ok) throw new Error(`${name}.json: HTTP ${r.status}`);
      return r.json();
    });
    hit.catch(() => cache.delete(name)); // a failed load can be retried
    cache.set(name, hit);
  }
  return hit as Promise<Files[K]>;
}

export type Loaded<T> = { data?: T; error?: string };

export function useData<K extends keyof Files>(name: K): Loaded<Files[K]> {
  const [state, setState] = useState<Loaded<Files[K]>>({});
  useEffect(() => {
    let live = true;
    load(name).then(
      (data) => live && setState({ data }),
      (e: unknown) => live && setState({ error: e instanceof Error ? e.message : String(e) }),
    );
    return () => {
      live = false;
    };
  }, [name]);
  return state;
}
