import type { PlannerTrips } from "./planner/analysis.ts";

// Find definitions/routes in api.py
// Set VITE_API_BASE_URL to use a local API, like http://127.0.0.1:5000/api/
const BASE_URL: string =
  (import.meta.env.VITE_API_BASE_URL as string | undefined) ??
  "https://kollektivcache.b-cdn.net/kollektivkart/";

export type StatsDataResponse = {
  aggregated_count: number;
  arrivals_count: number;
  date_range: {
    // TODO: Maybe there's some way to auto-json these into some date type?
    start: string;
    end: string;
  };
  leg_count: string;
  memory: number;
};

type RecordFromTable<T extends { [key: string]: unknown[] }> = {
  [K in keyof T]: T[K] extends Array<infer U> ? U : never;
};

export function getRow<T extends { [key: string]: unknown[] }>(
  index: number,
  table: T,
): RecordFromTable<T> {
  return Object.fromEntries(
    Object.entries(table).map(([key, column]) => [key, column[index]]),
  ) as RecordFromTable<T>;
}

async function fetchJson<T>(path: string): Promise<T> {
  const res = await fetch(`${BASE_URL}${path}`, {
    headers: {
      Accept: "application/json",
    },
  });
  if (!res.ok) throw new Error(`Failed to fetch ${path}`);
  // eslint-disable-next-line @typescript-eslint/no-unsafe-return
  return res.json();
}

export async function fetchStats(): Promise<StatsDataResponse> {
  return await fetchJson("stats");
}

export type Partition = {
  year: number;
  month: number;
};

export type Hour = {
  hour: number;
};

export async function fetchPartitions(): Promise<Partition[]> {
  return await fetchJson("partitions");
}

export type DataSources = {
  [key: string]: string | null;
};

export async function datasourceNames(): Promise<DataSources> {
  return await fetchJson("datasource-names");
}

export type LineRef = {
  label: string;
  line_ref: string;
};

export async function linesFor(datasource: string): Promise<LineRef[]> {
  const lines = await fetchJson<LineRef[]>(`lines/${datasource}`);
  const lastSeg = (label: string) => {
    const parts = label.split("_");
    return parts[parts.length - 1];
  };
  return lines.map((ref) => ({
    label: lastSeg(ref.label),
    line_ref: ref.line_ref,
  }));
}

// These things rarely change
export type Bootstrap = {
  partitions: Partition[];
  stats: StatsDataResponse;
  dataSources: DataSources;
};

export async function loadBootstrap(): Promise<Bootstrap> {
  const [stats, partitions, dataSources] = await Promise.all([
    fetchStats(),
    fetchPartitions(),
    datasourceNames(),
  ]);

  return {
    stats,
    partitions,
    dataSources,
  };
}

export type LegStats = {
  name: string[];
  from_stop: string[];
  to_stop: string[];
  data_source: string[];
  air_distance_meters: number[];
  lat: number[];
  lon: number[];
  rush_intensity: number[];
  hourly_quartile: number[];
  hourly_duration: number[];
  monthly_duration: number[];
  monthly_delay: number[];
  hourly_delay: number[];
  monthly_deviation: number[];
  hourly_deviation: number[];
  monthly_count: number[];
  hourly_count: number[];
  mean_hourly_duration: number[];
  mean_monthly_duration: number[];
};

export async function hotspots(
  year: number,
  month: number,
  hour: number,
): Promise<LegStats> {
  return await fetchJson(`hot-spots/${year}/${month}/${hour}`);
}

export async function leg_stats(
  year: number,
  month: number,
  hour: number,
  dataSource: string,
  lineRef?: string,
): Promise<LegStats> {
  const qparam = !lineRef ? "" : `?line_ref=${lineRef}`;
  return await fetchJson(
    `leg-stats/${year}/${month}/${hour}/${dataSource}${qparam}`,
  );
}

export type LegComparison = {
  name: string[];
  from_stop: string[];
  to_stop: string[];
  data_source: string[];
  net_change_seconds: number[];
  net_change_proportion: number[];
  net_change_pct: number[];
  air_distance_meters: number[];
  from_lat: number[];
  from_lon: number[];
  to_lat: number[];
  to_lon: number[];
  lat: number[];
  lon: number[];
  cur_hourly_quartile: number[];
  prev_hourly_quartile: number[];
  cur_hourly_duration: number[];
  prev_hourly_duration: number[];
  cur_hourly_delay: number[];
  prev_hourly_delay: number[];
  cur_hourly_deviation: number[];
  prev_hourly_deviation: number[];
  cur_mean_hourly_duration: number[];
  prev_mean_hourly_duration: number[];
  cur_monthly_count: number[];
  prev_monthly_count: number[];
  cur_hourly_count: number[];
  prev_hourly_count: number[];
};

export type ComparisonParameters = {
  previous: Partition;
  current: Partition;
  hour: number;
  data_source?: string;
  line_ref?: string;
};

export const comparisonStats = async ({
  previous,
  current,
  hour,
  data_source,
  line_ref,
}: ComparisonParameters) => {
  const qparams = [
    !line_ref ? "" : `line_ref=${line_ref}`,
    !data_source ? "" : `data_source=${data_source}`,
  ].join("&");
  const qstring = !qparams ? "" : `?${qparams}`;
  return await fetchJson<LegComparison>(
    `comparison/${current.year}/${current.month}/${previous.year}/${previous.month}/${hour}${qstring}`,
  );
};

export type StopGroup = {
  id: string;
  name: string;
  lat: number;
  lon: number;
  data_sources: string[];
  lines: string[];
};

export async function searchStops(text: string): Promise<StopGroup[]> {
  return await fetchJson(`planner/stops?q=${encodeURIComponent(text)}`);
}

export type PlannerResponse = {
  from: { id: string; name: string };
  to: { id: string; name: string };
  first: string;
  last: string;
  trips: PlannerTrips;
};

// Trips that leave `from` between start and end, in seconds after midnight
// Kept so swapping back and prefetching don't ask again
const plannerCache = new Map<string, Promise<PlannerResponse>>();
const PLANNER_CACHE_SIZE = 10;

// The whole day: the query costs the same, and changing the deadline
// needs no new request
export function plannerTrips(
  from: string,
  to: string,
): Promise<PlannerResponse> {
  const key = `${from}|${to}`;
  const cached = plannerCache.get(key);
  if (cached) return cached;
  const response = fetchJson<PlannerResponse>(
    `planner/trips/${encodeURIComponent(from)}/${encodeURIComponent(to)}`,
  );
  response.catch(() => plannerCache.delete(key));
  plannerCache.set(key, response);
  if (plannerCache.size > PLANNER_CACHE_SIZE) {
    plannerCache.delete(plannerCache.keys().next().value!);
  }
  return response;
}
