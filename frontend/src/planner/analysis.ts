// Times are seconds after midnight of the operating day.

export type PlannerTrips = {
  date: string[];
  weekday: number[];
  data_source: string[];
  line_ref: string[];
  line: string[];
  sched_dep: number[];
  dep: (number | null)[];
  sched_arr: number[];
  arr: (number | null)[];
};

export type DayFilter = "weekdays" | "saturday" | "sunday";

export interface AnalysisOptions {
  deadline: number;
  // Minutes at the stop to look at, ending at the deadline
  windowMinutes: number;
  days: DayFilter;
  // Share of days that should make the deadline, 0-1
  target: number;
}

export type Quantiles = {
  p10: number;
  p25: number;
  p50: number;
  p75: number;
  p90: number;
};

export interface MinuteStats {
  // Time at the stop
  at: number;
  days: number;
  wait: Quantiles;
  ride: Quantiles;
  // Wait plus ride
  journey: Quantiles;
  arrival: Quantiles;
  // At the destination by then on the target share of days
  arrivalAtTarget: number;
  // Share of days that reach the destination by the deadline
  inTime: number;
  // The departure caught most often
  usualLine: string;
  usualScheduled: number;
  // When the usual departure typically leaves, on the days it is the one caught
  usualLeaves: number;
}

export interface DepartureStats {
  line: string;
  scheduled: number;
  days: number;
  // Median seconds late when leaving the stop
  lateAtStop: number;
  ride: Quantiles;
  inTime: number;
  // Share of days the departure was still there 1 and 2 minutes after its time
  caughtOneMinuteLate: number;
  caughtTwoMinutesLate: number;
}

export interface Analysis {
  days: number;
  coverage: number;
  minutes: MinuteStats[];
  recommendation: MinuteStats | null;
  departures: DepartureStats[];
}

interface Bus {
  line: string;
  scheduled: number;
  dep: number;
  arr: number;
}

// A bus without measured times due this long before a minute could have been
// the one you caught, so that minute is left out for that day
const UNKNOWN_SLACK = 180;
// Fewer days than this at a minute is too little to say anything
const MIN_DAYS = 10;

const dayMatches = (weekday: number, days: DayFilter) =>
  days === "weekdays"
    ? weekday <= 5
    : days === "saturday"
      ? weekday === 6
      : weekday === 7;

// The smallest value that at least `share` of the values are at or below.
// Not interpolated, so it agrees with counting the days in time.
const reachedBy = (values: number[], share: number): number => {
  const sorted = [...values].sort((a, b) => a - b);
  return sorted[Math.max(0, Math.ceil(share * sorted.length) - 1)];
};

export const quantiles = (values: number[]): Quantiles => {
  const sorted = [...values].sort((a, b) => a - b);
  const at = (q: number) => {
    const pos = (sorted.length - 1) * q;
    const lo = Math.floor(pos);
    const hi = Math.ceil(pos);
    return sorted[lo] + (sorted[hi] - sorted[lo]) * (pos - lo);
  };
  return {
    p10: at(0.1),
    p25: at(0.25),
    p50: at(0.5),
    p75: at(0.75),
    p90: at(0.9),
  };
};

const mode = (values: string[]): string => {
  const counts = new Map<string, number>();
  let best = values[0];
  for (const v of values) {
    const n = (counts.get(v) ?? 0) + 1;
    counts.set(v, n);
    if (n > (counts.get(best) ?? 0)) best = v;
  }
  return best;
};

export const clock = (seconds: number): string => {
  const minutes = Math.round(seconds / 60);
  const h = Math.floor(minutes / 60) % 24;
  const m = minutes % 60;
  return `${h.toString().padStart(2, "0")}:${m.toString().padStart(2, "0")}`;
};

// First index in buses (sorted by dep) that leaves at or after t
const firstLeavingAfter = (buses: Bus[], t: number): number => {
  let lo = 0;
  let hi = buses.length;
  while (lo < hi) {
    const mid = (lo + hi) >> 1;
    if (buses[mid].dep < t) lo = mid + 1;
    else hi = mid;
  }
  return lo;
};

export function analyse(
  trips: PlannerTrips,
  options: AnalysisOptions,
): Analysis {
  const { deadline, windowMinutes, days, target } = options;
  const known = new Map<string, Bus[]>();
  const unknown = new Map<string, number[]>();
  let measured = 0;
  let inWindow = 0;
  const windowStart = deadline - windowMinutes * 60;

  for (let i = 0; i < trips.date.length; i++) {
    if (!dayMatches(trips.weekday[i], days)) continue;
    const date = trips.date[i];
    const dep = trips.dep[i];
    const arr = trips.arr[i];
    const scheduled = trips.sched_dep[i];
    const counts = scheduled >= windowStart && scheduled <= deadline;
    if (counts) inWindow++;
    if (!known.has(date)) {
      known.set(date, []);
      unknown.set(date, []);
    }
    if (dep !== null && arr !== null) {
      if (counts) measured++;
      known.get(date)!.push({ line: trips.line[i], scheduled, dep, arr });
    } else {
      unknown.get(date)!.push(scheduled);
    }
  }
  for (const buses of known.values()) buses.sort((a, b) => a.dep - b.dep);

  const minutes: MinuteStats[] = [];
  for (let at = windowStart; at <= deadline; at += 60) {
    const wait: number[] = [];
    const ride: number[] = [];
    const journey: number[] = [];
    const arrival: number[] = [];
    const caught: string[] = [];
    const leaves: number[] = [];
    let inTime = 0;
    for (const [date, buses] of known) {
      const next = buses[firstLeavingAfter(buses, at)];
      if (!next) continue;
      const maybeMissed = unknown
        .get(date)!
        .some((s) => s >= at - UNKNOWN_SLACK && s <= next.dep);
      if (maybeMissed) continue;
      wait.push(next.dep - at);
      ride.push(next.arr - next.dep);
      journey.push(next.arr - at);
      arrival.push(next.arr);
      caught.push(`${next.line}|${next.scheduled}`);
      leaves.push(next.dep);
      if (next.arr <= deadline) inTime++;
    }
    if (wait.length < MIN_DAYS) continue;
    const usual = mode(caught);
    const [usualLine, usualScheduled] = usual.split("|");
    const usualLeaves = quantiles(
      leaves.filter((_, i) => caught[i] === usual),
    ).p50;
    minutes.push({
      at,
      days: wait.length,
      wait: quantiles(wait),
      ride: quantiles(ride),
      journey: quantiles(journey),
      arrival: quantiles(arrival),
      arrivalAtTarget: reachedBy(arrival, target),
      inTime: inTime / wait.length,
      usualLine,
      usualScheduled: parseInt(usualScheduled),
      usualLeaves,
    });
  }

  const recommendation =
    [...minutes].reverse().find((m) => m.inTime >= target) ?? null;

  return {
    days: known.size,
    coverage: inWindow ? measured / inWindow : 0,
    minutes,
    recommendation,
    departures: departureStats(known, windowStart, deadline),
  };
}

function departureStats(
  known: Map<string, Bus[]>,
  windowStart: number,
  deadline: number,
): DepartureStats[] {
  // Buses on one timetable (extra buses at peak) are one departure: you
  // catch it if either is still there
  const groups = new Map<string, Map<string, Bus[]>>();
  for (const [date, buses] of known) {
    for (const bus of buses) {
      if (bus.scheduled < windowStart || bus.scheduled > deadline) continue;
      const key = `${bus.line}|${bus.scheduled}`;
      if (!groups.has(key)) groups.set(key, new Map());
      const perDay = groups.get(key)!;
      if (!perDay.has(date)) perDay.set(date, []);
      perDay.get(date)!.push(bus);
    }
  }
  const stats: DepartureStats[] = [];
  for (const perDay of groups.values()) {
    if (perDay.size < MIN_DAYS) continue;
    const all = [...perDay.values()].flat();
    const { line, scheduled } = all[0];
    const lastToLeave = [...perDay.values()].map((buses) =>
      Math.max(...buses.map((b) => b.dep)),
    );
    const firstToArrive = [...perDay.values()].map((buses) =>
      Math.min(...buses.map((b) => b.arr)),
    );
    stats.push({
      line,
      scheduled,
      days: perDay.size,
      lateAtStop: quantiles(all.map((b) => b.dep - b.scheduled)).p50,
      ride: quantiles(all.map((b) => b.arr - b.dep)),
      inTime: firstToArrive.filter((a) => a <= deadline).length / perDay.size,
      caughtOneMinuteLate:
        lastToLeave.filter((d) => d >= scheduled + 60).length / perDay.size,
      caughtTwoMinutesLate:
        lastToLeave.filter((d) => d >= scheduled + 120).length / perDay.size,
    });
  }
  return stats.sort((a, b) => a.scheduled - b.scheduled);
}
