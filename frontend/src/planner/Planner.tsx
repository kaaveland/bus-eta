import { useEffect, useMemo, useState } from "react";
import { useSearchParams } from "react-router-dom";
import { type Partition, type PlannerResponse, plannerTrips } from "../api.ts";
import NavBar from "../components/NavBar.tsx";
import { useTimeSlot } from "../UrlParams.ts";
import {
  analyse,
  clock,
  type DayFilter,
  type MinuteStats,
} from "./analysis.ts";
import PlannerCharts from "./PlannerCharts.tsx";
import StopSearch from "./StopSearch.tsx";

const TARGETS: { value: number; label: string }[] = [
  { value: 0.5, label: "Half the days" },
  { value: 0.8, label: "4 days in 5" },
  { value: 0.9, label: "9 days in 10" },
  { value: 0.95, label: "19 days in 20" },
];
const DAYS: { value: DayFilter; label: string; plural: string }[] = [
  { value: "weekdays", label: "Weekdays", plural: "weekdays" },
  { value: "saturday", label: "Saturdays", plural: "Saturdays" },
  { value: "sunday", label: "Sundays", plural: "Sundays" },
];
const WINDOW_MINUTES = 60;

const parseClock = (text: string | null, fallback: number) => {
  const match = /^(\d{1,2}):(\d{2})$/.exec(text ?? "");
  if (!match) return fallback;
  const seconds = parseInt(match[1]) * 3600 + parseInt(match[2]) * 60;
  return seconds < 86400 ? seconds : fallback;
};

const minutes = (seconds: number) => Math.round(seconds / 60);

interface PlannerProps {
  partitions: Partition[];
}

export default function Planner({ partitions }: PlannerProps) {
  const slot = useTimeSlot(partitions);
  const [params, setParams] = useSearchParams();
  const from = params.get("from");
  const to = params.get("to");
  const deadline = parseClock(params.get("by"), 9 * 3600);
  const days = DAYS.find((d) => d.value === params.get("days")) ?? DAYS[0];
  const target =
    TARGETS.find((t) => t.value === parseFloat(params.get("target") ?? ""))
      ?.value ?? 0.9;

  const [names, setNames] = useState<{ from?: string; to?: string }>({});
  const [response, setResponse] = useState<PlannerResponse | null>(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);

  const update = (changes: Record<string, string>) => {
    const next = new URLSearchParams(params);
    for (const [key, value] of Object.entries(changes)) next.set(key, value);
    setParams(next);
  };

  // Buses that leave after the deadline still tell how long the last
  // minutes wait, so fetch a while past it
  const start = deadline - WINDOW_MINUTES * 60 - 600;
  const end = deadline + 90 * 60;

  useEffect(() => {
    if (!from || !to) return;
    let current = true;
    // eslint-disable-next-line react-hooks/set-state-in-effect
    setLoading(true);
    plannerTrips(from, to, start, end)
      .then((r) => {
        if (!current) return;
        setResponse(r);
        setNames({ from: r.from.name, to: r.to.name });
        setError(null);
      })
      .catch((e: unknown) => current && setError(String(e)))
      .finally(() => current && setLoading(false));
    return () => {
      current = false;
    };
  }, [from, to, start, end]);

  const analysis = useMemo(
    () =>
      response && response.from.id === from && response.to.id === to
        ? analyse(response.trips, {
            deadline,
            windowMinutes: WINDOW_MINUTES,
            days: days.value,
            target,
          })
        : null,
    [response, from, to, deadline, days.value, target],
  );

  const targetLabel = TARGETS.find((t) => t.value === target)!.label;

  return (
    <div className="content planner">
      <NavBar slot={slot} />
      <h2>When should I be at the stop?</h2>
      <div className="controls">
        <StopSearch
          label="From"
          selectedName={names.from ?? null}
          onSelect={(stop) => {
            setNames((n) => ({ ...n, from: stop.name }));
            update({ from: stop.id });
          }}
        />
        <button
          type="button"
          className="swap"
          title="Swap"
          disabled={!from || !to}
          onClick={() => {
            setNames({ from: names.to, to: names.from });
            update({ from: to!, to: from! });
          }}
        >
          ⇄
        </button>
        <StopSearch
          label="To"
          selectedName={names.to ?? null}
          onSelect={(stop) => {
            setNames((n) => ({ ...n, to: stop.name }));
            update({ to: stop.id });
          }}
        />
        <label>
          Be there by
          <input
            type="time"
            step={60}
            value={clock(deadline)}
            onChange={(e) => e.target.value && update({ by: e.target.value })}
          />
        </label>
        <label>
          Days
          <select
            value={days.value}
            onChange={(e) => update({ days: e.target.value })}
          >
            {DAYS.map((d) => (
              <option key={d.value} value={d.value}>
                {d.label}
              </option>
            ))}
          </select>
        </label>
        <label>
          Make it
          <select
            value={target}
            onChange={(e) => update({ target: e.target.value })}
          >
            {TARGETS.map((t) => (
              <option key={t.value} value={t.value}>
                {t.label}
              </option>
            ))}
          </select>
        </label>
      </div>

      {!from || !to ? (
        <p className="planner-hint">
          Pick the stop you leave from and the stop you're going to. Only direct
          journeys are counted: any line between the two stops, no changes.
        </p>
      ) : error ? (
        <p className="planner-hint">Couldn't load the trips: {error}</p>
      ) : !analysis || !response ? (
        <p className="planner-hint">Loading...</p>
      ) : (
        <>
          <Answer
            recommendation={analysis.recommendation}
            fromName={response.from.name}
            toName={response.to.name}
            deadline={deadline}
            targetLabel={targetLabel}
            daysLabel={days.plural}
          />
          {analysis.minutes.length > 0 && (
            <>
              <PlannerCharts
                minutes={analysis.minutes}
                deadline={deadline}
                target={target}
                recommendation={analysis.recommendation}
                fromName={response.from.name}
                toName={response.to.name}
              />
              <HowToRead
                fromName={response.from.name}
                toName={response.to.name}
                deadline={deadline}
              />
            </>
          )}
          {analysis.departures.length > 0 && (
            <table className="departures">
              <caption>
                Departures from {response.from.name} between{" "}
                {clock(deadline - WINDOW_MINUTES * 60)} and {clock(deadline)}
              </caption>
              <thead>
                <tr>
                  <th>Line</th>
                  <th>Leaves</th>
                  <th>Typically late</th>
                  <th>Ride</th>
                  <th>In time</th>
                  <th>Still there 1 min after</th>
                  <th>2 min after</th>
                  <th>Days</th>
                </tr>
              </thead>
              <tbody>
                {analysis.departures.map((d) => (
                  <tr key={`${d.line}-${d.scheduled}`}>
                    <td>{d.line}</td>
                    <td>{clock(d.scheduled)}</td>
                    <td>{(d.lateAtStop / 60).toFixed(1)} min</td>
                    <td>
                      {minutes(d.ride.p50)} min (≤ {minutes(d.ride.p90)})
                    </td>
                    <td>{Math.round(d.inTime * 100)}%</td>
                    <td>{Math.round(d.caughtOneMinuteLate * 100)}%</td>
                    <td>{Math.round(d.caughtTwoMinutesLate * 100)}%</td>
                    <td>{d.days}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          )}
          <p className="planner-note">
            {loading ? "Updating… " : ""}
            Based on {analysis.days} {days.plural} from {response.first} to{" "}
            {response.last}. Time is counted from when you're at the stop: the
            wait plus the ride. {Math.round(analysis.coverage * 100)}% of the
            departures in the window have measured times; the minutes where a
            departure without times could have been the one you caught are left
            out.
          </p>
        </>
      )}
    </div>
  );
}

interface AnswerProps {
  recommendation: MinuteStats | null;
  fromName: string;
  toName: string;
  deadline: number;
  targetLabel: string;
  daysLabel: string;
}

function Answer({
  recommendation,
  fromName,
  toName,
  deadline,
  targetLabel,
  daysLabel,
}: AnswerProps) {
  const goal = `To reach ${toName} by ${clock(deadline)} on ${targetLabel.toLowerCase()} (${daysLabel})`;
  if (!recommendation) {
    return (
      <section className="answer-card answer-card-empty">
        <p className="answer-lead">{goal}</p>
        <p className="answer-headline">
          No time in the hour before gets you there
        </p>
        <p className="answer-bus">Try a later deadline or a lower target.</p>
      </section>
    );
  }
  const r = recommendation;
  return (
    <section className="answer-card">
      <p className="answer-lead">{goal}</p>
      <p className="answer-headline">
        Be at {fromName} by <time>{clock(r.at)}</time>
      </p>
      <p className="answer-bus">
        <UsualDeparture stats={r} />
      </p>
      <dl className="answer-stats">
        <div>
          <dt>Stop to stop</dt>
          <dd>{minutes(r.journey.p50)} min</dd>
          <span>
            8 days in 10: {minutes(r.journey.p10)}–{minutes(r.journey.p90)} min
          </span>
        </div>
        <div>
          <dt>Wait</dt>
          <dd>{minutes(r.wait.p50)} min</dd>
          <span>
            8 days in 10: {minutes(r.wait.p10)}–{minutes(r.wait.p90)} min
          </span>
        </div>
        <div>
          <dt>Ride</dt>
          <dd>{minutes(r.ride.p50)} min</dd>
          <span>
            8 days in 10: {minutes(r.ride.p10)}–{minutes(r.ride.p90)} min
          </span>
        </div>
        <div>
          <dt>At {toName}</dt>
          <dd>{clock(r.arrival.p50)}</dd>
          <span>
            {targetLabel} by {clock(r.arrivalAtTarget)}
          </span>
        </div>
      </dl>
      <p className="answer-footnote">
        Typical values, so they don't add up exactly.
      </p>
    </section>
  );
}

interface HowToReadProps {
  fromName: string;
  toName: string;
  deadline: number;
}

function HowToRead({ fromName, toName, deadline }: HowToReadProps) {
  return (
    <section className="planner-explain">
      <h3>How to read the charts</h3>
      <p>
        Each point along the bottom is a minute you could be at {fromName}. The
        top chart shows how long it takes from then until you're at {toName}:
        the wait for the bus plus the ride. The dark line is a typical day. Half
        the days fall inside the darker band, and 8 days in 10 inside the
        lighter one.
      </p>
      <p>
        <strong>
          The width of the bands shows how unpredictable the trip is.
        </strong>{" "}
        A narrow band means it takes about the same time every day. A wide band
        means it varies from day to day, so you need more margin to be sure.
        Where the bands are below the dashed line, you're at {toName} before{" "}
        {clock(deadline)}.
      </p>
      <p>
        The saw-tooth comes from the timetable: the wait is shortest right
        before a departure, and jumps when you've just missed one. The bottom
        chart is the share of days you make it in time, and the solid line marks
        the answer above.
      </p>
      <p>
        Being at the stop earlier isn't always better. When a bus is badly
        delayed on the way, the next one can overtake it, so on that day you'd
        have arrived sooner by just missing it. That shows up as a small dip in
        the bottom chart.
      </p>
    </section>
  );
}

function UsualDeparture({ stats }: { stats: MinuteStats }) {
  const { usualLine, usualScheduled, usualLeaves } = stats;
  const late = minutes(usualLeaves - usualScheduled);
  return (
    <>
      You'll usually catch line {usualLine} scheduled for{" "}
      {clock(usualScheduled)}
      {late >= 1 ? `, which is typically ${late} min late` : ""}.
    </>
  );
}
