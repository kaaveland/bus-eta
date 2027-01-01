import Plot from "react-plotly.js";
import { clock, type MinuteStats, type Quantiles } from "./analysis.ts";
import useNarrow from "./useNarrow.ts";

// One hue, light to dark: outer band, inner band, median
const OUTER = "#cce3fd";
const INNER = "#84b9f3";
const MEDIAN = "#1b64be";
const INK = "#191919";
const INK_SECONDARY = "#666666";
const GRID = "#eeeeee";

// Plotly formats times on a date axis, so put every time on one day
const asTime = (seconds: number) => {
  const minutes = Math.round(seconds / 60);
  const day = Math.floor(minutes / 1440);
  const m = minutes % 1440;
  const hh = Math.floor(m / 60)
    .toString()
    .padStart(2, "0");
  const mm = (m % 60).toString().padStart(2, "0");
  return `2000-01-${(1 + day).toString().padStart(2, "0")} ${hh}:${mm}`;
};
const asMinutes = (seconds: number) => Math.round((seconds / 60) * 10) / 10;
const minutesLabel = (seconds: number) => `${Math.round(seconds / 60)} min`;

type Axis = "y" | "y2" | "y3";

function bands(
  minutes: MinuteStats[],
  pick: (m: MinuteStats) => Quantiles,
  yaxis: Axis,
  what: string,
  medianLabel: (m: MinuteStats) => string,
) {
  const x = minutes.map((m) => asTime(m.at));
  const q = minutes.map(pick);
  const line = (values: number[], extra: object) => ({
    type: "scatter" as const,
    mode: "lines" as const,
    x,
    y: values.map(asMinutes),
    yaxis,
    ...extra,
  });
  const range = (lo: number, hi: number) =>
    `${Math.round(lo / 60)}–${Math.round(hi / 60)} min`;
  const legend = yaxis === "y";
  return [
    line(
      q.map((v) => v.p10),
      { line: { width: 0 }, hoverinfo: "skip", showlegend: false },
    ),
    line(
      q.map((v) => v.p90),
      {
        line: { width: 0 },
        fill: "tonexty",
        fillcolor: OUTER,
        name: "8 days in 10",
        legendgroup: "outer",
        showlegend: legend,
        customdata: q.map((v) => range(v.p10, v.p90)),
        hovertemplate: `${what}, 8 days in 10: %{customdata}<extra></extra>`,
      },
    ),
    line(
      q.map((v) => v.p25),
      { line: { width: 0 }, hoverinfo: "skip", showlegend: false },
    ),
    line(
      q.map((v) => v.p75),
      {
        line: { width: 0 },
        fill: "tonexty",
        fillcolor: INNER,
        name: "Half the days",
        legendgroup: "inner",
        showlegend: legend,
        customdata: q.map((v) => range(v.p25, v.p75)),
        hovertemplate: `${what}, half the days: %{customdata}<extra></extra>`,
      },
    ),
    line(
      q.map((v) => v.p50),
      {
        line: { width: 2, color: MEDIAN },
        name: "Typical day",
        legendgroup: "median",
        showlegend: legend,
        customdata: minutes.map(medianLabel),
        hovertemplate: `${what}, typical: %{customdata}<extra></extra>`,
      },
    ),
  ];
}

interface PlannerChartsProps {
  minutes: MinuteStats[];
  target: number;
  recommendation: MinuteStats | null;
  fromName: string;
  toName: string;
}

export default function PlannerCharts({
  minutes,
  target,
  recommendation,
  fromName,
  toName,
}: PlannerChartsProps) {
  const narrow = useNarrow();
  const x = minutes.map((m) => asTime(m.at));
  const data = [
    ...bands(
      minutes,
      (m) => m.journey,
      "y",
      "Stop to stop",
      (m) =>
        `${minutesLabel(m.journey.p50)} (wait ${minutesLabel(m.wait.p50)}, at ${toName} ${clock(m.arrival.p50)})`,
    ),
    ...bands(
      minutes,
      (m) => m.wait,
      "y2",
      `Wait at ${fromName}`,
      (m) => minutesLabel(m.wait.p50),
    ),
    {
      type: "scatter" as const,
      mode: "lines" as const,
      x,
      y: minutes.map((m) => Math.round(m.inTime * 100)),
      yaxis: "y3" as const,
      line: { width: 2, color: MEDIAN, shape: "hv" as const },
      showlegend: false,
      customdata: minutes.map(
        (m) =>
          `line ${m.usualLine} at ${clock(m.usualScheduled)}, ${m.days} days`,
      ),
      hovertemplate: `In time: %{y}% · usually %{customdata}<extra></extra>`,
    },
  ];

  const recommendationLine = recommendation
    ? [
        {
          type: "line" as const,
          xref: "x" as const,
          yref: "paper" as const,
          x0: asTime(recommendation.at),
          x1: asTime(recommendation.at),
          y0: 0,
          y1: 1,
          line: { color: INK, width: 2 },
        },
      ]
    : [];
  const firstAt = minutes[0]?.at ?? 0;
  const lastAt = minutes[minutes.length - 1]?.at ?? firstAt;
  const labelLeft =
    recommendation !== null &&
    lastAt > firstAt &&
    (recommendation.at - firstAt) / (lastAt - firstAt) > 0.65;
  const recommendationLabel = recommendation
    ? [
        {
          xref: "x" as const,
          yref: "paper" as const,
          x: asTime(recommendation.at),
          y: 1,
          xanchor: labelLeft ? ("right" as const) : ("left" as const),
          yanchor: "top" as const,
          xshift: labelLeft ? -4 : 4,
          showarrow: false,
          text: `Be there by ${clock(recommendation.at)}`,
          font: { color: INK, size: 13 },
          bgcolor: "rgba(255, 255, 255, 0.85)",
        },
      ]
    : [];

  return (
    <Plot
      useResizeHandler={true}
      className="figure"
      data={data}
      layout={{
        autosize: true,
        height: narrow ? 520 : 720,
        margin: narrow
          ? { l: 45, r: 10, t: 10, b: 70 }
          : { l: 70, r: 20, t: 30, b: 40 },
        paper_bgcolor: "#f5f5f0",
        plot_bgcolor: "#ffffff",
        hovermode: "x unified",
        // Dragging would zoom, and on a phone it should scroll the page
        dragmode: false,
        legend: narrow
          ? { orientation: "h", x: 0, y: -0.06, yanchor: "top" }
          : { orientation: "h", x: 0, y: 1.07 },
        xaxis: {
          type: "date",
          tickformat: "%H:%M",
          title: { text: narrow ? "" : `When you're at ${fromName}` },
          fixedrange: true,
          hoverformat: "%H:%M",
          gridcolor: GRID,
          // The hover cursor: light, so it doesn't look like the answer line
          showspikes: true,
          spikemode: "across",
          spikedash: "solid",
          spikecolor: "#bbbbbb",
          spikethickness: 1,
        },
        yaxis: {
          domain: [0.45, 1],
          title: { text: "Stop to stop (min)" },
          fixedrange: true,
          rangemode: "tozero",
          gridcolor: GRID,
        },
        yaxis2: {
          domain: [0.22, 0.4],
          title: { text: "Wait (min)" },
          fixedrange: true,
          rangemode: "tozero",
          gridcolor: GRID,
        },
        yaxis3: {
          domain: [0, 0.17],
          title: { text: "In time (%)" },
          fixedrange: true,
          range: [0, 105],
          gridcolor: GRID,
        },
        shapes: [
          {
            type: "line",
            xref: "paper",
            yref: "y3",
            x0: 0,
            x1: 1,
            y0: target * 100,
            y1: target * 100,
            line: { color: INK_SECONDARY, width: 1, dash: "dash" },
          },
          ...recommendationLine,
        ],
        annotations: recommendationLabel,
      }}
      config={{ displayModeBar: false }}
    />
  );
}
