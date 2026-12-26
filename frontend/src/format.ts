import type { Partition } from "./api.ts";

const pad = (n: number) => n.toString().padStart(2, "0");

/** Like 2025-01 */
export const monthLabel = ({ year, month }: Partition) =>
  `${year}-${pad(month)}`;

/** Like 08:00–09:00, and 23:00–00:00 */
export const hourRange = (hour: number) =>
  `${pad(hour)}:00–${pad((hour + 1) % 24)}:00`;
