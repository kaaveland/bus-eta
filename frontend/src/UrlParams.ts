import type { Partition } from "./api.ts";
import { useEffect } from "react";
import { useLocation, useNavigate, useParams } from "react-router-dom";
import type { MapView } from "./components/MapComponent.tsx";

export interface TimeSlot {
  partition: Partition;
  hour: number;
}

export const parseNumericParam = (
  param: string | null,
  defaultValue: number,
) => {
  if (!param) return defaultValue;
  const parsed = parseFloat(param);
  return isFinite(parsed) ? parsed : defaultValue;
};

export const defaultMapView = (searchParams: URLSearchParams): MapView => {
  return {
    lat: parseNumericParam(searchParams.get("lat"), 60.91),
    lon: parseNumericParam(searchParams.get("lon"), 8),
    zoom: parseNumericParam(searchParams.get("zoom"), 5),
  };
};

export const relayoutMapHook = (
  setSearchParams: (
    params: URLSearchParams,
    options: { replace: boolean },
  ) => void,
  setMapView: (newView: MapView) => void,
  searchParams: URLSearchParams,
) => {
  return (newView: MapView) => {
    const newParams = new URLSearchParams(searchParams);
    newParams.set("lat", newView.lat.toString());
    newParams.set("lon", newView.lon.toString());
    newParams.set("zoom", newView.zoom.toString());
    // Moving the map shouldn't fill the back button's history
    setSearchParams(newParams, { replace: true });
    return setMapView(newView);
  };
};

export const useTimeSlot = (partitions: Partition[]): TimeSlot => {
  const { year, month, hour } = useParams();
  const defaultPartition = partitions[partitions.length - 1];
  const yearInt = parseInt(year ?? "0");
  const monthInt = parseInt(month ?? "0");
  const found = partitions.find(
    (p) => p.year === yearInt && p.month === monthInt,
  );
  const partition: Partition = found ?? defaultPartition;
  const parsed = parseInt(hour ?? "15");
  const selectedHour: number = isNaN(parsed)
    ? 15
    : Math.min(23, Math.max(0, parsed));

  return {
    partition,
    hour: selectedHour,
  };
};

/**
 * Show `path` in the address bar, replacing what's there and keeping the
 * query string, so the back button and shared links keep working.
 */
export const useCanonicalPath = (path: string) => {
  const location = useLocation();
  const navigate = useNavigate();
  useEffect(() => {
    if (decodeURI(location.pathname) !== path) {
      void navigate(path + location.search, { replace: true });
    }
  }, [path, location.pathname, location.search, navigate]);
};

/** Navigate to `path`, keeping the query string (the map view). */
export const useNavigateKeepingView = () => {
  const location = useLocation();
  const navigate = useNavigate();
  return (path: string) => void navigate(path + location.search);
};
