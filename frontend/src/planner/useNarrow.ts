import { useSyncExternalStore } from "react";

// Same breakpoint as the phone layout in index.css
const query = window.matchMedia("(max-width: 600px)");

const subscribe = (onChange: () => void) => {
  query.addEventListener("change", onChange);
  return () => query.removeEventListener("change", onChange);
};

export default function useNarrow(): boolean {
  return useSyncExternalStore(subscribe, () => query.matches);
}
