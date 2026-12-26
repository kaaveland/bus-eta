import { type KeyboardEvent, useEffect, useId, useState } from "react";
import { searchStops, type StopGroup } from "../api.ts";

interface StopSearchProps {
  label: string;
  selectedName: string | null;
  onSelect: (stop: StopGroup) => void;
}

// A combobox: focus stays in the input, and the keys move a highlight
// through the results
export default function StopSearch({
  label,
  selectedName,
  onSelect,
}: StopSearchProps) {
  const [text, setText] = useState(selectedName ?? "");
  const [results, setResults] = useState<StopGroup[]>([]);
  const [open, setOpen] = useState(false);
  const [active, setActive] = useState(-1);
  const listId = useId();

  useEffect(() => {
    // eslint-disable-next-line react-hooks/set-state-in-effect
    setText(selectedName ?? "");
  }, [selectedName]);

  useEffect(() => {
    if (!open || text.trim().length < 2) return;
    let current = true;
    const timer = setTimeout(() => {
      searchStops(text.trim())
        .then((found) => {
          if (!current) return;
          setResults(found);
          setActive(-1);
        })
        .catch(console.error);
    }, 250);
    return () => {
      current = false;
      clearTimeout(timer);
    };
  }, [text, open]);

  const showList = open && results.length > 0;

  const choose = (stop: StopGroup) => {
    setOpen(false);
    setActive(-1);
    setText(stop.name);
    onSelect(stop);
  };

  const onKeyDown = (e: KeyboardEvent<HTMLInputElement>) => {
    if (!showList) {
      if (e.key === "ArrowDown" && results.length > 0) {
        e.preventDefault();
        setOpen(true);
        setActive(0);
      }
      return;
    }
    const n = results.length;
    if (e.key === "ArrowDown") {
      e.preventDefault();
      setActive((a) => (a + 1) % n);
    } else if (e.key === "ArrowUp") {
      e.preventDefault();
      setActive((a) => (a <= 0 ? n - 1 : a - 1));
    } else if (e.key === "Enter") {
      e.preventDefault();
      choose(results[Math.max(active, 0)]);
    } else if (e.key === "Escape" || e.key === "Tab") {
      // Tab still moves focus on, as usual
      setOpen(false);
      setActive(-1);
    }
  };

  return (
    <label className="stop-search">
      {label}
      <input
        type="search"
        role="combobox"
        aria-expanded={showList}
        aria-controls={listId}
        aria-autocomplete="list"
        aria-activedescendant={
          showList && active >= 0 ? `${listId}-${active}` : undefined
        }
        value={text}
        placeholder="Stop name"
        onChange={(e) => {
          setText(e.target.value);
          setOpen(true);
        }}
        onFocus={() => setOpen(true)}
        onBlur={() => setOpen(false)}
        onKeyDown={onKeyDown}
      />
      {showList && (
        <ul className="stop-results" role="listbox" id={listId}>
          {results.map((stop, i) => (
            <li
              key={stop.id}
              id={`${listId}-${i}`}
              role="option"
              aria-selected={i === active}
              // Before the input's blur, which would close the list
              onMouseDown={(e) => {
                e.preventDefault();
                choose(stop);
              }}
              onMouseEnter={() => setActive(i)}
            >
              <span className="stop-name">{stop.name}</span>
              <span className="stop-lines">
                {stop.data_sources.join(", ")} · {stop.lines.join(", ")}
              </span>
            </li>
          ))}
        </ul>
      )}
    </label>
  );
}
