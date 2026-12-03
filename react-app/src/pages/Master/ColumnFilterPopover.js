import React, { useEffect, useLayoutEffect, useMemo, useRef, useState } from "react";
import { createPortal } from "react-dom";

const DEBOUNCE_MS = 300;

const POPOVER_WIDTH = 280;
const GAP = 6;
const WINDOW_MARGIN = 8;

const collator = new Intl.Collator("en", { numeric: true, sensitivity: "base" });

/** A to Z order in which AYAN2 comes before AYAN10. */
export const compareText = (a, b) => collator.compare(a, b);

/** Blank cells have the value "". */
export const filterValueLabel = (value) => (value === "" ? "(Blank)" : value);

function matchesSearch(value, search) {
  return filterValueLabel(value).toLowerCase().includes(search.trim().toLowerCase());
}

/** Returns `value` once it has stopped changing for `delay` ms. */
function useDebouncedValue(value, delay) {
  const [debounced, setDebounced] = useState(value);
  useEffect(() => {
    const timer = setTimeout(() => setDebounced(value), delay);
    return () => clearTimeout(timer);
  }, [value, delay]);
  return debounced;
}

/**
 * The list that opens from a column's filter icon.
 * `options` is [{ value, count }], already in display order. `allValues` is every
 * value of the column, also those hidden by other columns' filters.
 * Ticks are kept here and reach the table only through Apply; closing any other
 * way drops them. As in Excel, a search with no tick changed applies every match.
 */
function ColumnFilterPopover({ label, options, allValues, applied, anchor, onApply, onClose }) {
  const [search, setSearch] = useState("");
  const [selected, setSelected] = useState(applied);
  const debouncedSearch = useDebouncedValue(search, DEBOUNCE_MS);
  const popoverRef = useRef(null);
  const searchRef = useRef(null);

  const visibleOptions = useMemo(
    () => options.filter((o) => matchesSearch(o.value, debouncedSearch)),
    [options, debouncedSearch],
  );

  const selectedSet = new Set(selected);
  const isChanged =
    selected.length !== applied.length || applied.some((value) => !selectedSet.has(value));
  const isSearching = debouncedSearch.trim() !== "";

  let applyLabel = "Apply";
  if (isChanged && selected.length > 0) applyLabel = `Apply (${selected.length} selected)`;
  else if (!isChanged && isSearching) {
    const n = visibleOptions.length;
    applyLabel = `Apply (${n} ${n === 1 ? "match" : "matches"})`;
  }
  const canApply = isChanged || (isSearching && visibleOptions.length > 0);

  /*
   * Keeps the list under its icon. Runs after every render too, because the
   * icon moves when filtering changes the table's column widths.
   */
  const placeUnderIcon = () => {
    const popover = popoverRef.current;
    if (!popover) return;
    const icon = anchor.getBoundingClientRect();
    const height = popover.offsetHeight;

    const maxLeft = window.innerWidth - POPOVER_WIDTH - WINDOW_MARGIN;
    const left = Math.max(WINDOW_MARGIN, Math.min(icon.right - POPOVER_WIDTH, maxLeft));

    const fitsBelow = icon.bottom + GAP + height + WINDOW_MARGIN <= window.innerHeight;
    const top = fitsBelow
      ? icon.bottom + GAP
      : Math.max(WINDOW_MARGIN, icon.top - GAP - height);

    popover.style.left = `${left}px`;
    popover.style.top = `${top}px`;
  };

  useLayoutEffect(placeUnderIcon);

  useEffect(() => {
    window.addEventListener("scroll", placeUnderIcon, true);
    window.addEventListener("resize", placeUnderIcon);
    return () => {
      window.removeEventListener("scroll", placeUnderIcon, true);
      window.removeEventListener("resize", placeUnderIcon);
    };
  });

  useEffect(() => {
    searchRef.current?.focus({ preventScroll: true });
  }, []);

  const closeAndReturnFocus = () => {
    onClose();
    anchor.focus({ preventScroll: true });
  };

  useEffect(() => {
    const handleMouseDown = (e) => {
      // A click on the icon itself is handled by the icon (it toggles the list).
      if (popoverRef.current?.contains(e.target) || anchor.contains(e.target)) return;
      onClose();
    };
    const handleKeyDown = (e) => {
      if (e.key === "Escape") closeAndReturnFocus();
    };
    document.addEventListener("mousedown", handleMouseDown);
    document.addEventListener("keydown", handleKeyDown);
    return () => {
      document.removeEventListener("mousedown", handleMouseDown);
      document.removeEventListener("keydown", handleKeyDown);
    };
  });

  const handleToggle = (value) => {
    setSelected(
      selectedSet.has(value) ? selected.filter((v) => v !== value) : [...selected, value],
    );
  };

  const handleSelectAll = () => {
    setSelected([...new Set([...selected, ...visibleOptions.map((o) => o.value)])]);
  };

  const handleApply = () => {
    if (isChanged) {
      onApply(selected);
    } else {
      // Uses the text as typed now: Enter can come before the debounce ends.
      // Takes from allValues so that removing another column's filter later
      // does not leave matching clients out.
      const isMatch = (value) => matchesSearch(value, search);
      if (!search.trim() || !options.some((o) => isMatch(o.value))) return;
      onApply(allValues.filter(isMatch));
    }
    closeAndReturnFocus();
  };

  // The table wrapper scrolls sideways and would cut the list off, so the list
  // is placed on the page body instead.
  return createPortal(
    <div
      ref={popoverRef}
      className="client-filter-popover"
      style={{ width: POPOVER_WIDTH }}
      role="dialog"
      aria-label={`Filter ${label}`}
    >
      <div className="client-filter-head">
        <span className="client-filter-title">{label}</span>
        <button
          type="button"
          className="client-filter-close"
          aria-label="Close filter"
          onClick={closeAndReturnFocus}
        >
          ×
        </button>
      </div>

      <input
        ref={searchRef}
        type="search"
        className="client-filter-search"
        placeholder="Search values..."
        aria-label={`Search ${label} values`}
        value={search}
        onChange={(e) => setSearch(e.target.value)}
        onKeyDown={(e) => {
          if (e.key === "Enter") handleApply();
        }}
      />

      <div className="client-filter-actions">
        <span>{selected.length === 0 ? "None selected" : `${selected.length} selected`}</span>
        <span className="client-filter-links">
          <button
            type="button"
            className="client-filter-link"
            disabled={visibleOptions.length === 0}
            onClick={handleSelectAll}
          >
            Select all
          </button>
          <button
            type="button"
            className="client-filter-link"
            disabled={selected.length === 0}
            onClick={() => setSelected([])}
          >
            Clear
          </button>
        </span>
      </div>

      <div className="client-filter-options">
        {visibleOptions.length === 0 && (
          <p className="client-filter-none">No matching values</p>
        )}
        {visibleOptions.map(({ value, count }) => (
          <label key={value} className="client-filter-option">
            <input
              type="checkbox"
              checked={selectedSet.has(value)}
              onChange={() => handleToggle(value)}
            />
            <span className="client-filter-value" title={filterValueLabel(value)}>
              {filterValueLabel(value)}
            </span>
            <span className="client-filter-count">{count}</span>
          </label>
        ))}
      </div>

      <button
        type="button"
        className="client-filter-apply"
        disabled={!canApply}
        onClick={handleApply}
      >
        {applyLabel}
      </button>
    </div>,
    document.body,
  );
}

export default ColumnFilterPopover;
