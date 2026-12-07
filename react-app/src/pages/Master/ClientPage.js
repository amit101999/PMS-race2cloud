import React, { useState, useEffect, useMemo, useRef } from "react";
import MainLayout from "../../layouts/MainLayout";
import { Pagination } from "../../components/common/CommonComponents";
import { BASE_URL } from "../../constant";
import ColumnFilterPopover, {
  compareText,
  filterValueLabel,
} from "./ColumnFilterPopover";
import "../SplitPage/SplitPage.css";
import "./ClientPage.css";
import "../TempTransactionUpload/tokens.css";
import "../TempTransactionUpload/TempTransaction.css";
import "../TempTransactionUpload/custody/CustodyMatch.css";
import "../../styles/ops-pages.css";

const PAGE_SIZE = 10;

const VIRTUAL_FIELD = "WS_Account_code";
const ACTUAL_FIELD = "Actual_Code";

/* Always shown first; the user cannot remove these two. */
const LOCKED_COLUMNS = [VIRTUAL_FIELD, ACTUAL_FIELD];

/* Shown until the user picks their own columns (and after "Reset to default"). */
const DEFAULT_COLUMNS = [
  "Client_name",
  "Status",
  "Group_Name",
  "Scheme_Code",
  "Client_Status",
  "DP_Client_Id",
  "Inception_Date",
];

/* Display names that differ from the column name with spaces for underscores. */
const COLUMN_LABELS = {
  WS_Account_code: "Virtual Code",
  Client_name: "Client Name",
  DP_Client_Id: "DP Client ID",
};

const labelFor = (column) => COLUMN_LABELS[column] || column.replace(/_/g, " ");

/* Nominee table: column name and heading. */
const NOMINEE_COLUMNS = [
  ["Nominee_Name", "Name"],
  ["Nominee_Relationship", "Relationship"],
  ["Nominee_PAN", "PAN"],
  ["Nominee_Aadhar", "Aadhaar"],
  ["Nominee_Weightage", "Weightage"],
  ["Nominee_Phone", "Phone"],
  ["Nominee_Email", "Email"],
  ["Nominee_Address", "Address"],
  ["Nominee_DOB", "Date of Birth"],
  ["Nominee_Guardian", "Guardian"],
  ["Old_Account_Codes", "Old Accounts"],
];

/* The user's chosen columns are kept in this browser only. */
const COLUMNS_STORAGE_KEY = "clientMaster.columns";

function loadSavedColumns() {
  try {
    const saved = JSON.parse(localStorage.getItem(COLUMNS_STORAGE_KEY));
    if (Array.isArray(saved) && saved.every((c) => typeof c === "string")) return saved;
  } catch {
    // Storage blocked or the saved value is not valid JSON: use the default.
  }
  return DEFAULT_COLUMNS;
}

function saveColumns(columns) {
  try {
    localStorage.setItem(COLUMNS_STORAGE_KEY, JSON.stringify(columns));
  } catch {
    // Storage blocked: the choice simply lasts until the page is reloaded.
  }
}

/** RFC 4180-style CSV cell (comma-safe). */
function csvEscapeCell(value) {
  const s = value == null ? "" : String(value);
  if (/[",\r\n]/.test(s)) return `"${s.replace(/"/g, '""')}"`;
  return s;
}

function downloadCsv(filename, csvBody) {
  // The BOM makes Excel read the file as UTF-8.
  const blob = new Blob(["﻿" + csvBody], { type: "text/csv;charset=utf-8;" });
  const url = URL.createObjectURL(blob);
  const a = document.createElement("a");
  a.href = url;
  a.download = filename;
  document.body.appendChild(a);
  a.click();
  document.body.removeChild(a);
  URL.revokeObjectURL(url);
}

function displayValue(val) {
  if (val === null || val === undefined || val === "") return "–";
  return String(val);
}

/** The cell as compared by filters and sorting; a blank cell is "". */
const cellText = (row, column) => String(row[column] ?? "").trim();

/** Rows that match every column filter except the one on `exceptColumn`. */
function applyFilters(rows, filters, exceptColumn) {
  const active = Object.entries(filters)
    .filter(([column]) => column !== exceptColumn)
    .map(([column, values]) => [column, new Set(values)]);
  if (active.length === 0) return rows;
  return rows.filter((row) =>
    active.every(([column, values]) => values.has(cellText(row, column))),
  );
}

/** A copy of the rows in order; blank cells are last in both directions. */
function sortRows(rows, column, direction) {
  return [...rows].sort((rowA, rowB) => {
    const a = cellText(rowA, column);
    const b = cellText(rowB, column);
    if (a === "" || b === "") return (a === "" ? 1 : 0) - (b === "" ? 1 : 0);
    return direction === "asc" ? compareText(a, b) : compareText(b, a);
  });
}

function FilterGlyph({ filled }) {
  return (
    <svg width="14" height="14" viewBox="0 0 16 16" aria-hidden="true">
      <path
        d="M2 3h12l-4.5 5.5V13l-3 1.5v-6z"
        fill={filled ? "currentColor" : "none"}
        stroke="currentColor"
        strokeWidth="1.4"
        strokeLinejoin="round"
      />
    </svg>
  );
}

function NomineesCard({ client, onClose }) {
  const [nominees, setNominees] = useState(null);
  const [error, setError] = useState("");
  const cardRef = useRef(null);
  const accountCode = client[VIRTUAL_FIELD];

  useEffect(() => {
    let cancelled = false;
    setNominees(null);
    setError("");
    (async () => {
      try {
        const res = await fetch(
          `${BASE_URL}/client/nominees?accountCode=${encodeURIComponent(accountCode)}`,
        );
        const json = await res.json();
        if (cancelled) return;
        if (res.ok) setNominees(json.data || []);
        else setError(json.message || "Failed to load nominees.");
      } catch (err) {
        console.error("Client nominees fetch error:", err);
        if (!cancelled) setError("Failed to fetch nominees.");
      }
    })();
    return () => {
      cancelled = true;
    };
  }, [accountCode]);

  useEffect(() => {
    cardRef.current?.scrollIntoView({ behavior: "smooth", block: "nearest" });
  }, [nominees, error]);

  return (
    <div className="temp-transaction-card" ref={cardRef}>
      <div className="client-details-header">
        <h3>
          Nominees – {displayValue(client.Client_name)} ({accountCode})
        </h3>
        <button type="button" className="cm-secondary" onClick={onClose}>
          Close
        </button>
      </div>
      {error && <div className="cm-verdict bad">{error}</div>}
      {!error && nominees === null && <p className="cm-empty">Loading nominees...</p>}
      {!error && nominees?.length === 0 && (
        <p className="cm-empty">No nominees for this client.</p>
      )}
      {!error && nominees?.length > 0 && (
        <div className="data-table-wrap">
          <table className="data-table">
            <thead>
              <tr>
                {NOMINEE_COLUMNS.map(([column, label]) => (
                  <th key={column}>{label}</th>
                ))}
              </tr>
            </thead>
            <tbody>
              {nominees.map((nominee) => (
                <tr key={nominee.ROWID}>
                  {NOMINEE_COLUMNS.map(([column]) => (
                    <td key={column}>{displayValue(nominee[column])}</td>
                  ))}
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </div>
  );
}

function ClientPage() {
  const [clients, setClients] = useState([]);
  const [tableColumns, setTableColumns] = useState([]);
  const [chosenColumns, setChosenColumns] = useState(loadSavedColumns);
  const [showColumnPicker, setShowColumnPicker] = useState(false);
  const [columnSearch, setColumnSearch] = useState("");
  const columnSearchRef = useRef(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState("");
  const [filters, setFilters] = useState({});
  const [openFilter, setOpenFilter] = useState(null);
  const [sortColumn, setSortColumn] = useState("");
  const [sortDirection, setSortDirection] = useState(null);
  const [page, setPage] = useState(1);
  const [nomineeClient, setNomineeClient] = useState(null);

  /* Load every client once; the table shows all by default. */
  useEffect(() => {
    let cancelled = false;
    (async () => {
      setLoading(true);
      setError("");
      try {
        const res = await fetch(`${BASE_URL}/client/list`);
        const json = await res.json();
        if (cancelled) return;
        if (!res.ok) {
          setError(json.message || "Failed to load clients.");
          setClients([]);
        } else {
          setClients(json.data || []);
          setTableColumns(json.columns || []);
        }
      } catch (err) {
        console.error("Client list fetch error:", err);
        if (!cancelled) {
          setError("Failed to fetch clients.");
          setClients([]);
        }
      } finally {
        if (!cancelled) setLoading(false);
      }
    })();
    return () => {
      cancelled = true;
    };
  }, []);

  const filtered = useMemo(
    () => applyFilters(clients, filters),
    [clients, filters],
  );

  const sortedRows = useMemo(() => {
    if (!sortColumn || !sortDirection) return filtered;
    return sortRows(filtered, sortColumn, sortDirection);
  }, [filtered, sortColumn, sortDirection]);

  useEffect(() => {
    setPage(1);
  }, [filters, sortColumn, sortDirection]);

  /*
   * Values for the open filter list: those left by the other columns' filters.
   * Ticked values always stay listed so they can be unticked.
   */
  const openColumn = openFilter?.column;
  const filterOptions = useMemo(() => {
    if (!openColumn) return [];
    const counts = new Map();
    for (const row of applyFilters(clients, filters, openColumn)) {
      const value = cellText(row, openColumn);
      counts.set(value, (counts.get(value) || 0) + 1);
    }
    for (const value of filters[openColumn] || []) {
      if (!counts.has(value)) counts.set(value, 0);
    }
    return [...counts]
      .map(([value, count]) => ({ value, count }))
      .sort((a, b) => {
        if (a.value === "") return 1;
        if (b.value === "") return -1;
        return compareText(a.value, b.value);
      });
  }, [clients, filters, openColumn]);

  const allColumnValues = useMemo(() => {
    if (!openColumn) return [];
    return [...new Set(clients.map((row) => cellText(row, openColumn)))];
  }, [clients, openColumn]);

  const handleFilterChange = (column, values) => {
    setFilters((current) => {
      const next = { ...current };
      if (values.length > 0) next[column] = values;
      else delete next[column];
      return next;
    });
  };

  const handleSortClick = (direction) => {
    setSortDirection((current) => (current === direction ? null : direction));
  };

  const clearFilters = () => {
    setFilters({});
    setOpenFilter(null);
  };

  /*
   * Locked columns first, then the user's choice in their order. A saved column
   * that no longer exists in the table is skipped.
   */
  const shownColumns = useMemo(() => {
    const available = new Set(tableColumns);
    const chosen = chosenColumns.filter(
      (c) => !LOCKED_COLUMNS.includes(c) && available.has(c),
    );
    return [...LOCKED_COLUMNS, ...chosen];
  }, [tableColumns, chosenColumns]);

  const addableColumns = useMemo(
    () =>
      tableColumns
        .filter((c) => !shownColumns.includes(c))
        .sort((a, b) => compareText(labelFor(a), labelFor(b))),
    [tableColumns, shownColumns],
  );

  const columnQuery = columnSearch.trim().toLowerCase();
  const matchingColumns = addableColumns.filter((c) =>
    labelFor(c).toLowerCase().includes(columnQuery),
  );

  const updateChosenColumns = (next) => {
    setChosenColumns(next);
    saveColumns(next);

    // A column that is no longer on screen must not keep filtering or sorting.
    const isShown = (column) => LOCKED_COLUMNS.includes(column) || next.includes(column);
    setFilters((current) =>
      Object.fromEntries(Object.entries(current).filter(([column]) => isShown(column))),
    );
    if (!isShown(sortColumn)) {
      setSortColumn("");
      setSortDirection(null);
    }
    setOpenFilter(null);
  };

  const handleAddColumn = (column) => {
    updateChosenColumns([...shownColumns.slice(LOCKED_COLUMNS.length), column]);
    // The clicked button disappears, so the cursor goes back to the search box.
    columnSearchRef.current?.focus({ preventScroll: true });
  };

  const handleRemoveColumn = (column) => {
    updateChosenColumns(
      shownColumns.slice(LOCKED_COLUMNS.length).filter((c) => c !== column),
    );
  };

  /* Exports every client matching the filters, in the order and with the columns on screen. */
  const handleExport = () => {
    const header = shownColumns.map((c) => csvEscapeCell(labelFor(c))).join(",");
    const lines = sortedRows.map((row) =>
      shownColumns.map((c) => csvEscapeCell(row[c])).join(","),
    );
    const today = new Date().toISOString().slice(0, 10);
    downloadCsv(`Client_master_${today}.csv`, [header, ...lines].join("\r\n"));
  };

  const pageRows = useMemo(() => {
    const start = (page - 1) * PAGE_SIZE;
    return sortedRows.slice(start, start + PAGE_SIZE);
  }, [sortedRows, page]);

  const filteredColumns = shownColumns.filter((c) => filters[c]);

  return (
    <MainLayout title="Master · Client">
      <div className="temp-transaction-container txn-ops ops-page client-page">
        {/* Table */}
        {loading && <p className="cm-empty">Loading clients...</p>}
        {!loading && error && (
          <div className="cm-verdict bad">{error}</div>
        )}

        {!loading && !error && (
          <div className="client-details-section">
            <div className="temp-transaction-card">
              <div className="client-details-header">
                <h3>Clients</h3>
                <div className="client-header-actions">
                  <span className="count-pill">
                    Showing {filtered.length} of {clients.length}
                  </span>
                </div>
              </div>

              <div className="client-sort-toolbar">
                <label className="client-sort-label" htmlFor="client-sort-column">
                  Sort by
                </label>
                <select
                  id="client-sort-column"
                  className="client-sort-select"
                  value={sortColumn}
                  onChange={(e) => {
                    setSortColumn(e.target.value);
                    if (!e.target.value) setSortDirection(null);
                  }}
                >
                  <option value="">Choose column</option>
                  {shownColumns.map((c) => (
                    <option key={c} value={c}>
                      {labelFor(c)}
                    </option>
                  ))}
                </select>
                <button
                  type="button"
                  className={`client-sort-btn${sortDirection === "asc" ? " active" : ""}`}
                  aria-label="Sort A to Z"
                  aria-pressed={sortDirection === "asc"}
                  disabled={!sortColumn}
                  onClick={() => handleSortClick("asc")}
                >
                  A→Z
                </button>
                <button
                  type="button"
                  className={`client-sort-btn${sortDirection === "desc" ? " active" : ""}`}
                  aria-label="Sort Z to A"
                  aria-pressed={sortDirection === "desc"}
                  disabled={!sortColumn}
                  onClick={() => handleSortClick("desc")}
                >
                  Z→A
                </button>

                <button
                  type="button"
                  className="cm-secondary client-view-columns-btn"
                  aria-expanded={showColumnPicker}
                  onClick={() => {
                    setShowColumnPicker((open) => !open);
                    setColumnSearch("");
                  }}
                >
                  View Columns ({shownColumns.length})
                  <span
                    className={`client-view-columns-arrow${showColumnPicker ? " open" : ""}`}
                    aria-hidden="true"
                  >
                    ▾
                  </span>
                </button>
              </div>

              {showColumnPicker && (
                <div className="client-column-picker">
                  <div className="client-column-head">
                    <span className="client-column-title">
                      Columns on screen ({shownColumns.length})
                    </span>
                    <span className="client-column-head-actions">
                      <button
                        type="button"
                        className="client-filter-link"
                        onClick={() => updateChosenColumns(DEFAULT_COLUMNS)}
                      >
                        Reset to default
                      </button>
                      <button
                        type="button"
                        className="client-sort-btn client-column-close"
                        onClick={() => {
                          setShowColumnPicker(false);
                          setColumnSearch("");
                        }}
                      >
                        Close
                      </button>
                    </span>
                  </div>
                  <div className="client-column-chips">
                    {shownColumns.map((c) =>
                      LOCKED_COLUMNS.includes(c) ? (
                        <span key={c} className="client-column-chip locked" title="Always shown">
                          {labelFor(c)}
                          <span className="client-column-lock">Fixed</span>
                        </span>
                      ) : (
                        <span key={c} className="client-column-chip">
                          {labelFor(c)}
                          <button
                            type="button"
                            className="client-column-remove"
                            title={`Remove ${labelFor(c)}`}
                            aria-label={`Remove ${labelFor(c)}`}
                            onClick={() => handleRemoveColumn(c)}
                          >
                            ×
                          </button>
                        </span>
                      ),
                    )}
                  </div>

                  <div className="client-column-head client-column-add-head">
                    <span className="client-column-title">
                      Add a column ({addableColumns.length} available)
                    </span>
                    <input
                      ref={columnSearchRef}
                      type="search"
                      className="client-filter-search client-column-search"
                      placeholder="Search columns..."
                      aria-label="Search columns to add"
                      value={columnSearch}
                      onChange={(e) => setColumnSearch(e.target.value)}
                    />
                  </div>
                  <div className="client-column-list">
                    {matchingColumns.length === 0 && (
                      <p className="client-filter-none client-column-none">
                        {addableColumns.length === 0
                          ? "All columns are on screen."
                          : "No column matches your search."}
                      </p>
                    )}
                    {matchingColumns.map((c) => (
                      <button
                        key={c}
                        type="button"
                        className="client-column-option"
                        title={`Add ${labelFor(c)}`}
                        onClick={() => handleAddColumn(c)}
                      >
                        <span className="client-column-plus" aria-hidden="true">
                          +
                        </span>
                        <span className="client-filter-value">{labelFor(c)}</span>
                      </button>
                    ))}
                  </div>
                </div>
              )}

              {filteredColumns.length > 0 && (
                <div className="client-filter-chips">
                  <span className="client-sort-label">Filters</span>
                  {filteredColumns.map((c) => (
                    <span key={c} className="client-column-chip">
                      {labelFor(c)}:{" "}
                      {filters[c].length === 1
                        ? filterValueLabel(filters[c][0])
                        : `${filters[c].length} selected`}
                      <button
                        type="button"
                        className="client-column-remove"
                        aria-label={`Remove ${labelFor(c)} filter`}
                        onClick={() => handleFilterChange(c, [])}
                      >
                        ×
                      </button>
                    </span>
                  ))}
                  <button type="button" className="client-filter-link" onClick={clearFilters}>
                    Clear all
                  </button>
                </div>
              )}

              <div className="data-table-wrap">
                <table className="data-table">
                  <thead>
                    <tr>
                      {shownColumns.map((c) => {
                        const isFiltered = Boolean(filters[c]);
                        const isSorted = sortDirection && sortColumn === c;
                        const sortLabel = sortDirection === "asc" ? "ascending" : "descending";
                        return (
                          <th key={c} aria-sort={isSorted ? sortLabel : undefined}>
                            <div className="client-filter-th">
                              {labelFor(c)}
                              <button
                                type="button"
                                className={`client-filter-icon${isFiltered ? " active" : ""}`}
                                title={`Filter ${labelFor(c)}`}
                                aria-label={`Filter ${labelFor(c)}`}
                                aria-haspopup="dialog"
                                aria-expanded={openColumn === c}
                                onClick={(e) =>
                                  setOpenFilter(
                                    openColumn === c
                                      ? null
                                      : { column: c, anchor: e.currentTarget },
                                  )
                                }
                              >
                                <FilterGlyph filled={isFiltered} />
                              </button>
                            </div>
                          </th>
                        );
                      })}
                      <th>Nominees</th>
                    </tr>
                  </thead>
                  <tbody>
                    {pageRows.length === 0 && (
                      <tr>
                        <td colSpan={shownColumns.length + 1}>
                          {clients.length === 0 ? (
                            "No clients found."
                          ) : (
                            <>
                              No clients match your filters.{" "}
                              <button
                                type="button"
                                className="client-filter-link"
                                onClick={clearFilters}
                              >
                                Clear all
                              </button>
                            </>
                          )}
                        </td>
                      </tr>
                    )}
                    {pageRows.map((row, i) => (
                      <tr key={row.ROWID ?? i}>
                        {shownColumns.map((c) => (
                          <td key={c}>{displayValue(row[c])}</td>
                        ))}
                        <td>
                          <button
                            type="button"
                            className="cm-secondary"
                            disabled={!row[VIRTUAL_FIELD]}
                            onClick={() => setNomineeClient(row)}
                          >
                            View
                          </button>
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>

              {filtered.length > 0 && (
                <div className="client-table-footer">
                  <Pagination
                    currentPage={page}
                    pageSize={PAGE_SIZE}
                    totalRows={filtered.length}
                    onPageChange={setPage}
                  />
                  <button type="button" className="cm-primary" onClick={handleExport}>
                    Export
                  </button>
                </div>
              )}
            </div>
          </div>
        )}

        {openFilter && (
          <ColumnFilterPopover
            key={openColumn}
            label={labelFor(openColumn)}
            options={filterOptions}
            allValues={allColumnValues}
            applied={filters[openColumn] || []}
            anchor={openFilter.anchor}
            onApply={(values) => handleFilterChange(openColumn, values)}
            onClose={() => setOpenFilter(null)}
          />
        )}

        {nomineeClient && (
          <NomineesCard client={nomineeClient} onClose={() => setNomineeClient(null)} />
        )}
      </div>
    </MainLayout>
  );
}

export default ClientPage;
