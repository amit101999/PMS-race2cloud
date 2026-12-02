import React, { useState, useEffect, useMemo, useRef } from "react";
import MainLayout from "../../layouts/MainLayout";
import { Pagination } from "../../components/common/CommonComponents";
import { BASE_URL } from "../../constant";
import SecurityBulkUpdate from "./SecurityBulkUpdate";
import "../SplitPage/SplitPage.css";
import "./ClientPage.css";
import "../TempTransactionUpload/tokens.css";
import "../TempTransactionUpload/TempTransaction.css";
import "../TempTransactionUpload/custody/CustodyMatch.css";
import "../../styles/ops-pages.css";

const PAGE_SIZE = 10;

const COLUMNS = [
  { key: "securityName", label: "Security Name", className: "wrap" },
  { key: "isin", label: "ISIN" },
  { key: "securityCode", label: "Security Code" },
  { key: "assetClass", label: "Asset Class" },
  { key: "fundSector", label: "Fund Sector" },
];

// Same limit as the Asset Class and Fund Sector columns in the database.
const CLASSIFICATION_MAX = 100;

function displayValue(val) {
  if (val === null || val === undefined || val === "") return "–";
  return String(val);
}

/* Case-insensitive match on Security Name, ISIN or Security Code. */
function filterSecurities(securities, search) {
  const q = search.trim().toLowerCase();
  if (!q) return securities;
  return securities.filter((s) => {
    const name = String(s.securityName ?? "").toLowerCase();
    const isin = String(s.isin ?? "").toLowerCase();
    const code = String(s.securityCode ?? "").toLowerCase();
    return name.includes(q) || isin.includes(q) || code.includes(q);
  });
}

/* Distinct values already saved in one column, offered while typing. */
function savedValues(securities, key) {
  return [...new Set(securities.map((s) => s[key]).filter(Boolean))].sort();
}

/* Card under the table: pick one security, set its Asset Class and Fund Sector. */
function ClassificationCard({ securities, onSaved }) {
  const [search, setSearch] = useState("");
  const [selected, setSelected] = useState(null);
  const [assetClass, setAssetClass] = useState("");
  const [fundSector, setFundSector] = useState("");
  const [showDropdown, setShowDropdown] = useState(false);
  const [saving, setSaving] = useState(false);
  const [message, setMessage] = useState(null);
  const dropdownRef = useRef(null);

  useEffect(() => {
    const handler = (e) => {
      if (dropdownRef.current && !dropdownRef.current.contains(e.target)) {
        setShowDropdown(false);
      }
    };
    document.addEventListener("mousedown", handler);
    return () => document.removeEventListener("mousedown", handler);
  }, []);

  const matches = useMemo(
    () => filterSecurities(securities, search),
    [securities, search],
  );
  const suggestions = matches.slice(0, 50);

  /* Editing the search drops the picked security, so a save can never go to a
     security other than the one shown. */
  const handleSearchChange = (value) => {
    setSearch(value);
    setSelected(null);
    setAssetClass("");
    setFundSector("");
    setMessage(null);
    setShowDropdown(true);
  };

  const handleSelect = (security) => {
    setSearch(security.securityName || security.isin);
    setSelected(security);
    setAssetClass(security.assetClass);
    setFundSector(security.fundSector);
    setMessage(null);
    setShowDropdown(false);
  };

  const handleSubmit = async (e) => {
    e.preventDefault();
    setSaving(true);
    setMessage(null);
    try {
      const res = await fetch(`${BASE_URL}/security/classification`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ rowId: selected.rowId, assetClass, fundSector }),
      });
      const json = await res.json().catch(() => ({}));
      if (!res.ok) {
        setMessage({ tone: "bad", text: json.message || "Failed to update the security." });
        return;
      }

      const saved = json.data;
      onSaved(saved);
      setSelected((prev) => ({ ...prev, ...saved }));
      setAssetClass(saved.assetClass);
      setFundSector(saved.fundSector);
      setMessage({
        tone: "ok",
        text: `${selected.securityName || selected.isin} is updated.`,
      });
    } catch (err) {
      console.error("Security classification update error:", err);
      setMessage({ tone: "bad", text: "Failed to update the security. Please try again." });
    } finally {
      setSaving(false);
    }
  };

  const unchanged =
    selected &&
    assetClass.trim() === selected.assetClass &&
    fundSector.trim() === selected.fundSector;

  return (
    <div className="temp-transaction-card">
      <div className="client-details-header">
        <h3>Update Asset Class and Fund Sector</h3>
      </div>

      <form onSubmit={handleSubmit}>
        <div className="cash-filter-field" style={{ marginBottom: 14 }}>
          <label htmlFor="classification-search">Security</label>
          <div className="account-code-search" ref={dropdownRef}>
            <div className="search-input-wrapper">
              <span className="search-icon">&#128269;</span>
              <input
                id="classification-search"
                type="text"
                className="search-input"
                placeholder="Search Security Name, ISIN or Security Code..."
                value={search}
                onChange={(e) => handleSearchChange(e.target.value)}
                onFocus={() => setShowDropdown(true)}
                disabled={saving}
                autoComplete="off"
              />
              {search && !saving && (
                <button
                  type="button"
                  className="clear-icon"
                  aria-label="Clear security"
                  onClick={() => handleSearchChange("")}
                >
                  &#10005;
                </button>
              )}
            </div>

            {showDropdown && (
              <div className="search-dropdown">
                <div className="dropdown-header">Security Name / ISIN / Security Code</div>
                <div className="dropdown-options">
                  {suggestions.map((s) => (
                    <button
                      type="button"
                      key={s.rowId}
                      className="dropdown-option"
                      onClick={() => handleSelect(s)}
                    >
                      <span className="isin-opt-name">{s.securityName || "(no name)"}</span>
                      <span className="isin-opt-code">
                        {s.isin} · {displayValue(s.securityCode)}
                      </span>
                    </button>
                  ))}
                </div>
                <div className="dropdown-footer">
                  {suggestions.length} of {matches.length} matches
                </div>
              </div>
            )}
          </div>
          {selected && (
            <p className="ops-upload-hint">
              ISIN: {selected.isin} · Security Code: {displayValue(selected.securityCode)}
            </p>
          )}
        </div>

        <div className="master-form-grid">
          <div className="master-form-field">
            <label htmlFor="asset-class-input">Asset Class</label>
            <input
              id="asset-class-input"
              type="text"
              list="asset-class-values"
              maxLength={CLASSIFICATION_MAX}
              placeholder={selected ? "Enter Asset Class" : "Pick a security first"}
              value={assetClass}
              onChange={(e) => {
                setAssetClass(e.target.value);
                setMessage(null);
              }}
              disabled={!selected || saving}
            />
            <datalist id="asset-class-values">
              {savedValues(securities, "assetClass").map((v) => (
                <option key={v} value={v} />
              ))}
            </datalist>
          </div>

          <div className="master-form-field">
            <label htmlFor="fund-sector-input">Fund Sector</label>
            <input
              id="fund-sector-input"
              type="text"
              list="fund-sector-values"
              maxLength={CLASSIFICATION_MAX}
              placeholder={selected ? "Enter Fund Sector" : "Pick a security first"}
              value={fundSector}
              onChange={(e) => {
                setFundSector(e.target.value);
                setMessage(null);
              }}
              disabled={!selected || saving}
            />
            <datalist id="fund-sector-values">
              {savedValues(securities, "fundSector").map((v) => (
                <option key={v} value={v} />
              ))}
            </datalist>
          </div>
        </div>

        <div className="ops-form-actions">
          <button
            type="submit"
            className="cm-primary"
            disabled={!selected || unchanged || saving}
          >
            {saving ? "Updating..." : "Update"}
          </button>
        </div>
      </form>

      {message && (
        <div className={`cm-verdict ${message.tone}`} role="status">
          {message.text}
        </div>
      )}
    </div>
  );
}

function SecurityPage() {
  const [securities, setSecurities] = useState([]);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState("");
  const [search, setSearch] = useState("");
  const [page, setPage] = useState(1);
  const [bulkUpdateCount, setBulkUpdateCount] = useState(0);
  const [showDropdown, setShowDropdown] = useState(false);
  const dropdownRef = useRef(null);

  /* Load all securities once; the table shows all by default. */
  useEffect(() => {
    let cancelled = false;
    (async () => {
      setLoading(true);
      setError("");
      try {
        const res = await fetch(`${BASE_URL}/security/list`);
        const json = await res.json();
        if (cancelled) return;
        if (!res.ok) {
          setError(json.message || "Failed to load securities.");
          setSecurities([]);
        } else {
          setSecurities(json.data || []);
        }
      } catch (err) {
        console.error("Security list fetch error:", err);
        if (!cancelled) {
          setError("Failed to fetch securities.");
          setSecurities([]);
        }
      } finally {
        if (!cancelled) setLoading(false);
      }
    })();
    return () => {
      cancelled = true;
    };
  }, []);

  /* One search box, filters the table by Security Name, ISIN or Code. */
  const filtered = useMemo(
    () => filterSecurities(securities, search),
    [securities, search],
  );

  /* Reset to the first page whenever the filter changes. */
  useEffect(() => {
    setPage(1);
  }, [search]);

  /* Close the suggestion dropdown when clicking outside. */
  useEffect(() => {
    const handler = (e) => {
      if (dropdownRef.current && !dropdownRef.current.contains(e.target)) {
        setShowDropdown(false);
      }
    };
    document.addEventListener("mousedown", handler);
    return () => document.removeEventListener("mousedown", handler);
  }, []);

  /* Autocomplete suggestions (first 50 matches). */
  const suggestions = useMemo(() => filtered.slice(0, 50), [filtered]);

  const handleSelectSuggestion = (opt) => {
    setSearch(opt.securityName || opt.isin);
    setShowDropdown(false);
  };

  /* Show a saved Asset Class / Fund Sector in the table without reloading. */
  const handleSaved = (saved) => {
    setSecurities((prev) =>
      prev.map((s) => (s.rowId === saved.rowId ? { ...s, ...saved } : s)),
    );
  };

  const handleBulkApplied = (savedRows) => {
    const savedByRowId = new Map(savedRows.map((row) => [row.rowId, row]));
    setSecurities((prev) => prev.map((s) => ({ ...s, ...savedByRowId.get(s.rowId) })));
    setBulkUpdateCount((count) => count + 1);
  };

  const pageRows = useMemo(() => {
    const start = (page - 1) * PAGE_SIZE;
    return filtered.slice(start, start + PAGE_SIZE);
  }, [filtered, page]);

  return (
    <MainLayout title="Master · Security">
      <div className="temp-transaction-container txn-ops ops-page client-page">
        {/* Filter */}
        <div className="temp-transaction-card">
          <div className="client-filter-card">
            <div className="cash-filter-field">
              <div className="account-code-search" ref={dropdownRef}>
                <label className="search-label">Filter by Security Name or ISIN</label>
                <div className="search-input-wrapper">
                  <span className="search-icon">&#128269;</span>
                  <input
                    type="text"
                    className="search-input"
                    placeholder="Search Security Name or ISIN..."
                    value={search}
                    onChange={(e) => {
                      setSearch(e.target.value);
                      setShowDropdown(true);
                    }}
                    onFocus={() => setShowDropdown(true)}
                  />
                  {search && (
                    <span className="clear-icon" onClick={() => setSearch("")}>
                      &#10005;
                    </span>
                  )}
                </div>

                {showDropdown && suggestions.length > 0 && (
                  <div className="search-dropdown">
                    <div className="dropdown-header">Security Name / ISIN</div>
                    <div className="dropdown-options">
                      {suggestions.map((opt) => (
                        <div
                          key={opt.isin}
                          className="dropdown-option"
                          onClick={() => handleSelectSuggestion(opt)}
                        >
                          <span className="isin-opt-name">
                            {opt.securityName || "(no name)"}
                          </span>
                          <span className="isin-opt-code">{opt.isin}</span>
                        </div>
                      ))}
                    </div>
                    <div className="dropdown-footer">
                      {suggestions.length} of {filtered.length} matches
                    </div>
                  </div>
                )}
              </div>
            </div>
          </div>
        </div>

        {/* Table */}
        {loading && <p className="cm-empty">Loading securities...</p>}
        {!loading && error && (
          <div className="cm-verdict bad">{error}</div>
        )}

        {!loading && !error && (
          <div className="client-details-section">
            <div className="temp-transaction-card">
              <div className="client-details-header">
                <h3>Securities</h3>
                <span className="count-pill">
                  Showing {filtered.length} of {securities.length}
                </span>
              </div>

              {filtered.length === 0 ? (
                <p className="cm-empty">No securities match your filter.</p>
              ) : (
                <>
                  <div className="data-table-wrap">
                    <table className="data-table">
                      <thead>
                        <tr>
                          {COLUMNS.map((c) => (
                            <th key={c.key} className={c.className}>{c.label}</th>
                          ))}
                        </tr>
                      </thead>
                      <tbody>
                        {pageRows.map((row, i) => (
                          <tr key={row.isin ?? i}>
                            {COLUMNS.map((c) => (
                              <td key={c.key} className={c.className}>{displayValue(row[c.key])}</td>
                            ))}
                          </tr>
                        ))}
                      </tbody>
                    </table>
                  </div>

                  <Pagination
                    currentPage={page}
                    pageSize={PAGE_SIZE}
                    totalRows={filtered.length}
                    onPageChange={setPage}
                  />
                </>
              )}
            </div>
          </div>
        )}

        {!loading && !error && (
          <>
            {/* A new key empties the card after a bulk update, so it cannot
                save back values it loaded before the update. */}
            <ClassificationCard
              key={bulkUpdateCount}
              securities={securities}
              onSaved={handleSaved}
            />
            <SecurityBulkUpdate securities={securities} onApplied={handleBulkApplied} />
          </>
        )}
      </div>
    </MainLayout>
  );
}

export default SecurityPage;
