import React, { useState, useEffect, useRef, useMemo } from "react";
import MainLayout from "../../layouts/MainLayout";
import DownloadButton from "../../components/common/DownloadButton";
import PreviousFiles from "../HoldingComparison/holdingComparison/PreviousFiles";
import CaFileUploadTab, { CaModuleTabs } from "../CustodianUploadPage/CaFileUploadTab";
import { CA_FILL_NOTE, useCaNavState } from "../CustodianUploadPage/caFill";
import SplitReconcilePanel from "../SplitPage/SplitReconcilePanel";
import "./BonusPage.css";
import "../TempTransactionUpload/tokens.css";
import "../TempTransactionUpload/TempTransaction.css";
import "../TempTransactionUpload/custody/CustodyMatch.css";
import "../../styles/ops-pages.css";
import { BASE_URL } from "../../constant";
import { useJobNotifications } from "../../notifications/JobNotificationContext";

const numberFormat = new Intl.NumberFormat(undefined, { maximumFractionDigits: 4 });

/** Bonus_Record account Status as shown in the preview. Blank = not yet sent (or applied before statuses existed). */
const STATUS_LABEL = { RECEIVABLE: "Receivable", RECEIVED: "Received" };
const statusLabel = (status) => STATUS_LABEL[status] || "—";

/** GET a bonus endpoint, throwing the server's message on failure (PreviousFiles shows it). */
const getBonusJson = async (path) => {
  const res = await fetch(`${BASE_URL}/bonus/${path}`);
  const body = await res.json().catch(() => ({}));
  if (!res.ok || !body.success) throw new Error(body.message || `Request failed (${res.status}).`);
  return body;
};
// Module-level so PreviousFiles does not reload on every render.
const loadEntitlementHistory = () => getBonusJson("history?stage=entitlement");
const loadBenefitHistory = () => getBonusJson("history?stage=benefit");
const getHistoryDownloadUrl = (key) => getBonusJson(`history/download?key=${encodeURIComponent(key)}`);

/** Maps GET /bonus/apply-progress → the notification system's vocabulary. */
function parseBonusStatus(d) {
  const s = String(d?.status ?? "").toUpperCase();
  if (s === "COMPLETED") {
    return { status: "completed", message: "The bonus has been applied to all affected accounts." };
  }
  if (s === "COMPLETED_WITH_ERRORS") {
    return {
      status: "completed",
      message: "The bonus was applied, but a few accounts could not be updated.",
    };
  }
  if (s === "ERROR") {
    return { status: "failed", message: "The bonus could not be completed. Please try again." };
  }
  return { status: "in_progress", message: null };
}

function BonusPage() {
  /* ===========================
     FORM STATE
     =========================== */
  const [isin, setIsin] = useState("");
  const [securityCode, setSecurityCode] = useState("");
  const [securityName, setSecurityName] = useState("");
  const [ratio1, setRatio1] = useState("");
  const [ratio2, setRatio2] = useState("");
  const [recordDate, setRecordDate] = useState("");
  const [effectiveDate, setEffectiveDate] = useState("");
  /* Manual = this page as it has always been; file = the list from the custodian file. */
  const [tab, setTab] = useState("manual");
  const [filledFromFile, setFilledFromFile] = useState(false);

  // yyyy-mm-dd strings compare correctly as text.
  const datesOutOfOrder = Boolean(recordDate && effectiveDate && effectiveDate < recordDate);

  const [securities, setSecurities] = useState([]);
  const [searchQuery, setSearchQuery] = useState("");
  const [showDropdown, setShowDropdown] = useState(false);

  const [loading, setLoading] = useState(false);
  const [error, setError] = useState(null);
  const [applying, setApplying] = useState(false);
  const [applySuccess, setApplySuccess] = useState(false);
  const [success, setSuccess] = useState(false);
  const [applyJobName, setApplyJobName] = useState(null);
  const [applyStatus, setApplyStatus] = useState(null);

  /*
   * A security picked on Custodian Upload. The form is filled in and left for
   * the operator to check: nothing is fetched or applied on their behalf.
   */
  const carried = useCaNavState();
  useEffect(() => {
    if (!carried) return;
    if (carried.tab) setTab(carried.tab);
    const fill = carried.caFill;
    if (!fill) return;
    setIsin(fill.isin);
    setSearchQuery(fill.isin);
    setSecurityName(fill.securityName);
    // On this page ratio1 is the bonus shares and ratio2 the shares already held.
    setRatio1(fill.investorGets);
    setRatio2(fill.forEvery);
    setRecordDate(fill.recordDate);
    setEffectiveDate(fill.effectiveDate);
    setFilledFromFile(true);
  }, [carried]);

  // The custodian file carries no security code, so take it from the securities list.
  useEffect(() => {
    if (!isin || securityCode) return;
    const match = securities.find((s) => s.isin === isin);
    if (match) setSecurityCode(match.securityCode || "");
  }, [isin, securityCode, securities]);

  const [previewData, setPreviewData] = useState([]);
  const [step, setStep] = useState("form");
  // Custodian reconciliation stage of the previewed bonus: NEW | RECEIVABLE | RECEIVED.
  const [stage, setStage] = useState("NEW");
  const [historyToken, setHistoryToken] = useState(0);
  /** Actual codes whose virtual-scheme rows are expanded in the preview table. */
  const [expandedActuals, setExpandedActuals] = useState(() => new Set());

  const [exportDownloadUrl, setExportDownloadUrl] = useState("");
  const [exportError, setExportError] = useState("");
  const [exportLoading, setExportLoading] = useState(false);

  /* ===========================
     GROUP BY ACTUAL CODE + PAGINATION
     =========================== */
  const PAGE_SIZE = 10;
  const [page, setPage] = useState(1);

  const previewGroups = useMemo(() => {
    const map = new Map();
    for (const row of previewData) {
      const actualKey = String(row.actualCode ?? "").trim() || "—";
      let group = map.get(actualKey);
      if (!group) {
        group = {
          actualCode: actualKey,
          isin: row.isin || "",
          virtuals: [],
          currentHolding: 0,
          bonusShares: 0,
          newHolding: 0,
          delta: 0,
          statuses: new Set(),
          receivedDate: "",
        };
        map.set(actualKey, group);
      }
      group.virtuals.push(row);
      group.statuses.add(statusLabel(row.status));
      if (row.receivedDate && row.receivedDate > group.receivedDate) group.receivedDate = row.receivedDate;
      group.currentHolding += Number(row.currentHolding) || 0;
      group.bonusShares += Number(row.bonusShares) || 0;
      group.newHolding += Number(row.newHolding) || 0;
      group.delta += Number(row.delta) || 0;
      if (!group.isin && row.isin) group.isin = row.isin;
    }
    return [...map.values()];
  }, [previewData]);

  useEffect(() => {
    setPage(1);
    setExpandedActuals(new Set());
  }, [previewData]);

  const totalPages = Math.ceil(previewGroups.length / PAGE_SIZE) || 1;
  const paginatedGroups = previewGroups.slice(
    (page - 1) * PAGE_SIZE,
    page * PAGE_SIZE,
  );

  const toggleActualExpand = (actualCode) => {
    setExpandedActuals((prev) => {
      const next = new Set(prev);
      if (next.has(actualCode)) next.delete(actualCode);
      else next.add(actualCode);
      return next;
    });
  };

  const dropdownRef = useRef(null);

  const { trackJob, reportJob } = useJobNotifications();

  /* ===========================
     FETCH SECURITIES
     =========================== */
     useEffect(() => {
      let cancelled = false;
      (async () => {
        try {
          const res = await fetch(`${BASE_URL}/bonus/getAllSecuritiesList`);
          if (!res.ok) throw new Error(`HTTP ${res.status}`);
          const data = await res.json();
          if (!cancelled && data.success) setSecurities(data.data);
        } catch (err) {
          if (!cancelled) setError(err.message || "Failed to load securities");
          setSecurities([]);
        }
      })();
      return () => { cancelled = true; };
    }, []);

  /* ===========================
     DROPDOWN CLOSE
     =========================== */
  useEffect(() => {
    const handler = (e) => {
      if (dropdownRef.current && !dropdownRef.current.contains(e.target)) {
        setShowDropdown(false);
      }
    };
    document.addEventListener("mousedown", handler);
    return () => document.removeEventListener("mousedown", handler);
  }, []);

  /* ===========================
     POLL BONUS APPLY JOB STATUS
     =========================== */
  useEffect(() => {
    if (!applyJobName || !applying) return;

    const terminalStatuses = ["COMPLETED", "FAILED", "ERROR"];
    if (terminalStatuses.includes(applyStatus)) return;

    const interval = setInterval(async () => {
      try {
        const res = await fetch(
          `${BASE_URL}/bonus/apply-status?jobName=${encodeURIComponent(applyJobName)}`,
          { credentials: "include" }
        );
        const data = await res.json();

        if (!data.success) return;

        setApplyStatus(data.status);

        if (data.status === "COMPLETED") {
          clearInterval(interval);
          setApplySuccess(true);

          // Keep the form and reload the preview, as after Send as Receivable:
          // the job has marked the accounts Received, so the table shows them.
          setTimeout(() => {
            setApplying(false);
            setApplySuccess(false);
            setApplyJobName(null);
            setApplyStatus(null);
            setSuccess(true);
            fetchPreview();
          }, 800);
        } else if (data.status === "FAILED" || data.status === "ERROR") {
          clearInterval(interval);
          setError("Bonus application failed. Please try again.");
          setApplying(false);
          setApplyJobName(null);
          setApplyStatus(null);
        }
      } catch {
        // ignore polling errors
      }
    }, 10000);

    return () => clearInterval(interval);
    // fetchPreview is left out on purpose: it is a new function every render, so
    // listing it would restart this poll each time. The form it reads does not
    // change while a bonus is being applied.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [applyJobName, applying, applyStatus]);

  const q = searchQuery.toLowerCase();
  const filteredSecurities = securities.filter(
    (s) =>
      String(s?.isin ?? "").toLowerCase().includes(q) ||
      String(s?.securityCode ?? "").toLowerCase().includes(q) ||
      String(s?.securityName ?? "").toLowerCase().includes(q),
  );

  const handleSelectISIN = (sec) => {
    setIsin(sec.isin);
    setSearchQuery(sec.isin);
    setSecurityCode(sec.securityCode);
    setSecurityName(sec.securityName);
    setShowDropdown(false);
  };

  /* ===========================
     PREVIEW BONUS (FIFO)
     =========================== */
  const fetchPreview = async () => {
    setLoading(true);
    setError(null);

    const res = await fetch(`${BASE_URL}/bonus/preview`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        isin,
        ratio1: Number(ratio1),
        ratio2: Number(ratio2),
        recordDate, // holdings are counted as on this date
      }),
    });

    const data = await res.json();

    if (data.success) {
      setPreviewData(data.data || []);
      setStage(data.stage || "NEW");
      setStep("preview");
    } else {
      setError(data.message);
    }

    setLoading(false);
  };
  /* ===========================
     CONFIRM & APPLY (stage 2 of the custodian reconciliation)
     =========================== */
  const applyBonus = () => submitBonus("apply");

  // Temporary: applies the bonus without the custodian files.
  const applyBonusBypass = () => {
    const ok = window.confirm(
      "This skips the custodian file checks (Ex-Entitlement and Corporate Benefit Collection) " +
        "and applies the bonus to every account in the preview. Apply anyway?",
    );
    if (ok) submitBonus("apply-bypass");
  };

  const submitBonus = async (endpoint) => {
    if (datesOutOfOrder) {
      setError("Effective Date cannot be before the Record Date.");
      return;
    }
    setApplying(true);
    setError(null);
    setApplyStatus("SUBMITTING");

    try {
      const res = await fetch(`${BASE_URL}/bonus/${endpoint}`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          isin,
          ratio1: Number(ratio1),
          ratio2: Number(ratio2),
          recordDate,
          effectiveDate,
          securityCode,
          securityName,
        }),
      });

      const data = await res.json();

      if (!data.success) {
        setError(data.message || "Failed to apply bonus");
        setApplying(false);
        setApplyStatus(null);
        return;
      }

      setApplyJobName(data.jobName);
      setApplyStatus(data.status);

      // Bell notification: "in progress" until the background
      // holdings rebuild has actually finished.
      const bonusLabel = `Stock bonus — ${isin || securityCode || "security"}`;
      if (data.alreadyRunning) {
        reportJob({
          id: `bonus-already-${Date.now()}`,
          label: bonusLabel,
          status: "completed",
          message: "A bonus for this security and date is already being applied.",
        });
      } else if (data.catalystJobName) {
        trackJob({
          id: data.catalystJobName,
          label: bonusLabel,
          message: "Your bonus task has been submitted.",
          statusUrl: `${BASE_URL}/bonus/apply-progress?key=${encodeURIComponent(data.catalystJobName)}`,
          parseStatus: parseBonusStatus,
          timeoutMs: 45 * 60 * 1000,
        });
      }
    } catch (err) {
      setError("Something went wrong");
      setApplying(false);
      setApplyStatus(null);
    }
  };

  const downloadBonusExport = () => {
    if (!isin || !ratio1 || !ratio2 || !recordDate) return;

    const url =
      `${BASE_URL}/export/bonus-preview` +
      `?isin=${encodeURIComponent(isin)}` +
      `&ratio1=${encodeURIComponent(ratio1)}` +
      `&ratio2=${encodeURIComponent(ratio2)}` +
      `&recordDate=${encodeURIComponent(recordDate)}`;

    window.open(url, "_blank");
  };

  return (
    <MainLayout title="Stock Bonus">
      <div className="temp-transaction-container txn-ops ops-page">
      <CaModuleTabs tab={tab} onChange={setTab} />
      {tab === "file" ? <CaFileUploadTab caType="bonus" /> : null}
      {tab === "manual" && (
      <>
      <div className="temp-transaction-card">

        <div aria-live="polite">
          {success && (
            <div className="cm-verdict ok">Bonus applied successfully.</div>
          )}
          {error && <div className="cm-verdict bad">{error}</div>}
          {filledFromFile && <div className="cm-verdict warn">{CA_FILL_NOTE}</div>}
        </div>

        <div className="bonus-card">
          {/* ISIN SEARCH */}
          <div className="account-code-search" ref={dropdownRef}>
            <label className="search-label" htmlFor="bonus-isin">ISIN</label>
            <div className="search-input-wrapper">
              <span className="search-icon" aria-hidden="true">🔍</span>
              <input
                id="bonus-isin"
                name="isin"
                type="text"
                className="search-input"
                placeholder="Search ISIN, code or name…"
                autoComplete="off"
                spellCheck={false}
                value={searchQuery}
                onChange={(e) => {
                  setSearchQuery(e.target.value);
                  setShowDropdown(true);
                }}
              />
              {searchQuery && (
                <button
                  type="button"
                  className="clear-icon"
                  aria-label="Clear ISIN"
                  onClick={() => {
                    setSearchQuery("");
                    setIsin("");
                    setSecurityCode("");
                    setSecurityName("");
                  }}
                >
                  ✕
                </button>
              )}
            </div>

            {showDropdown && filteredSecurities.length > 0 && (
              <div className="search-dropdown">
                <div className="dropdown-header">Search ISIN</div>
                <div className="dropdown-options">
                  {filteredSecurities.map((sec, idx) => (
                    <button
                      type="button"
                      key={`${sec.isin || "no-isin"}-${idx}`}
                      className="dropdown-option"
                      onClick={() => handleSelectISIN(sec)}
                    >
                      <strong translate="no">{sec.isin}</strong>
                      <div className="ops-option-sub">
                        {sec.securityCode} – {sec.securityName}
                      </div>
                    </button>
                  ))}
                </div>
                <div className="dropdown-footer">
                  {filteredSecurities.length} of {securities.length} ISINs
                </div>
              </div>
            )}
          </div>

          <div className="bonus-field">
            <label htmlFor="bonus-security-code">Security Code</label>
            <input id="bonus-security-code" value={securityCode} disabled />
          </div>

          <div className="bonus-field">
            <label htmlFor="bonus-security-name">Security Name</label>
            <input id="bonus-security-name" value={securityName} disabled />
          </div>

          <div className="bonus-field">
            <label htmlFor="bonus-ratio-held">
              Ratio <span className="ratio-hint">(For every held)</span>
            </label>
            <input
              id="bonus-ratio-held"
              name="ratio2"
              type="number"
              inputMode="decimal"
              min="0"
              step="any"
              value={ratio2}
              onChange={(e) => setRatio2(e.target.value)}
            />
          </div>

          <div className="bonus-field">
            <label htmlFor="bonus-ratio-shares">
              Ratio <span className="ratio-hint">(Bonus shares)</span>
            </label>
            <input
              id="bonus-ratio-shares"
              name="ratio1"
              type="number"
              inputMode="decimal"
              min="0"
              step="any"
              value={ratio1}
              onChange={(e) => setRatio1(e.target.value)}
            />
          </div>

          {/* DATES — Record Date drives every calculation; Effective Date is stored for reference. */}
          <div className="bonus-field">
            <label htmlFor="bonus-record-date">Record Date</label>
            <input
              id="bonus-record-date"
              name="recordDate"
              type="date"
              value={recordDate}
              onChange={(e) => setRecordDate(e.target.value)}
            />
          </div>

          <div className="bonus-field">
            <label htmlFor="bonus-effective-date">
              Effective Date <span className="ratio-hint">(Optional)</span>
            </label>
            <input
              id="bonus-effective-date"
              name="effectiveDate"
              type="date"
              value={effectiveDate}
              min={recordDate || undefined}
              aria-invalid={datesOutOfOrder || undefined}
              aria-describedby={datesOutOfOrder ? "bonus-date-error" : undefined}
              onChange={(e) => setEffectiveDate(e.target.value)}
            />
          </div>

          {datesOutOfOrder && (
            <div id="bonus-date-error" className="cm-verdict bad ops-form-message" role="alert">
              Effective Date cannot be before the Record Date. Pick a date on or after {recordDate}.
            </div>
          )}

          <div className="ops-form-actions">
          <button
            type="button"
            className="cm-primary"
            disabled={
              !isin ||
              !(Number(ratio1) > 0) ||
              !(Number(ratio2) > 0) ||
              !recordDate ||
              datesOutOfOrder ||
              loading
            }
            onClick={fetchPreview}
          >
            {loading ? "Fetching…" : "Fetch Affected Accounts"}
          </button>
          </div>
        </div>
      </div>

      {/* ===========================
         PREVIEW
         =========================== */}
      {step === "preview" && (
        <div className="temp-transaction-card">
          <h3 className="ops-card-title">Bonus Impact Preview</h3>

          {previewData.length === 0 ? (
            <p className="cm-empty">No accounts hold this security on the record date.</p>
          ) : (
            <>
              <div className="data-table-wrap">
                <table className="data-table">
                  <thead>
                    <tr>
                      <th>Actual Code</th>
                      <th>ISIN</th>
                      <th className="num">Current Holding</th>
                      <th className="num">Bonus Shares</th>
                      <th className="num">New Holding</th>
                      <th className="num">Δ Change</th>
                      <th>Status</th>
                      <th>Received Date</th>
                    </tr>
                  </thead>

                  <tbody>
                    {paginatedGroups.map((group) => {
                      const expanded = expandedActuals.has(group.actualCode);
                      return (
                        <React.Fragment key={group.actualCode}>
                          <tr
                            className="is-clickable is-group"
                            onClick={() =>
                              toggleActualExpand(group.actualCode)
                            }
                          >
                            <td>
                              <button
                                type="button"
                                className="bonus-actual-toggle"
                                aria-expanded={expanded}
                                onClick={(e) => {
                                  e.stopPropagation();
                                  toggleActualExpand(group.actualCode);
                                }}
                              >
                                <span
                                  className="bonus-actual-chevron"
                                  aria-hidden
                                >
                                  {expanded ? "▾" : "▸"}
                                </span>
                                <span translate="no">{group.actualCode}</span>
                                <span className="badge badge--neutral">
                                  {group.virtuals.length} virtual
                                  {group.virtuals.length === 1 ? "" : "s"}
                                </span>
                              </button>
                            </td>
                            <td translate="no">{group.isin}</td>
                            <td className="num">
                              {numberFormat.format(Math.floor(Number(group.currentHolding) || 0))}
                            </td>
                            <td className="num">
                              {numberFormat.format(Math.floor(Number(group.bonusShares) || 0))}
                            </td>
                            <td className="num">
                              {numberFormat.format(Math.floor(Number(group.newHolding) || 0))}
                            </td>
                            <td className="num positive">
                              +{numberFormat.format(Math.floor(Number(group.delta) || 0))}
                            </td>
                            <td>{[...group.statuses].join(" / ")}</td>
                            <td>{group.receivedDate || "—"}</td>
                          </tr>

                          {expanded &&
                            group.virtuals.map((row) => (
                              <tr
                                key={`${group.actualCode}-${row.accountCode}`}
                                className="is-child"
                              >
                                <td className="indent">
                                  <span className="badge badge--brand bonus-virtual-label">
                                    Virtual
                                  </span>
                                  <span translate="no">{row.accountCode}</span>
                                </td>
                                <td translate="no">{row.isin}</td>
                                <td className="num">
                                  {numberFormat.format(Math.floor(Number(row.currentHolding) || 0))}
                                </td>
                                <td className="num">{numberFormat.format(Number(row.bonusShares) || 0)}</td>
                                <td className="num">
                                  {numberFormat.format(Math.floor(Number(row.newHolding) || 0))}
                                </td>
                                <td className="num positive">
                                  +{numberFormat.format(Number(row.delta) || 0)}
                                </td>
                                <td>{statusLabel(row.status)}</td>
                                <td>{row.receivedDate || "—"}</td>
                              </tr>
                            ))}
                        </React.Fragment>
                      );
                    })}
                  </tbody>
                </table>
              </div>

              {totalPages > 1 && (
                <div className="pagination">
                  <button
                    disabled={page === 1}
                    onClick={() => setPage(page - 1)}
                  >
                    Prev
                  </button>
                  <span>
                    Page {page} of {totalPages}
                  </span>
                  <button
                    disabled={page === totalPages}
                    onClick={() => setPage(page + 1)}
                  >
                    Next
                  </button>
                </div>
              )}

              {exportError && (
                <div className="cm-verdict bad" role="alert">{exportError}</div>
              )}

              <div className="bonus-preview-actions">
                {stage !== "RECEIVED" && (
                  <button
                    type="button"
                    className="cm-primary cm-primary--warn"
                    disabled={applying}
                    onClick={applyBonusBypass}
                  >
                    {applying ? "Applying…" : "Bypass & Apply Bonus"}
                  </button>
                )}

                {/* EXPORT - generates report */}
                <button
                  type="button"
                  className="btn-export"
                  disabled={exportLoading}
                  aria-busy={exportLoading}
                  onClick={async () => {
                    try {
                      setExportLoading(true);
                      setExportError("");
                      setExportDownloadUrl("");

                      const params = new URLSearchParams({
                        isin,
                        ratio1,
                        ratio2,
                        recordDate,
                      });

                      const res = await fetch(
                        `${BASE_URL}/bonus/export-preview?${params.toString()}`,
                        { credentials: "include" }
                      );

                      if (!res.ok) throw new Error("Export request failed");

                      const data = await res.json();

                      if (!data.success) {
                        throw new Error(data.message || "Export failed");
                      }

                      const signedUrl =
                        data.downloadUrl?.signature?.signature ??
                        data.downloadUrl?.signature;

                      if (!signedUrl) {
                        throw new Error("Download URL missing");
                      }

                      setExportDownloadUrl(signedUrl);
                    } catch (err) {
                      console.error(err);
                      setExportError("Could not export the bonus preview. Try Export again.");
                    } finally {
                      setExportLoading(false);
                    }
                  }}
                >
                  {exportLoading ? "Generating…" : "Export"}
                </button>

                {/* DOWNLOAD - opens generated report */}
                <DownloadButton
                  disabled={!exportDownloadUrl}
                  onClick={() => {
                    if (exportDownloadUrl) {
                      window.open(exportDownloadUrl, "_blank");
                    }
                  }}
                />
              </div>
            </>
          )}
        </div>
      )}
      {step === "preview" && previewData.length > 0 && (
        <SplitReconcilePanel
          caType="bonus"
          stage={stage}
          isin={isin}
          securityCode={securityCode}
          securityName={securityName}
          ratio1={ratio1}
          ratio2={ratio2}
          recordDate={recordDate}
          effectiveDate={effectiveDate}
          confirming={applying}
          onConfirm={applyBonus}
          onReceivableSent={fetchPreview}
          onCompared={() => setHistoryToken((t) => t + 1)}
        />
      )}
      <PreviousFiles
        title="Stage 1 · Ex-Entitlement Comparison History"
        load={loadEntitlementHistory}
        getDownloadUrl={getHistoryDownloadUrl}
        dateLabel="Record date"
        emptyText="No Ex-Entitlement comparisons yet."
        refreshToken={historyToken}
      />
      <PreviousFiles
        title="Stage 2 · Corporate Benefit Collection Comparison History"
        load={loadBenefitHistory}
        getDownloadUrl={getHistoryDownloadUrl}
        dateLabel="Record date"
        emptyText="No Corporate Benefit Collection comparisons yet."
        refreshToken={historyToken}
      />
      </>
      )}
      </div>
    </MainLayout>
  );
}

export default BonusPage;
