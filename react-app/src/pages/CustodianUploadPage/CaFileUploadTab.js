/**
 * The "File upload" tab on a corporate action page.
 *
 * It lists every security of this corporate action type found in the newest
 * custodian Ex-Entitlement file, and runs the same four steps the Manual tab
 * runs — once per security, in the same order, through the same endpoints.
 *
 * Split and Bonus can be run this way. The other modules list nothing yet and
 * say so.
 */

import React, { useEffect, useMemo, useState } from "react";

import StatusBadge, { STATUS } from "../TempTransactionUpload/custody/StatusBadge";
import { BASE_URL } from "../../constant";
import { BATCH_STAGES, canRunBatch, mergeReports, runStage } from "./caBatch";
import { fetchCaSummary } from "./caFill";
import "./CustodianSummary.css";

/**
 * The Manual / File upload tab bar at the top of every corporate action page.
 *
 * Manual is the page as it has always been: one security, typed in by hand.
 * File upload is the list that comes from the custodian Ex-Entitlement file.
 */
export const CaModuleTabs = ({ tab, onChange }) => (
    <div className="txn-tabs">
        <div className="txn-tabs-list" role="tablist">
            {[
                ["manual", "Manual"],
                ["file", "File upload"],
            ].map(([key, label]) => (
                <button
                    key={key}
                    type="button"
                    role="tab"
                    aria-selected={tab === key}
                    className={`txn-tab ${tab === key ? "active" : ""}`}
                    onClick={() => onChange(key)}
                >
                    {label}
                </button>
            ))}
        </div>
    </div>
);

/** Modules with no link to the custodian file at all; there is nothing to list for them yet. */
const NO_CUSTODIAN_LINK = {
  demerger: "Demerger",
  merger: "Merger",
};

const NOT_BUILT_NOTE =
  "Applying this corporate action to several securities at once is not available yet. Use the Manual tab.";

/** What one security's row says while the batch works through it. */
const rowBadge = (row) => {
  if (!row) return [STATUS.NEUTRAL, "Not started"];
  if (row.failed) return [STATUS.BAD, "Stopped"];
  if (row.running) return [STATUS.PROCESSING, "Running…"];
  if (row.done) return [STATUS.OK, "Done"];
  return [STATUS.NEUTRAL, "Not started"];
};

const CaFileUploadTab = ({ caType }) => {
  const [events, setEvents] = useState([]);
  const [securities, setSecurities] = useState([]);
  const [fileName, setFileName] = useState("");
  const [picked, setPicked] = useState(() => new Set());
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState("");

  /* Per-security progress through the batch, keyed by ISIN. */
  const [rows, setRows] = useState({});
  /* How many stages have been run; BATCH_STAGES[stageIndex] is the next one. */
  const [stageIndex, setStageIndex] = useState(0);
  const [running, setRunning] = useState(false);
  /* The write stage waiting for its word to be typed, and what has been typed. */
  const [confirming, setConfirming] = useState(null);
  const [typed, setTyped] = useState("");
  /* The combined report built after a comparison stage, by stage key. */
  const [merged, setMerged] = useState({});

  const unlinked = NO_CUSTODIAN_LINK[caType];
  const supported = canRunBatch(caType);

  useEffect(() => {
    // Nothing to fetch for a module that cannot be run this way.
    if (unlinked || !supported) return undefined;
    let cancelled = false;
    setLoading(true);
    setError("");
    Promise.all([
      fetchCaSummary(),
      fetch(`${BASE_URL}/${caType}/getAllSecuritiesList`)
        .then((res) => res.json())
        .catch(() => ({ data: [] })),
    ])
      .then(([summary, list]) => {
        if (cancelled) return;
        const match = (summary.types || []).find((t) => t.module === caType);
        const found = match ? match.events : [];
        setEvents(found);
        setSecurities(list?.data || []);
        setFileName(summary.file?.fileName || "");
        // Everything is ticked to start with: the operator un-ticks what to leave out.
        setPicked(new Set(found.map((row) => row.isin)));
      })
      .catch((err) => !cancelled && setError(err.message))
      .finally(() => !cancelled && setLoading(false));
    return () => {
      cancelled = true;
    };
  }, [caType, unlinked, supported]);

  const started = stageIndex > 0 || running;

  const codeByIsin = useMemo(() => {
    const map = new Map();
    for (const security of securities) map.set(security.isin, security.securityCode || "");
    return map;
  }, [securities]);

  const chosen = useMemo(() => events.filter((event) => picked.has(event.isin)), [events, picked]);

  /*
   * A security we do not hold in our own list cannot be identified, so the
   * batch does not start at all. Every other kind of problem only drops the one
   * security that hit it — this one is checked up front, while nothing has been
   * written, because applying an action to the wrong security cannot be undone.
   */
  const unknown = useMemo(
    () => (securities.length ? chosen.filter((event) => !codeByIsin.has(event.isin)) : []),
    [chosen, codeByIsin, securities.length],
  );

  const toggle = (isin) =>
    setPicked((prev) => {
      const next = new Set(prev);
      if (next.has(isin)) next.delete(isin);
      else next.add(isin);
      return next;
    });

  /*
   * `reports` is merged rather than replaced: both comparison stages produce a
   * report, and the combined file for stage 1 still has to be buildable after
   * stage 3 has run.
   */
  const patchRow = (isin, patch) =>
    setRows((prev) => {
      const before = prev[isin] || {};
      return {
        ...prev,
        [isin]: { ...before, ...patch, reports: { ...before.reports, ...patch.reports } },
      };
    });

  const stage = BATCH_STAGES[stageIndex] || null;

  const runCurrentStage = async () => {
    if (!stage) return;
    setConfirming(null);
    setTyped("");
    setRunning(true);
    setError("");
    try {
      const batch = chosen.map((event) => ({
        event,
        securityCode: codeByIsin.get(event.isin) || "",
        failed: Boolean(rows[event.isin]?.failed),
      }));
      await runStage(caType, stage.key, batch, patchRow);
      setStageIndex((prev) => prev + 1);
    } catch (err) {
      setError(err.message);
    } finally {
      setRunning(false);
    }
  };

  const buildCombinedReport = async (stageKey, reportStage) => {
    const keys = chosen.map((event) => rows[event.isin]?.reports?.[stageKey]).filter(Boolean);
    if (!keys.length) return;
    try {
      const data = await mergeReports(caType, reportStage, keys);
      setMerged((prev) => ({ ...prev, [stageKey]: data.downloadUrl }));
    } catch (err) {
      setError(err.message);
    }
  };

  if (unlinked || !supported) {
    return (
      <div className="temp-transaction-card">
        <h3>Apply from the custodian file</h3>
        <p className="cm-empty">
          {unlinked
            ? `${unlinked} does not read the custodian Ex-Entitlement file yet, so there is nothing to list here. ` +
              "Use the Manual tab."
            : NOT_BUILT_NOTE}
        </p>
      </div>
    );
  }

  const failures = chosen.filter((event) => rows[event.isin]?.failed);
  const finished = stageIndex >= BATCH_STAGES.length;
  const blocked = unknown.length > 0;

  return (
    <div className="temp-transaction-card">
      <h3>Apply from the custodian file</h3>
      {fileName ? <p className="cm-sub">Entitlement file: {fileName}</p> : null}

      {error ? (
        <div className="cm-verdict bad" role="alert">
          {error}
        </div>
      ) : null}

      {blocked ? (
        <div className="cm-verdict bad" role="alert">
          <strong>This batch cannot start.</strong> These securities are not in our securities list, so they
          cannot be identified: {unknown.map((event) => event.isinName || event.isin).join(", ")}. Un-tick them,
          or add them to the securities list first.
        </div>
      ) : null}

      {/* How far the batch has got. The two stages that write are marked. */}
      <ol className="ca-batch-steps">
        {BATCH_STAGES.map((item, index) => (
          <li
            key={item.key}
            className={`ca-batch-step ${
              index < stageIndex ? "done" : index === stageIndex && !finished ? "current" : ""
            }`}
          >
            <span className="ca-batch-step-no">{index + 1}</span>
            <span className="ca-batch-step-label">
              {item.label}
              {item.writes ? <span className="ca-batch-writes">writes</span> : null}
            </span>
          </li>
        ))}
      </ol>

      <div className="data-table-wrap">
        <table className="data-table data-table--spread">
          <thead>
            <tr>
              <th className="action">In batch</th>
              <th className="wrap">Security</th>
              <th className="date">Record date</th>
              <th>Ratio</th>
              <th className="num">Accounts</th>
              <th className="status">Progress</th>
              <th className="wrap">Last result</th>
            </tr>
          </thead>
          <tbody>
            {loading ? (
              <tr>
                <td colSpan={7} className="empty-cell">Loading…</td>
              </tr>
            ) : events.length === 0 ? (
              <tr>
                <td colSpan={7} className="empty-cell">
                  {error ? "—" : "No securities of this type in the latest custodian file."}
                </td>
              </tr>
            ) : (
              // The position is part of the key for the reason given on the
              // Custodian Upload list: one ISIN and record date can be several rows.
              events.map((event, index) => {
                const row = picked.has(event.isin) ? rows[event.isin] : null;
                const [tone, label] = rowBadge(row);
                return (
                  <tr key={`${event.isin}-${event.recordDate}-${index}`}>
                    <td className="action">
                      <input
                        type="checkbox"
                        checked={picked.has(event.isin)}
                        disabled={started}
                        onChange={() => toggle(event.isin)}
                        aria-label={`Include ${event.isinName || event.isin}`}
                      />
                    </td>
                    <td className="wrap">
                      <strong>{event.isinName || event.isin}</strong>
                      {event.newIsinName ? <span className="ca-summary-sub"> → {event.newIsinName}</span> : null}
                    </td>
                    <td className="date">{event.recordDate || "—"}</td>
                    <td>{event.ratio || "—"}</td>
                    <td className="num">{event.accounts}</td>
                    <td className="status">
                      {picked.has(event.isin) ? <StatusBadge tone={tone}>{label}</StatusBadge> : "—"}
                    </td>
                    <td className="wrap">
                      <span className="ca-summary-sub">{row?.note || "—"}</span>
                      {row?.warnings?.length ? (
                        <span className="ca-batch-warning"> {row.warnings.join(" ")}</span>
                      ) : null}
                    </td>
                  </tr>
                );
              })
            )}
          </tbody>
        </table>
      </div>

      {/* The combined report for a comparison stage, once that stage has run. */}
      {BATCH_STAGES.filter((item) => item.reports && BATCH_STAGES.indexOf(item) < stageIndex).map((item) => (
        <p key={item.key} className="cm-sub">
          {merged[item.key] ? (
            <a href={merged[item.key]} target="_blank" rel="noreferrer">
              Download the combined report for {item.label.toLowerCase()}
            </a>
          ) : (
            <button
              type="button"
              className="btn-action"
              onClick={() => buildCombinedReport(item.key, item.reports)}
            >
              Build one report for every security — {item.label.toLowerCase()}
            </button>
          )}
        </p>
      ))}

      {confirming ? (
        <div className="ca-batch-confirm">
          <p>
            <strong>{confirming.button}</strong> for {chosen.length - failures.length}{" "}
            {chosen.length - failures.length === 1 ? "security" : "securities"}. {confirming.confirmNote}
          </p>
          <label htmlFor="ca-batch-word">
            Type <strong>{confirming.confirmWord}</strong> to go ahead
          </label>
          <div className="ca-batch-confirm-row">
            <input
              id="ca-batch-word"
              value={typed}
              autoComplete="off"
              onChange={(e) => setTyped(e.target.value)}
            />
            <button
              type="button"
              className="cm-primary"
              disabled={typed.trim().toUpperCase() !== confirming.confirmWord}
              onClick={runCurrentStage}
            >
              {confirming.button}
            </button>
            <button
              type="button"
              className="btn-action"
              onClick={() => {
                setConfirming(null);
                setTyped("");
              }}
            >
              Cancel
            </button>
          </div>
        </div>
      ) : null}

      <div className="ca-summary-bar">
        <p>
          {finished
            ? `Finished. ${chosen.length - failures.length} of ${chosen.length} securities went through.`
            : failures.length
              ? `${failures.length} ${failures.length === 1 ? "security has" : "securities have"} stopped and will be left out of the steps that follow.`
              : `${chosen.length} ${chosen.length === 1 ? "security" : "securities"} in this batch.`}
        </p>
        {stage && !confirming ? (
          <button
            type="button"
            className="cm-primary"
            disabled={running || blocked || chosen.length === 0 || chosen.length === failures.length}
            onClick={() => (stage.writes ? setConfirming(stage) : runCurrentStage())}
          >
            {running ? "Running…" : stage.button}
          </button>
        ) : null}
      </div>
    </div>
  );
};

export default CaFileUploadTab;
