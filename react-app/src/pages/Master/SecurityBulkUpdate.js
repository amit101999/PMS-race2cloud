import React, { useState } from "react";
import { BASE_URL } from "../../constant";
import { FileGlyph, UploadGlyph } from "../TempTransactionUpload/custody/CustodyMatchPanel";

/** RFC 4180-style CSV cell (comma-safe). */
function csvEscapeCell(value) {
  const s = value == null ? "" : String(value);
  if (/[",\r\n]/.test(s)) return `"${s.replace(/"/g, '""')}"`;
  return s;
}

function downloadTemplate(securities) {
  const header = "ISIN,Security Name,Security Code,Asset Class,Fund Sector";
  const lines = securities
    // The CASH row's ISIN is the text "null", so it cannot be matched from a file.
    .filter((s) => s.isin.toLowerCase() !== "null")
    .map((s) =>
      [s.isin, s.securityName, s.securityCode, s.assetClass, s.fundSector]
        .map(csvEscapeCell)
        .join(","),
    );
  // The BOM makes Excel read the file as UTF-8.
  const blob = new Blob(["﻿" + [header, ...lines].join("\r\n")], {
    type: "text/csv;charset=utf-8;",
  });
  const url = URL.createObjectURL(blob);
  const a = document.createElement("a");
  a.href = url;
  a.download = `Security_master_${new Date().toISOString().slice(0, 10)}.csv`;
  document.body.appendChild(a);
  a.click();
  document.body.removeChild(a);
  URL.revokeObjectURL(url);
}

/* One value in the preview: "old → new" when it changes. */
function changeText(oldValue, newValue) {
  if (oldValue === newValue) return newValue || "–";
  return `${oldValue || "–"} → ${newValue}`;
}

/* Rows of the file that are not saved, with their own data and every reason. */
function SkippedRows({ rows }) {
  return (
    <div className="security-skipped">
      <p className="security-skipped-title">
        {rows.length === 1 ? "1 row skipped" : `${rows.length} rows skipped`} – not saved
      </p>
      <p className="ops-upload-hint">Correct these rows in the file and upload it again.</p>
      <div className="data-table-wrap security-bulk-table">
        <table className="data-table">
          <thead>
            <tr>
              <th>Row</th>
              <th>ISIN</th>
              <th className="wrap">Security Name</th>
              <th>Security Code</th>
              <th className="wrap">Asset Class</th>
              <th className="wrap">Fund Sector</th>
              <th className="wrap">Why it was skipped</th>
            </tr>
          </thead>
          <tbody>
            {rows.map((row) => (
              <tr key={row.line}>
                <td>{row.line}</td>
                <td>{row.isin || "–"}</td>
                <td className="wrap">{row.securityName || "–"}</td>
                <td>{row.securityCode || "–"}</td>
                <td className="wrap">{row.assetClass || "–"}</td>
                <td className="wrap">{row.fundSector || "–"}</td>
                <td className="wrap">
                  {row.reasons.map((reason) => (
                    <div key={reason} className="security-skip-reason">
                      {reason}
                    </div>
                  ))}
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </div>
  );
}

/* Card: fill Asset Class and Fund Sector of many securities from one CSV file. */
function SecurityBulkUpdate({ securities, onApplied }) {
  const [file, setFile] = useState(null);
  const [dragActive, setDragActive] = useState(false);
  const [busy, setBusy] = useState("");
  const [preview, setPreview] = useState(null);
  // Kept after Apply, so the operator can still see what was not saved.
  const [skipped, setSkipped] = useState([]);
  const [message, setMessage] = useState(null);

  const send = async (path, chosenFile) => {
    const form = new FormData();
    form.append("file", chosenFile);
    const res = await fetch(`${BASE_URL}/security/classification/${path}`, {
      method: "POST",
      body: form,
    });
    const json = await res.json().catch(() => ({}));
    if (!res.ok) throw new Error(json.message || "The file could not be processed.");
    return json.data;
  };

  const handleFile = async (chosenFile) => {
    setFile(chosenFile);
    setPreview(null);
    setSkipped([]);
    setMessage(null);
    setBusy("preview");
    try {
      const plan = await send("preview", chosenFile);
      setPreview(plan);
      setSkipped(plan.skipped);
    } catch (err) {
      console.error("Security bulk preview error:", err);
      setMessage({ tone: "bad", text: err.message });
    } finally {
      setBusy("");
    }
  };

  /* Nothing is stored before Apply, so removing only clears the card. */
  const handleRemove = () => {
    setFile(null);
    setPreview(null);
    setSkipped([]);
    setMessage(null);
  };

  const handleApply = async () => {
    setBusy("apply");
    setMessage(null);
    try {
      const { saved, skipped: notSaved } = await send("apply", file);
      setSkipped(notSaved);
      setMessage({
        tone: "ok",
        text: `Securities updated: ${saved.length}. Rows skipped: ${notSaved.length}.`,
      });
      setFile(null);
      setPreview(null);
      onApplied(saved);
    } catch (err) {
      console.error("Security bulk apply error:", err);
      setMessage({ tone: "bad", text: err.message });
    } finally {
      setBusy("");
    }
  };

  const changeCount = preview ? preview.changes.length : 0;

  return (
    <div className="temp-transaction-card">
      <div className="client-details-header">
        <h3>Bulk Update</h3>
        <div className="master-header-actions">
          <button
            type="button"
            className="cm-secondary security-template-btn"
            onClick={() => downloadTemplate(securities)}
          >
            Download Template
          </button>
        </div>
      </div>

      <div className="ops-upload">
        <p className="ops-upload-hint">
          Fill Asset Class and Fund Sector in the template and upload it as CSV. Securities are
          matched by ISIN. A blank cell keeps the saved value.
        </p>

        {/* The file input covers the whole box, so clicking and dropping both
            go through onChange; the drag handlers only toggle the highlight. */}
        <div
          className={dragActive ? "up-zone is-drag" : "up-zone"}
          onDragEnter={() => setDragActive(true)}
          onDragLeave={() => setDragActive(false)}
          onDrop={() => setDragActive(false)}
        >
          <input
            className="up-zone-input"
            type="file"
            accept=".csv"
            aria-label="Upload Asset Class and Fund Sector CSV"
            disabled={Boolean(busy)}
            onChange={(e) => {
              const chosenFile = e.target.files?.[0];
              // Lets the same file be chosen again after it is corrected.
              e.target.value = "";
              if (chosenFile) handleFile(chosenFile);
            }}
          />
          <div className="up-zone-visual">
            <UploadGlyph />
            <span className="up-zone-title">
              {busy === "preview" ? "Checking the file…" : "Upload CSV file"}
            </span>
            <span className="up-zone-sub">
              Drag &amp; drop or <span className="up-zone-browse">Browse</span>
            </span>
          </div>
        </div>

        {file && (
          <div className="up-filelist">
            <div className="up-file-row">
              <FileGlyph />
              <div className="up-file-main">
                <span className="up-file-name" title={file.name}>
                  {file.name}
                </span>
              </div>
              <button
                type="button"
                className="up-file-remove"
                onClick={handleRemove}
                disabled={Boolean(busy)}
                aria-label={`Remove ${file.name}`}
                title="Remove this file"
              >
                &times;
              </button>
            </div>
          </div>
        )}
      </div>

      {preview && (
        <div className="security-bulk-preview">
          <p className="cm-verdict-lead">
            {changeCount} will change · {preview.unchanged} unchanged ·{" "}
            {preview.skipped.length} skipped
          </p>

          {preview.warnings.length > 0 && (
            <div className="cm-verdict warn">
              {preview.warnings.map((warning) => (
                <p key={warning} className="cm-verdict-sub">
                  {warning}
                </p>
              ))}
            </div>
          )}

          {changeCount > 0 && (
            <div className="data-table-wrap security-bulk-table">
              <table className="data-table">
                <thead>
                  <tr>
                    <th className="wrap">Security Name</th>
                    <th>ISIN</th>
                    <th className="wrap">Asset Class</th>
                    <th className="wrap">Fund Sector</th>
                  </tr>
                </thead>
                <tbody>
                  {preview.changes.map((c) => (
                    <tr key={c.rowId}>
                      <td className="wrap">{c.securityName || "–"}</td>
                      <td>{c.isin}</td>
                      <td className="wrap">{changeText(c.oldAssetClass, c.assetClass)}</td>
                      <td className="wrap">{changeText(c.oldFundSector, c.fundSector)}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}

          <div className="ops-form-actions">
            <button
              type="button"
              className="cm-primary"
              onClick={handleApply}
              disabled={changeCount === 0 || Boolean(busy)}
            >
              {busy === "apply" ? "Applying..." : "Apply"}
            </button>
          </div>
        </div>
      )}

      {skipped.length > 0 && <SkippedRows rows={skipped} />}

      {message && (
        <div className={`cm-verdict ${message.tone}`} role="status">
          {message.text}
        </div>
      )}
    </div>
  );
}

export default SecurityBulkUpdate;
