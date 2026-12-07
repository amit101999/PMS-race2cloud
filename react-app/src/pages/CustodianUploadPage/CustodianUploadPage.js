import React, { useEffect, useState } from "react";
import { useNavigate } from "react-router-dom";

import DownloadButton from "../../components/common/DownloadButton";
import { BASE_URL } from "../../constant";
import MainLayout from "../../layouts/MainLayout";
import { ApiError, PROFILE_TYPE, formatBytes, todayIso } from "../TempTransactionUpload/custody/api";
import { FileGlyph, UploadGlyph } from "../TempTransactionUpload/custody/CustodyMatchPanel";
import FieldMappingPanel from "../TempTransactionUpload/custody/FieldMappingPanel";
import StatusBadge, { STATUS } from "../TempTransactionUpload/custody/StatusBadge";
import UploadErrorDetails from "../TempTransactionUpload/custody/UploadErrorDetails";
import "../TempTransactionUpload/tokens.css";
import "../TempTransactionUpload/TempTransaction.css";
import "../TempTransactionUpload/custody/CustodyMatch.css";
import { caFillFromEvent, MODULE_PATH } from "./caFill";
import "./CustodianSummary.css";

const ROOT = `${BASE_URL}/custodian-upload`;

/*
 * A 25–30k row file is stored and its import started before the server answers,
 * which can take a minute or two. Past this the page stops waiting and says so
 * rather than spinning on.
 */
const UPLOAD_TIMEOUT_MS = 3 * 60 * 1000;
const UPLOADING_HINT = "This can take 1–2 minutes for a large file. Please don't refresh the page.";

/** fetch + JSON, throwing ApiError with the server's body attached so the popup can show it. */
async function request(path, options) {
    let res;
    try {
        res = await fetch(`${ROOT}${path}`, options);
    } catch (err) {
        // Only the upload passes an abort signal, and only its time limit fires it.
        if (err.name === "AbortError") {
            throw new ApiError(
                "The server has not answered in 3 minutes. The file may still be saving: close this window, " +
                    "wait a minute and refresh the page. If the file then shows under the card, do not upload it again.",
                { detail: { code: "TIMEOUT" } },
            );
        }
        throw new ApiError("Could not reach the server. Check that the backend is running.", {
            detail: { code: "NETWORK", cause: String(err) },
        });
    }
    const body = await res.json().catch(() => ({}));
    if (!res.ok || body?.success === false) {
        throw new ApiError(body?.message || `Request failed (${res.status}).`, { status: res.status, detail: body });
    }
    return body;
}

const when = (ms) => new Date(ms).toLocaleString(undefined, { dateStyle: "medium", timeStyle: "short" });

/** A stored file's table import, as a badge. Modules can read the file only once it is Ready. */
const IMPORT_BADGE = {
    DONE: [STATUS.OK, "Ready"],
    IMPORTING: [STATUS.PROCESSING, "Importing…"],
    FAILED: [STATUS.BAD, "Import failed"],
};
const NOT_IMPORTED_BADGE = [STATUS.WARN, "Not imported"];
const IMPORT_POLL_MS = 10000;

/**
 * One custodian file: its upload box, the file stored for the date, and its
 * Field Mapping popup.
 *
 * As on Holding Comparison, picking a file does not upload it: the Field
 * Mapping popup opens first, and the file is sent from the popup's Upload
 * button once the mapping is saved.
 *
 * @param {"entitlement"|"allocation"} kind   which file (the backend's folder and mapping)
 * @param {string} title                       e.g. "Custodian Ex-Entitlement File"
 * @param {string} listHeading                 heading over the stored file
 * @param {string} profileType                 the mapping type the popup edits
 * @param {string} businessDate                yyyy-mm-dd from the page's Date picker
 * @param {(kind: string, busy: boolean) => void} onBusyChange  lets the page lock the Date picker
 * @param {(kind: string, change: {added?: object, removed?: object}) => void} onFileChange  keeps Previous Uploads current
 */
const CustodianFileCard = ({ kind, title, listHeading, profileType, businessDate, onBusyChange, onFileChange }) => {
    const [storedFile, setStoredFile] = useState(null);
    const [loading, setLoading] = useState(false);
    const [uploading, setUploading] = useState(false);
    const [removing, setRemoving] = useState(false);
    const [dragActive, setDragActive] = useState(false);
    /* A picked file waiting on the mapping popup. */
    const [mappingFile, setMappingFile] = useState(null);
    const [note, setNote] = useState("");
    const [error, setError] = useState(null);

    const busy = uploading || removing;

    useEffect(() => {
        onBusyChange(kind, busy);
    }, [kind, busy, onBusyChange]);

    useEffect(() => {
        let cancelled = false;
        setStoredFile(null);
        setNote("");
        setError(null);
        setLoading(true);
        request(`/day/${businessDate}?kind=${kind}`)
            .then((res) => !cancelled && setStoredFile(res.file))
            .catch((err) => !cancelled && setError({ message: err.message, detail: err.detail }))
            .finally(() => !cancelled && setLoading(false));
        return () => {
            cancelled = true;
        };
    }, [businessDate, kind]);

    // The rows are imported in the background after an upload; ask again until it finishes.
    const importing = storedFile?.importStatus === "IMPORTING";
    const watchedKey = storedFile?.key;
    useEffect(() => {
        if (!importing) return undefined;
        const timer = setInterval(() => {
            request(`/day/${businessDate}?kind=${kind}`)
                .then((res) => {
                    // The listing lags a fresh upload, so only take news about the file shown.
                    if (!res.file || res.file.key !== watchedKey) return;
                    setStoredFile(res.file);
                    /*
                     * The page reads the file's contents the moment it is uploaded, which
                     * is before the import has put its rows in the tables — so the progress
                     * bars and the event list come back empty. This card is the only part
                     * that knows when the import ends, so it says so, and they read again.
                     */
                    if (res.file.importStatus !== "IMPORTING") onFileChange(kind, { imported: res.file });
                })
                .catch(() => {});
        }, IMPORT_POLL_MS);
        return () => clearInterval(timer);
    }, [importing, businessDate, kind, watchedKey, onFileChange]);

    const removeStoredFile = async () => {
        if (!window.confirm(`Remove ${storedFile.fileName} (${storedFile.businessDate})?`)) return;
        setRemoving(true);
        setError(null);
        setNote("");
        try {
            await request(`/file?key=${encodeURIComponent(storedFile.key)}`, { method: "DELETE" });
            onFileChange(kind, { removed: storedFile });
            setStoredFile(null);
        } catch (err) {
            setError({ message: err.message, detail: err.detail });
        } finally {
            setRemoving(false);
        }
    };

    const handleFilePicked = (file) => {
        setError(null);
        setNote("");
        setMappingFile(file);
    };

    /**
     * Called by the popup. Throws on failure so the popup shows the error and
     * stays open; for the same file uploaded before (DUPLICATE_FILE) the popup
     * asks, and calls again with replace = true.
     */
    const uploadMappedFile = async ({ replace } = {}) => {
        setUploading(true);
        const controller = new AbortController();
        const timer = setTimeout(() => controller.abort(), UPLOAD_TIMEOUT_MS);
        try {
            const form = new FormData();
            form.append("file", mappingFile);
            form.append("businessDate", businessDate);
            form.append("kind", kind);
            if (replace) form.append("replace", "true");
            const res = await request("/file", { method: "POST", body: form, signal: controller.signal });
            setStoredFile(res.file);
            onFileChange(kind, { added: res.file });
            setNote(`${res.message} ${res.rowCount.toLocaleString()} row(s) read.`);
            return res;
        } finally {
            clearTimeout(timer);
            setUploading(false);
        }
    };

    return (
        <div className="temp-transaction-card cm-filecard up-card">
            <h3>Upload {title}</h3>

            <div
                className={dragActive ? "up-zone is-drag" : "up-zone"}
                onDragEnter={(e) => {
                    e.preventDefault();
                    if (!busy) setDragActive(true);
                }}
                onDragOver={(e) => e.preventDefault()}
                onDragLeave={() => setDragActive(false)}
                onDrop={(e) => {
                    e.preventDefault();
                    setDragActive(false);
                    if (busy) return;
                    const file = e.dataTransfer.files && e.dataTransfer.files[0];
                    if (file) handleFilePicked(file);
                }}
            >
                <input
                    type="file"
                    accept=".csv"
                    className="up-zone-input"
                    aria-label={`Upload ${title}`}
                    disabled={busy}
                    onChange={(e) => {
                        const file = e.target.files[0];
                        e.target.value = "";
                        if (file) handleFilePicked(file);
                    }}
                />
                <div className="up-zone-visual">
                    <UploadGlyph />
                    {busy ? (
                        <span className="up-zone-title">{uploading ? "Uploading…" : "Removing…"}</span>
                    ) : (
                        <span className="up-zone-sub">
                            Drag &amp; drop or <span className="up-zone-browse">Browse</span>
                            {storedFile ? " to replace" : ""}
                        </span>
                    )}
                </div>
            </div>

            {/* The stored file comes straight after the box and the messages after it,
                so the two cards' file rows line up whatever length the messages are. */}
            {storedFile ? (
                <div className="up-filelist-wrap">
                    <div className="up-filelist-head">{listHeading}</div>
                    <div className="up-filelist">
                        <div className="up-file-row">
                            <FileGlyph />
                            <div className="up-file-main">
                                <span className="up-file-name" title={storedFile.fileName}>
                                    {storedFile.fileName}
                                </span>
                                <span className="up-file-meta">
                                    {storedFile.businessDate} · {formatBytes(storedFile.sizeBytes)} · Uploaded{" "}
                                    {when(storedFile.timeMs)}
                                </span>
                            </div>
                            <StatusBadge tone={(IMPORT_BADGE[storedFile.importStatus] || NOT_IMPORTED_BADGE)[0]}>
                                {(IMPORT_BADGE[storedFile.importStatus] || NOT_IMPORTED_BADGE)[1]}
                            </StatusBadge>
                            <button
                                type="button"
                                className="up-file-remove"
                                onClick={removeStoredFile}
                                disabled={busy}
                                aria-label={`Remove ${storedFile.fileName}`}
                                title="Remove this file"
                            >
                                &times;
                            </button>
                        </div>
                    </div>
                </div>
            ) : loading ? (
                <p className="cm-empty">Loading…</p>
            ) : null}

            {note ? <p className="cm-sub">{note}</p> : null}
            {storedFile?.importStatus === "FAILED" ? (
                <UploadErrorDetails message={storedFile.importError || "The file's rows could not be imported. Remove it and upload it again."} />
            ) : null}
            {error ? <UploadErrorDetails message={error.message} detail={error.detail} /> : null}

            <FieldMappingPanel
                open={Boolean(mappingFile)}
                file={mappingFile}
                requestedType={profileType}
                types={[profileType]}
                autofill
                showHints={false}
                uploadingHint={UPLOADING_HINT}
                onUpload={uploadMappedFile}
                onClose={() => setMappingFile(null)}
            />
        </div>
    );
};

/**
 * The last 5 uploads of one custodian file kind, for download (HISTORY_LIMIT on the server).
 *
 * `change` is the card's latest upload or removal. Stratus's listing lags a
 * write or delete by around twenty seconds, so it is applied to the list here
 * rather than re-fetching straight away.
 */
const PreviousUploads = ({ kind, title, change }) => {
    const [items, setItems] = useState([]);
    const [loading, setLoading] = useState(false);
    const [error, setError] = useState("");
    const [busyKey, setBusyKey] = useState("");

    useEffect(() => {
        let cancelled = false;
        setLoading(true);
        request(`/history?kind=${kind}`)
            .then((res) => !cancelled && setItems(res.items || []))
            .catch((err) => !cancelled && setError(err.message))
            .finally(() => !cancelled && setLoading(false));
        return () => {
            cancelled = true;
        };
    }, [kind]);

    useEffect(() => {
        if (change?.added) {
            setItems((prev) => [change.added, ...prev.filter((i) => i.key !== change.added.key)].slice(0, 5));
        }
        if (change?.removed) {
            // Removing a file deletes every upload of this kind for its date.
            setItems((prev) => prev.filter((i) => i.businessDate !== change.removed.businessDate));
        }
    }, [change]);

    const download = async (item) => {
        setBusyKey(item.key);
        setError("");
        try {
            const res = await request(`/download?key=${encodeURIComponent(item.key)}`);
            window.open(res.downloadUrl, "_blank", "noopener,noreferrer");
        } catch (err) {
            setError(err.message);
        } finally {
            setBusyKey("");
        }
    };

    return (
        <div className="temp-transaction-card upload-history-card">
            <h3>{title}</h3>

            {error ? (
                <p className="upload-history-error" role="alert">
                    {error}
                </p>
            ) : null}

            <div className="data-table-wrap">
                <table className="data-table data-table--spread">
                    <thead>
                        <tr>
                            <th className="date">Uploaded on</th>
                            <th className="date">Date</th>
                            <th className="truncate">File name</th>
                            <th className="num">Size</th>
                            <th className="action">Download</th>
                        </tr>
                    </thead>
                    <tbody>
                        {loading && items.length === 0 ? (
                            <tr>
                                <td colSpan={5} className="empty-cell">Loading…</td>
                            </tr>
                        ) : items.length === 0 ? (
                            <tr>
                                <td colSpan={5} className="empty-cell">{error ? "—" : "No files uploaded yet."}</td>
                            </tr>
                        ) : (
                            items.map((item) => (
                                <tr key={item.key}>
                                    <td className="date">{when(item.timeMs)}</td>
                                    <td className="date">{item.businessDate}</td>
                                    <td className="truncate mono" title={item.fileName}>
                                        {item.fileName}
                                    </td>
                                    <td className="num">{formatBytes(item.sizeBytes)}</td>
                                    <td className="action">
                                        <DownloadButton onClick={() => download(item)} busy={busyKey === item.key} />
                                    </td>
                                </tr>
                            ))
                        )}
                    </tbody>
                </table>
            </div>
        </div>
    );
};

/**
 * Where one event has got to, in this page's badge vocabulary. The three stages
 * are the same ones the Split, Bonus and Dividend pages show on their own
 * screens, so an operator reads them the same way here.
 */
const STAGE_BADGE = {
    RECEIVED: [STATUS.OK, "Applied"],
    RECEIVABLE: [STATUS.PROCESSING, "Sent as receivable"],
    NEW: [STATUS.NEUTRAL, "Not started"],
};
const NO_MODULE_BADGE = [STATUS.WARN, "No module yet"];
/* A ratio written in a way we cannot read leaves the event impossible to match. */
const UNKNOWN_BADGE = [STATUS.WARN, "Cannot be checked"];

const stageBadge = (stage, hasModule) =>
    (hasModule ? STAGE_BADGE[stage] : null) || (hasModule ? UNKNOWN_BADGE : NO_MODULE_BADGE);

/**
 * The Ex-Entitlement file's contents for a date, read once for the two cards
 * that show it: the progress bars and the list of events below them.
 *
 * @param {string} businessDate  yyyy-mm-dd from the page's Date picker
 * @param {object} change        the entitlement card's latest upload or removal, to re-read on
 */
const useEntitlementSummary = (businessDate, change) => {
    const [summary, setSummary] = useState(null);
    const [loading, setLoading] = useState(false);
    const [error, setError] = useState("");

    useEffect(() => {
        let cancelled = false;
        setLoading(true);
        setError("");
        request(`/summary?date=${businessDate}`)
            .then((res) => !cancelled && setSummary(res))
            .catch((err) => !cancelled && setError(err.message))
            .finally(() => !cancelled && setLoading(false));
        return () => {
            cancelled = true;
        };
    }, [businessDate, change]);

    return { summary, loading, error };
};

/** The bar's parts, in the order an event moves through them. Short, to fit one line. */
const PROGRESS_SEGMENTS = [
    { key: "applied", tone: "applied", label: "applied" },
    { key: "receivable", tone: "receivable", label: "receivable" },
    { key: "notStarted", tone: "new", label: "not started" },
    { key: "unknown", tone: "unknown", label: "not checked" },
];

/** One corporate action type's bar: how many of its events sit at each stage. */
const ProgressRow = ({ type }) => {
    const progress = type.progress || { total: type.events.length, unknown: type.events.length };
    const total = Math.max(progress.total || 0, 1);
    /* A type with no screen of its own cannot be checked for a different reason. */
    const nameOf = (segment) =>
        segment.key === "unknown" && !type.module ? "no module" : segment.label;
    const segments = PROGRESS_SEGMENTS.map((segment) => ({
        ...segment,
        count: progress[segment.key] || 0,
    })).filter((segment) => segment.count > 0);

    return (
        <div className="ca-progress-row">
            <div className="ca-progress-head">
                <span className="ca-progress-name">{type.label}</span>
                <span className="ca-progress-total" title={`${progress.total} events`}>
                    {progress.total}
                </span>
            </div>
            <div
                className="ca-progress-track"
                role="img"
                aria-label={`${type.label}: ${segments.map((s) => `${s.count} ${nameOf(s)}`).join(", ")}`}
            >
                {segments.map((segment) => (
                    <span
                        key={segment.key}
                        className={`ca-progress-seg ca-progress-seg--${segment.tone}`}
                        style={{ width: `${(segment.count / total) * 100}%` }}
                    />
                ))}
            </div>
            <p className="ca-progress-legend">
                {segments.map((segment) => (
                    <span key={segment.key}>
                        <span
                            className={`ca-progress-dot ca-progress-seg--${segment.tone}`}
                            aria-hidden="true"
                        />
                        <b>{segment.count}</b> {nameOf(segment)}
                    </span>
                ))}
            </p>
        </div>
    );
};

/**
 * How far the file's corporate actions have got, one bar per type.
 *
 * Reading only. The error is left to the list below, which shows the same one.
 */
const CaProgressPanel = ({ summary, loading, error }) => {
    const types = summary?.types || [];
    if (error) return null;

    /* Why there are no bars, in the operator's terms. "Still working" has to be
       tellable apart from "the file holds nothing". */
    const emptyNote = () => {
        if (loading) return "Loading…";
        if (summary?.importStatus === "IMPORTING") {
            return "The file's rows are still being imported. The bars fill in once the file shows as Ready.";
        }
        if (summary?.importStatus === "FAILED") {
            return "This file's rows could not be imported, so its progress cannot be shown.";
        }
        return "Nothing to show for this date yet.";
    };

    return (
        <div className="temp-transaction-card">
            <h3>Progress of this file</h3>
            <p className="cm-sub">How far each corporate action in the Ex-Entitlement file has got.</p>
            {types.length === 0 ? (
                <p className="cm-empty">{emptyNote()}</p>
            ) : (
                <div className="ca-progress-list">
                    {types.map((type) => (
                        <ProgressRow key={type.caType} type={type} />
                    ))}
                </div>
            )}
        </div>
    );
};

/**
 * What the date's Ex-Entitlement file contains, by corporate action type.
 *
 * One tab per type found in the file, and under it one row per event (security
 * + record date) with the client accounts it touches. **Apply** takes one
 * security into its module with the form filled in; **Apply all** takes the
 * whole type into that module's File upload tab.
 *
 * Reading only. Nothing here applies anything.
 *
 * @param {object} summary  the file's contents, from useEntitlementSummary
 */
const EntitlementSummary = ({ summary, loading, error }) => {
    const navigate = useNavigate();
    const [activeType, setActiveType] = useState("");

    const types = summary?.types || [];
    useEffect(() => {
        // Keep the operator's tab across a re-read when that type is still there.
        const found = summary?.types || [];
        setActiveType((prev) => (found.some((t) => t.caType === prev) ? prev : found[0]?.caType || ""));
    }, [summary]);

    const current = types.find((t) => t.caType === activeType) || null;

    /* Why the list is empty, in the operator's terms. */
    const emptyNote = () => {
        if (loading) return "Loading…";
        if (error) return "";
        if (!summary?.file) return "No Ex-Entitlement file is stored for this date.";
        if (summary.importStatus === "IMPORTING") {
            return "The file's rows are still being imported. This list fills in once the file shows as Ready.";
        }
        if (summary.importStatus === "FAILED") {
            return "This file's rows could not be imported, so its contents cannot be listed.";
        }
        return "This file holds no corporate action rows.";
    };

    const openModule = (type, event) =>
        navigate(MODULE_PATH[type.module], {
            state: event
                ? { tab: "manual", caFill: caFillFromEvent(event) }
                : { tab: "file", caType: type.module },
        });

    return (
        <div className="temp-transaction-card">
            <h3>Corporate actions in this file</h3>
            {summary?.file ? <p className="cm-sub">Entitlement file: {summary.file.fileName}</p> : null}

            {error ? (
                <div className="cm-verdict bad" role="alert">
                    {error}
                </div>
            ) : null}

            {types.length === 0 ? (
                <p className="cm-empty">{emptyNote()}</p>
            ) : (
                <>
                    <div className="txn-tabs">
                        <div className="txn-tabs-list" role="tablist">
                            {types.map((type) => (
                                <button
                                    key={type.caType}
                                    type="button"
                                    role="tab"
                                    aria-selected={activeType === type.caType}
                                    className={`txn-tab ${activeType === type.caType ? "active" : ""}`}
                                    onClick={() => setActiveType(type.caType)}
                                >
                                    {type.label}
                                    <span className="ca-summary-count">{type.events.length}</span>
                                </button>
                            ))}
                        </div>
                    </div>

                    {current ? (
                        <>
                            <div className="ca-summary-bar">
                                <p>
                                    {current.module
                                        ? `${current.events.length} ${current.label} event(s) in this file.`
                                        : `${current.label} has no module yet, so these cannot be applied.`}
                                </p>
                                {current.module ? (
                                    <button type="button" className="cm-primary" onClick={() => openModule(current)}>
                                        Apply all
                                    </button>
                                ) : null}
                            </div>

                            <div className="data-table-wrap">
                                <table className="data-table data-table--spread">
                                    <thead>
                                        <tr>
                                            <th className="wrap">Security</th>
                                            <th className="date">Ex date</th>
                                            <th className="date">Record date</th>
                                            <th>Ratio</th>
                                            <th className="num">Accounts</th>
                                            <th className="status">Status</th>
                                            <th className="action">Apply</th>
                                        </tr>
                                    </thead>
                                    <tbody>
                                        {/*
                                          * The position is part of the key because one security can be
                                          * in a file more than once on the same date — a demerger into
                                          * four new companies is four rows of one ISIN and one record
                                          * date. Without it those rows share a key, and React leaves
                                          * them on screen when the operator moves to another tab.
                                          */}
                                        {current.events.map((event, index) => (
                                            <tr key={`${event.isin}-${event.recordDate}-${index}`}>
                                                <td className="wrap">
                                                    <strong>{event.isinName || event.isin}</strong>
                                                    {event.newIsinName ? (
                                                        <span className="ca-summary-sub"> → {event.newIsinName}</span>
                                                    ) : null}
                                                </td>
                                                <td className="date">{event.exDate || "—"}</td>
                                                <td className="date">{event.recordDate || "—"}</td>
                                                <td>{event.ratio || "—"}</td>
                                                <td className="num">{event.accounts}</td>
                                                <td className="status">
                                                    <StatusBadge tone={stageBadge(event.stage, current.module)[0]}>
                                                        {stageBadge(event.stage, current.module)[1]}
                                                    </StatusBadge>
                                                </td>
                                                <td className="action">
                                                    <button
                                                        type="button"
                                                        className="btn-action"
                                                        disabled={!current.module}
                                                        title={
                                                            current.module
                                                                ? `Open this ${current.label} with its details filled in`
                                                                : `${current.label} is not available yet`
                                                        }
                                                        onClick={() => openModule(current, event)}
                                                    >
                                                        Apply
                                                    </button>
                                                </td>
                                            </tr>
                                        ))}
                                    </tbody>
                                </table>
                            </div>

                            {summary.truncated ? (
                                <p className="cm-sub">
                                    Only the first events in this file are listed. Tell the developers if you see this.
                                </p>
                            ) : null}
                        </>
                    ) : null}
                </>
            )}
        </div>
    );
};

/**
 * Corporate Actions -> Custodian Upload.
 *
 * Two custodian files per date, each mapped and stored on its own:
 *   - Entitlement ("EX Entitlement Vs Benefit Collection combo"), read by Split / Bonus / Dividend.
 *   - Allocation ("Corporate Benefit Collection"), stored for the modules to read.
 */
const CustodianUploadPage = () => {
    const [businessDate, setBusinessDate] = useState(todayIso);
    /* Which cards are mid-upload / mid-remove; the Date picker is locked while any is. */
    const [busyKinds, setBusyKinds] = useState({});

    const onBusyChange = React.useCallback(
        (kind, busy) => setBusyKinds((prev) => (prev[kind] === busy ? prev : { ...prev, [kind]: busy })),
        [],
    );
    const anyBusy = Object.values(busyKinds).some(Boolean);

    /* Each card's latest upload or removal, passed to its Previous Uploads table. */
    const [fileChanges, setFileChanges] = useState({});
    const onFileChange = React.useCallback((kind, change) => setFileChanges((prev) => ({ ...prev, [kind]: change })), []);

    /* Read once; the progress bars and the list below them show the same file. */
    const entitlement = useEntitlementSummary(businessDate, fileChanges.entitlement);

    return (
        <MainLayout title="Custodian Upload">
            <div className="temp-transaction-container txn-ops">
                <div className="txo-tracker-bar txo-tracker-bar--static">
                    <label className="cm-date">
                        <span>Date</span>
                        <input
                            type="date"
                            value={businessDate}
                            onChange={(e) => e.target.value && setBusinessDate(e.target.value)}
                            disabled={anyBusy}
                        />
                    </label>
                </div>

                {/* Each card in its own column, as on Transaction Upload, so the
                    card-after-card top margin does not push the right one down. */}
                <div className="cm-split">
                    <div className="cm-col">
                        <CustodianFileCard
                            kind="entitlement"
                            title="Custodian Ex-Entitlement File"
                            listHeading="Custodian entitlement file"
                            profileType={PROFILE_TYPE.CUSTODY_CORP_ACTION}
                            businessDate={businessDate}
                            onBusyChange={onBusyChange}
                            onFileChange={onFileChange}
                        />
                    </div>
                    <div className="cm-col">
                        <CustodianFileCard
                            kind="allocation"
                            title="Custodian Benefit Collection File"
                            listHeading="Custodian allocation file (Corporate Benefit Collection)"
                            profileType={PROFILE_TYPE.CUSTODY_CORP_ALLOCATION}
                            businessDate={businessDate}
                            onBusyChange={onBusyChange}
                            onFileChange={onFileChange}
                        />
                    </div>
                </div>

                <CaProgressPanel {...entitlement} />

                <EntitlementSummary {...entitlement} />

                <PreviousUploads
                    kind="entitlement"
                    title="Previous Custodian Ex-Entitlement File Uploads"
                    change={fileChanges.entitlement}
                />
                <PreviousUploads
                    kind="allocation"
                    title="Previous Custodian Benefit Collection File Uploads"
                    change={fileChanges.allocation}
                />
            </div>
        </MainLayout>
    );
};

export default CustodianUploadPage;
