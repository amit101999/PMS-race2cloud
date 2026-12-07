/**
 * Running one corporate action over several securities.
 *
 * The File upload tab drives exactly the endpoints the Manual tab drives, once
 * per security, in the same order. Nothing here works out what a split or a
 * bonus does to a holding — that stays on the server, in one place, so a batch
 * of one security gives the same result as doing it by hand.
 *
 * Only Split and Bonus are driven this way. They share one two-stage custodian
 * check; the other modules do not.
 */

import { BASE_URL } from "../../constant";
import { effectiveDateFrom, parseRatio } from "./caFill";

/**
 * What differs between the two modules: the name of the apply endpoint, and
 * where that module reports the progress of its holdings rebuild.
 */
const MODULE_API = {
  split: {
    apply: "add",
    jobStatus: (name) => `split/job-status?key=${encodeURIComponent(name)}`,
  },
  bonus: {
    apply: "apply",
    jobStatus: (name) => `bonus/apply-progress?key=${encodeURIComponent(name)}`,
  },
};

/** Which corporate actions can be run over several securities at once. */
export const canRunBatch = (caType) => Boolean(MODULE_API[caType]);

/**
 * The stages of a batch, in the order they run. The two that write are the same
 * two the operator confirms one at a time on the Manual tab.
 */
export const BATCH_STAGES = [
  {
    key: "check",
    label: "Fetch and compare with the Ex-Entitlement file",
    button: "Fetch and compare",
    writes: false,
    reports: "entitlement",
  },
  {
    key: "receivable",
    label: "Send as Receivable",
    button: "Send as Receivable",
    writes: true,
    confirmWord: "SEND",
    confirmNote: "This records the shares as receivable for every client account listed above.",
  },
  {
    key: "benefit",
    label: "Compare with the Benefit Collection file",
    button: "Compare with Benefit Collection",
    writes: false,
    reports: "benefit",
  },
  {
    key: "apply",
    label: "Confirm & Apply",
    button: "Confirm & Apply",
    writes: true,
    confirmWord: "APPLY",
    confirmNote: "This updates client holdings. There is no way to undo a batch in one step.",
  },
];

/**
 * The ratio as each page stores it. The custodian file writes Propose : Held,
 * and the two pages number those boxes in opposite order, so this is the one
 * place that difference is written down.
 */
const RATIO_FOR = {
  split: ({ investorGets, forEvery }) => ({ ratio1: Number(forEvery), ratio2: Number(investorGets) }),
  bonus: ({ investorGets, forEvery }) => ({ ratio1: Number(investorGets), ratio2: Number(forEvery) }),
};

/** The body every step of both modules takes, the same one the Manual tab sends. */
export const stepBody = (caType, event, securityCode) => ({
  isin: event.isin,
  securityCode: securityCode || "",
  securityName: event.isinName || "",
  ...RATIO_FOR[caType](parseRatio(event.ratio)),
  recordDate: event.recordDate,
  effectiveDate: effectiveDateFrom(event.exDate, event.recordDate),
});

const post = async (path, body) => {
  const res = await fetch(`${BASE_URL}/${path}`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
  });
  const data = await res.json().catch(() => ({}));
  if (!res.ok || data.success === false) {
    // The code is kept: some refusals mean "already in that state", not "failed".
    throw Object.assign(new Error(data.message || `Request failed (${res.status}).`), { code: data.code });
  }
  return data;
};

const JOB_POLL_MS = 5000;
/** A large split fans out into many rebuild jobs, so give one plenty of room. */
const JOB_TIMEOUT_MS = 45 * 60 * 1000;

/**
 * Wait for one security's holdings rebuild to finish before the next security
 * starts, so two rebuilds never run over the same client accounts at once.
 */
const waitForJob = async (caType, jobName) => {
  const startedMs = Date.now();
  for (;;) {
    await new Promise((resolve) => setTimeout(resolve, JOB_POLL_MS));
    const res = await fetch(`${BASE_URL}/${MODULE_API[caType].jobStatus(jobName)}`);
    const data = await res.json().catch(() => ({}));
    const status = String(data?.status || "").toUpperCase();
    if (status === "COMPLETED" || status === "COMPLETED_WITH_ERRORS") return;
    if (status === "ERROR") throw new Error("The holdings rebuild for this security failed.");
    if (Date.now() - startedMs > JOB_TIMEOUT_MS) {
      throw new Error("The holdings rebuild is still running. Check the bell before applying any more.");
    }
  }
};

/** "18 of 20 accounts match" — the headline of one comparison. */
const comparisonNote = (counts) => {
  const total = Number(counts?.total) || 0;
  const matched = Number(counts?.matched) || 0;
  if (!total) return "The custodian file lists no accounts for this security.";
  const differences = total - matched;
  return differences === 0
    ? `All ${total} accounts match.`
    : `${matched} of ${total} accounts match, ${differences} to check.`;
};

/** One stage for one security. Throws when that security cannot go on. */
const runOne = async (caType, stageKey, row) => {
  const body = stepBody(caType, row.event, row.securityCode);

  if (stageKey === "check" || stageKey === "benefit") {
    const path = stageKey === "check" ? "compare-custodian" : "compare-benefit";
    const data = await post(`${caType}/${path}`, body);
    return {
      // Kept under this stage's own key: the other comparison stage has one too.
      reports: data.reportKey ? { [stageKey]: data.reportKey } : {},
      downloadUrl: data.downloadUrl || "",
      note: comparisonNote(data.counts),
      warnings: data.warnings || [],
    };
  }

  if (stageKey === "receivable") {
    try {
      await post(`${caType}/send-receivable`, body);
      return { note: "Sent as receivable." };
    } catch (error) {
      /*
       * Someone had already sent this one, by hand or in an earlier run. The
       * accounts are in exactly the state this step wanted, so the security
       * stays in the batch instead of being dropped from the steps that follow.
       */
      if (error.code !== "ALREADY_SENT") throw error;
      return { note: "Was already receivable; left as it is." };
    }
  }

  const data = await post(`${caType}/${MODULE_API[caType].apply}`, body);
  if (data.alreadyApplied) return { note: "Was already applied; nothing changed." };
  if (data.catalystJobName) await waitForJob(caType, data.catalystJobName);
  return { note: "Applied." };
};

/**
 * Run one stage over the securities still in the batch, one at a time.
 *
 * A security that fails drops out of the stages that follow and is listed at
 * the end; the rest carry on, which is how an operator works through them by
 * hand. `onRow` is called as each security starts and again as it finishes, so
 * the screen fills in as the run goes rather than all at once.
 *
 * @param {string}   caType  split | bonus
 * @param {string}   stageKey
 * @param {object[]} rows    the batch, each { event, securityCode, failed }
 * @param {function} onRow   (isin, patch) => void
 */
export const runStage = async (caType, stageKey, rows, onRow) => {
  for (const row of rows) {
    if (row.failed) continue;
    onRow(row.event.isin, { running: true, note: "Running…" });
    try {
      const result = await runOne(caType, stageKey, row);
      onRow(row.event.isin, { running: false, done: stageKey, ...result });
    } catch (error) {
      onRow(row.event.isin, { running: false, failed: true, note: error.message });
    }
  }
};

/**
 * One report covering every security that produced one at this stage. The
 * per-security reports stay where they are; this is an extra file.
 */
export const mergeReports = async (caType, stage, keys) =>
  post(`${caType}/history/merge`, { stage, keys });
