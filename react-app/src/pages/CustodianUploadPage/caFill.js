/**
 * The bridge between the custodian Ex-Entitlement file and the corporate
 * action pages.
 *
 * Custodian Upload lists what the file contains. Pressing Apply on one security
 * carries that row into the right module's Manual tab and fills the form in;
 * Apply all carries the whole type into its File upload tab. This file holds
 * the three small pieces both ends need: the summary request, the ratio
 * reading, and the one-shot navigation state.
 */

import { useEffect, useState } from "react";
import { useLocation, useNavigate } from "react-router-dom";

import { BASE_URL } from "../../constant";

/** Where each corporate action module lives, by the module name the server returns. */
export const MODULE_PATH = {
  split: "/split",
  bonus: "/bonus",
  dividend: "/dividend",
  demerger: "/demerger",
  merger: "/merger",
};

/**
 * What the Ex-Entitlement file holds, grouped by corporate action type.
 *
 * @param {string} [date]  yyyy-mm-dd; left out, the newest uploaded file is read.
 */
export async function fetchCaSummary(date) {
  const query = date ? `?date=${encodeURIComponent(date)}` : "";
  const res = await fetch(`${BASE_URL}/custodian-upload/summary${query}`);
  const body = await res.json().catch(() => ({}));
  if (!res.ok || !body.success) throw new Error(body.message || `Request failed (${res.status}).`);
  return body;
}

/**
 * The file's ratio column is headed "Ratio (Propose : Held)", so the left
 * number is what the investor gets and the right is what they must hold:
 * "10:1" is ten new shares for every one held.
 *
 * @returns {{ investorGets: string, forEvery: string }} empty strings when the
 *   cell is missing or not a pair, so the operator fills the boxes in by hand
 *   rather than being given a wrong guess.
 */
export function parseRatio(text) {
  const parts = String(text || "").split(/[:/]/);
  if (parts.length !== 2) return { investorGets: "", forEvery: "" };
  const [gets, held] = parts.map((p) => p.trim());
  const valid = (n) => /^\d+(\.\d+)?$/.test(n) && Number(n) > 0;
  if (!valid(gets) || !valid(held)) return { investorGets: "", forEvery: "" };
  return { investorGets: gets, forEvery: held };
}

/**
 * What goes into Effective Date, from the file's Ex Date.
 *
 * A corporate action cannot take effect before its record date, and a custodian
 * file sometimes carries an ex date a day or two earlier. An empty Effective
 * Date already means "use the record date", so an earlier ex date is dropped
 * rather than left to fail the security when it is applied.
 *
 * Dividend is the exception: its Ex Date is a field in its own right, not an
 * effective date, so that page keeps the file's value as it stands.
 */
export function effectiveDateFrom(exDate, recordDate) {
  if (!exDate || !recordDate) return exDate || "";
  return exDate >= recordDate ? exDate : "";
}

/** One event from the summary, in the shape the module pages fill their forms from. */
export function caFillFromEvent(event) {
  const { investorGets, forEvery } = parseRatio(event.ratio);
  return {
    isin: event.isin || "",
    securityName: event.isinName || "",
    newIsin: event.newIsin || "",
    newSecurityName: event.newIsinName || "",
    recordDate: event.recordDate || "",
    exDate: event.exDate || "",
    effectiveDate: effectiveDateFrom(event.exDate, event.recordDate),
    investorGets,
    forEvery,
    ratioText: event.ratio || "",
    // Dividend only; the other types leave this column empty.
    rate: event.dividendRate == null ? "" : String(event.dividendRate),
  };
}

/** The banner shown over a form that was filled in from the file. */
export const CA_FILL_NOTE =
  "Filled in from the custodian Ex-Entitlement file. Check the values, then press Fetch Affected Accounts.";

/**
 * The selection carried in from Custodian Upload, delivered once per navigation.
 *
 * It is cleared from history as soon as it is read, so refreshing the page or
 * going Back does not quietly fill the form in again. `location.key` changes on
 * every navigation, so pressing Apply a second time while already on the page
 * is picked up too.
 *
 * @returns {{ tab?: string, caType?: string, caFill?: object } | null}
 */
export function useCaNavState() {
  const location = useLocation();
  const navigate = useNavigate();
  const [carried, setCarried] = useState(null);

  useEffect(() => {
    if (!location.state) return;
    setCarried(location.state);
    navigate(location.pathname, { replace: true, state: null });
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [location.key]);

  return carried;
}
