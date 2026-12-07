/**
 * Where every corporate action of a custodian file stands, for many securities
 * at once.
 *
 * The Split, Bonus and Dividend pages each work one event's stage out from
 * their own tables (splitStage / bonusStage / dividendStage). The Custodian
 * Upload screen needs the same answer for every event in the file, and one
 * Ex-Entitlement file can hold hundreds of dividends, so asking once per
 * security is not affordable. These functions ask the same questions of a whole
 * module at once and apply the same rules:
 *
 *   RECEIVABLE — some accounts of the event are still Receivable
 *   RECEIVED   — the event is applied, with nothing left Receivable
 *   NEW        — neither, so it has not been started
 *   UNKNOWN    — the file's ratio could not be read, so the event cannot be
 *                matched against what we have stored
 *
 * Every query names both the ISINs and the record dates being asked about. The
 * ISINs keep one query's result bounded by the batch asked for; the dates keep
 * a security's whole history out of it. ZCQL caps rows, so an unbounded read
 * would quietly come back short and report an applied event as not started.
 *
 * Each function takes the file's events and returns one stage per event, in the
 * same order.
 */

import { SPLIT_STATUS } from "../analytics/splitPreviewCalc.js";
import { BONUS_STATUS } from "../analytics/bonusAccountRows.js";
import { DIVIDEND_STATUS } from "../analytics/dividendAccountRows.js";

const escSql = (v) => String(v ?? "").replace(/'/g, "''");

/** ISINs are asked about in batches, so one query's result stays small. */
const ISIN_CHUNK = 40;
/** A guard, not a working limit: a chunk this size cannot plausibly reach it. */
const ROW_LIMIT = 300;

export const STAGE = {
  NEW: "NEW",
  RECEIVABLE: "RECEIVABLE",
  RECEIVED: "RECEIVED",
  UNKNOWN: "UNKNOWN",
};

/**
 * "10:1", "10 : 1" or "10/1" → { propose: 10, held: 1 }; null when it is not
 * two positive numbers. The custodian file writes its ratio as Propose : Held,
 * the same convention compareCustodian.js reads.
 */
export const ratioParts = (text) => {
  const m = /^\s*(\d+(?:\.\d+)?)\s*[:/]\s*(\d+(?:\.\d+)?)\s*$/.exec(String(text || ""));
  if (!m) return null;
  const propose = Number(m[1]);
  const held = Number(m[2]);
  return propose > 0 && held > 0 ? { propose, held } : null;
};

/** Datastore returns an empty date as null or the text "null". */
const dateOf = (v) => (v && v !== "null" ? String(v).slice(0, 10) : "");

const eventKey = (isin, recordDate) => `${String(isin || "").trim()}|${recordDate}`;
const ratioKey = (isin, recordDate, r1, r2) => `${eventKey(isin, recordDate)}|${Number(r1)}|${Number(r2)}`;

const quoted = (values) => values.map((v) => `'${escSql(v)}'`).join(", ");

/**
 * Run `build(isins, dates)` once per batch of ISINs and return every row,
 * unwrapped from ZCQL's { <table>: row } shape.
 */
const queryChunks = async (zcql, table, isins, dates, build) => {
  const rows = [];
  const dateList = quoted(dates);
  for (let i = 0; i < isins.length; i += ISIN_CHUNK) {
    const isinList = quoted(isins.slice(i, i + ISIN_CHUNK));
    const batch = (await zcql.executeZCQLQuery(`${build(isinList, dateList)} LIMIT ${ROW_LIMIT}`)) || [];
    if (batch.length >= ROW_LIMIT) {
      console.warn(`[eventStage] ${table} hit the ${ROW_LIMIT}-row guard; some stages may be wrong.`);
    }
    for (const row of batch) rows.push(row[table] || row);
  }
  return rows;
};

/** What every lookup needs from the events: the ISINs and the record dates. */
const scopeOf = (events) => ({
  isins: [...new Set(events.map((e) => String(e.isin || "").trim()).filter(Boolean))],
  dates: [...new Set(events.map((e) => e.recordDate).filter(Boolean))],
});

/**
 * Split. Applied events live in the Split table, matched on ISIN, ratio and
 * record date, with Issue_Date standing in on rows saved before Record_Date
 * existed. Accounts waiting to be confirmed live in Split_Account.
 * On the Split page Ratio1 is "for every held" and Ratio2 is "investor gets".
 */
const splitStages = async (zcql, events) => {
  const { isins, dates } = scopeOf(events);
  if (!isins.length || !dates.length) return events.map(() => STAGE.UNKNOWN);

  const COLUMNS = "ISIN, Record_Date, Issue_Date, Ratio1, Ratio2";
  const appliedRows = [
    ...(await queryChunks(zcql, "Split", isins, dates, (i, d) =>
      `SELECT ${COLUMNS} FROM Split WHERE ISIN IN (${i}) AND Record_Date IN (${d})`)),
    ...(await queryChunks(zcql, "Split", isins, dates, (i, d) =>
      `SELECT ${COLUMNS} FROM Split WHERE ISIN IN (${i}) AND Issue_Date IN (${d})`)),
  ];
  const applied = new Set(
    appliedRows.map((r) =>
      ratioKey(r.ISIN, dateOf(r.Record_Date) || dateOf(r.Issue_Date), r.Ratio1, r.Ratio2),
    ),
  );

  const receivableRows = await queryChunks(zcql, "Split_Account", isins, dates, (i, d) => `
    SELECT ISIN, Record_Date, Ratio1, Ratio2, COUNT(ROWID) AS Accounts FROM Split_Account
    WHERE Status = '${SPLIT_STATUS.RECEIVABLE}' AND ISIN IN (${i}) AND Record_Date IN (${d})
    GROUP BY ISIN, Record_Date, Ratio1, Ratio2`);
  const receivable = new Set(
    receivableRows.map((r) => ratioKey(r.ISIN, dateOf(r.Record_Date), r.Ratio1, r.Ratio2)),
  );

  return events.map((event) => {
    const ratio = ratioParts(event.ratio);
    if (!ratio) return STAGE.UNKNOWN;
    const key = ratioKey(event.isin, event.recordDate, ratio.held, ratio.propose);
    if (receivable.has(key)) return STAGE.RECEIVABLE;
    return applied.has(key) ? STAGE.RECEIVED : STAGE.NEW;
  });
};

/**
 * Bonus. Bonus_Record holds both kinds of row: the event row (no account code)
 * marks the bonus applied, the account rows carry the Receivable status. Rows
 * saved before Record_Date existed carry the record date in ExDate. Whether a
 * bonus is applied does not depend on its ratio, matching isBonusApplied.
 * On the Bonus page Ratio1 is the bonus shares and Ratio2 is "for every held".
 */
const bonusStages = async (zcql, events) => {
  const { isins, dates } = scopeOf(events);
  if (!isins.length || !dates.length) return events.map(() => STAGE.UNKNOWN);

  const COLUMNS = "ISIN, Record_Date, ExDate";
  const appliedRows = [
    ...(await queryChunks(zcql, "Bonus_Record", isins, dates, (i, d) =>
      `SELECT ${COLUMNS} FROM Bonus_Record
       WHERE WS_Account_code IS NULL AND ISIN IN (${i}) AND Record_Date IN (${d})`)),
    ...(await queryChunks(zcql, "Bonus_Record", isins, dates, (i, d) =>
      `SELECT ${COLUMNS} FROM Bonus_Record
       WHERE WS_Account_code IS NULL AND ISIN IN (${i}) AND ExDate IN (${d})`)),
  ];
  const applied = new Set(
    appliedRows.map((r) => eventKey(r.ISIN, dateOf(r.Record_Date) || dateOf(r.ExDate))),
  );

  const receivableRows = await queryChunks(zcql, "Bonus_Record", isins, dates, (i, d) => `
    SELECT ISIN, Record_Date, Ratio1, Ratio2, COUNT(ROWID) AS Accounts FROM Bonus_Record
    WHERE WS_Account_code IS NOT NULL AND Status = '${BONUS_STATUS.RECEIVABLE}'
      AND ISIN IN (${i}) AND Record_Date IN (${d})
    GROUP BY ISIN, Record_Date, Ratio1, Ratio2`);
  const receivable = new Set(
    receivableRows.map((r) => ratioKey(r.ISIN, dateOf(r.Record_Date), r.Ratio1, r.Ratio2)),
  );

  return events.map((event) => {
    const ratio = ratioParts(event.ratio);
    if (!ratio) return STAGE.UNKNOWN;
    if (receivable.has(ratioKey(event.isin, event.recordDate, ratio.propose, ratio.held))) {
      return STAGE.RECEIVABLE;
    }
    return applied.has(eventKey(event.isin, event.recordDate)) ? STAGE.RECEIVED : STAGE.NEW;
  });
};

/**
 * Dividend. The Dividend table holds one master row per applied dividend and
 * Dividend_Record one row per account. Both name the column RecordDate, without
 * the underscore the other two modules use. A dividend is matched on ISIN and
 * record date alone; its rate is not part of the identity.
 */
const dividendStages = async (zcql, events) => {
  const { isins, dates } = scopeOf(events);
  if (!isins.length || !dates.length) return events.map(() => STAGE.UNKNOWN);

  const appliedRows = await queryChunks(zcql, "Dividend", isins, dates, (i, d) =>
    `SELECT ISIN, RecordDate FROM Dividend WHERE ISIN IN (${i}) AND RecordDate IN (${d})`);
  const applied = new Set(appliedRows.map((r) => eventKey(r.ISIN, dateOf(r.RecordDate))));

  const receivableRows = await queryChunks(zcql, "Dividend_Record", isins, dates, (i, d) => `
    SELECT ISIN, RecordDate, COUNT(ROWID) AS Accounts FROM Dividend_Record
    WHERE Status = '${DIVIDEND_STATUS.RECEIVABLE}' AND ISIN IN (${i}) AND RecordDate IN (${d})
    GROUP BY ISIN, RecordDate`);
  const receivable = new Set(receivableRows.map((r) => eventKey(r.ISIN, dateOf(r.RecordDate))));

  return events.map((event) => {
    const key = eventKey(event.isin, event.recordDate);
    if (receivable.has(key)) return STAGE.RECEIVABLE;
    return applied.has(key) ? STAGE.RECEIVED : STAGE.NEW;
  });
};

const STAGE_READERS = { split: splitStages, bonus: bonusStages, dividend: dividendStages };

/**
 * One stage per event, in the order given. A module with no corporate action
 * screen of its own (buyback, and merger and demerger until they read the
 * custodian file) has nothing to compare against, so every event is UNKNOWN.
 *
 * @param {object}   zcql    Catalyst ZCQL handle
 * @param {string}   module  split | bonus | dividend
 * @param {object[]} events  { isin, recordDate, ratio } each
 * @returns {Promise<string[]>}
 */
export const readEventStages = async (zcql, module, events) => {
  if (!events?.length) return [];
  const read = STAGE_READERS[module];
  return read ? read(zcql, events) : events.map(() => STAGE.UNKNOWN);
};
