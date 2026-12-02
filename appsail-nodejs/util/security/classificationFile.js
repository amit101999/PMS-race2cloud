import { Readable } from "stream";
import csvParser from "csv-parser";

// Same limit as the Asset_Class and Fund_Sector columns (varchar 100).
export const CLASSIFICATION_MAX = 100;

const FIELDS = [
  { key: "assetClass", label: "Asset Class" },
  { key: "fundSector", label: "Fund Sector" },
];

const HEADER_KEYS = {
  isin: "isin",
  securityname: "securityName",
  securitycode: "securityCode",
  assetclass: "assetClass",
  fundsector: "fundSector",
};

/** A problem with the whole file, safe to show to the operator. */
export class ClassificationFileError extends Error {}

/* Excel's plain "CSV" option saves in the Windows encoding, not UTF-8. */
const decode = (buffer) => {
  try {
    return new TextDecoder("utf-8", { fatal: true }).decode(buffer);
  } catch {
    return new TextDecoder("windows-1252").decode(buffer);
  }
};

/**
 * Reads the uploaded CSV. Returns one entry per filled line:
 * { line, isin, securityName, securityCode, assetClass, fundSector, extraCells }
 * The name and code are only used to show a skipped row to the operator.
 */
export const parseClassificationCsv = (buffer) =>
  new Promise((resolve, reject) => {
    const rows = [];
    let headerKeys = null;
    let line = 1;

    Readable.from([decode(buffer)])
      .pipe(
        csvParser({
          mapHeaders: ({ header }) =>
            HEADER_KEYS[header.toLowerCase().replace(/[^a-z]/g, "")] || `other:${header}`,
        }),
      )
      .on("headers", (headers) => {
        headerKeys = headers;
      })
      .on("data", (row) => {
        line++;
        if (Object.values(row).every((value) => !String(value).trim())) return;
        rows.push({
          line,
          isin: String(row.isin ?? "").trim().toUpperCase(),
          securityName: String(row.securityName ?? "").trim(),
          securityCode: String(row.securityCode ?? "").trim(),
          assetClass: String(row.assetClass ?? "").trim(),
          fundSector: String(row.fundSector ?? "").trim(),
          // csv-parser names cells beyond the last heading _<index>.
          extraCells: Object.entries(row).some(
            ([key, value]) => /^_\d+$/.test(key) && String(value).trim(),
          ),
        });
      })
      .on("error", reject)
      .on("end", () => {
        if (!headerKeys) {
          return reject(new ClassificationFileError("The file is empty."));
        }
        const repeatedHeading = Object.values(HEADER_KEYS).some(
          (key) => headerKeys.filter((h) => h === key).length > 1,
        );
        if (repeatedHeading) {
          return reject(
            new ClassificationFileError("Each heading can appear only once in the heading row."),
          );
        }
        if (!headerKeys.includes("isin")) {
          return reject(new ClassificationFileError("The file has no ISIN column."));
        }
        if (!FIELDS.some((f) => headerKeys.includes(f.key))) {
          return reject(
            new ClassificationFileError("The file has neither an Asset Class nor a Fund Sector column."),
          );
        }
        if (rows.length === 0) {
          return reject(new ClassificationFileError("The file has no rows under the headings."));
        }
        resolve(rows);
      });
  });

/**
 * Compares the file with the saved securities. Nothing is saved here.
 * Returns { changes, unchanged, skipped, warnings }; each skipped row carries its
 * own data and every reason it was skipped. A blank cell keeps the
 * saved value, so a half-filled file cannot erase data.
 */
export const planClassificationChanges = (rows, securities) => {
  const securityByIsin = new Map(securities.map((s) => [s.isin.toUpperCase(), s]));
  const skipped = [];
  const skip = ({ extraCells, ...row }, reasons) => skipped.push({ ...row, reasons });
  const rowsByIsin = new Map();

  for (const row of rows) {
    const reasons = rowProblems(row, securityByIsin);
    if (reasons.length > 0) {
      skip(row, reasons);
      continue;
    }
    if (!rowsByIsin.has(row.isin)) rowsByIsin.set(row.isin, []);
    rowsByIsin.get(row.isin).push(row);
  }

  const changes = [];
  let unchanged = 0;
  for (const [isin, sameIsinRows] of rowsByIsin) {
    const [first] = sameIsinRows;
    const conflicting = sameIsinRows.some(
      (r) => r.assetClass !== first.assetClass || r.fundSector !== first.fundSector,
    );
    if (conflicting) {
      for (const r of sameIsinRows) {
        const otherLines = sameIsinRows.filter((other) => other !== r).map((other) => other.line);
        const where = `${otherLines.length > 1 ? "rows" : "row"} ${otherLines.join(", ")}`;
        skip(r, [
          `This ISIN is also in ${where}, and the values are not all the same. Keep only one row for it.`,
        ]);
      }
      continue;
    }

    const saved = securityByIsin.get(isin);
    const assetClass = first.assetClass || saved.assetClass;
    const fundSector = first.fundSector || saved.fundSector;
    if (assetClass === saved.assetClass && fundSector === saved.fundSector) {
      unchanged++;
      continue;
    }
    changes.push({
      rowId: saved.rowId,
      isin: saved.isin,
      securityName: saved.securityName,
      assetClass,
      fundSector,
      oldAssetClass: saved.assetClass,
      oldFundSector: saved.fundSector,
    });
  }

  skipped.sort((a, b) => a.line - b.line);
  return { changes, unchanged, skipped, warnings: spellingWarnings(changes, securities) };
};

const rowProblems = (row, securityByIsin) => {
  const reasons = [];

  if (!row.isin) {
    reasons.push("ISIN is blank. Enter the ISIN of the security.");
  } else if (row.isin === "NULL") {
    // The CASH row's ISIN is the text "null".
    reasons.push("CASH cannot be updated from a file. Use the update card above.");
  } else if (!securityByIsin.has(row.isin)) {
    reasons.push("This ISIN is not in the Security Master. Check the ISIN for a typing mistake.");
  }

  if (row.extraCells) {
    reasons.push(
      "This row has more cells than the heading row. If a value contains a comma, put it in double quotes.",
    );
  }

  for (const { key, label } of FIELDS) {
    const length = row[key].length;
    if (length > CLASSIFICATION_MAX) {
      reasons.push(`${label} has ${length} characters. The limit is ${CLASSIFICATION_MAX}.`);
    }
  }
  return reasons;
};

/* Values that would differ only in capital letters once the file is applied. */
const spellingWarnings = (changes, securities) => {
  const changeByRowId = new Map(changes.map((c) => [c.rowId, c]));
  const warnings = [];

  for (const { key, label } of FIELDS) {
    const spellings = new Map();
    for (const security of securities) {
      const value = (changeByRowId.get(security.rowId) || security)[key];
      if (!value) continue;
      const lower = value.toLowerCase();
      if (!spellings.has(lower)) spellings.set(lower, new Set());
      spellings.get(lower).add(value);
    }
    for (const [lower, values] of spellings) {
      const inFile = changes.some((c) => c[key].toLowerCase() === lower);
      if (inFile && values.size > 1) {
        warnings.push(`${label} is spelled in different ways: ${[...values].join(", ")}`);
      }
    }
  }
  return warnings;
};
