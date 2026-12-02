import {
  CLASSIFICATION_MAX,
  ClassificationFileError,
  parseClassificationCsv,
  planClassificationChanges,
} from "../../util/security/classificationFile.js";

const esc = (s) => String(s ?? "").replace(/'/g, "''");
const SECURITY_LIST_BATCH = 270;
const CLASSIFICATION_UPDATE_BATCH = 100;

/** All securities from Security_List, deduped by ISIN, sorted by name. */
const fetchSecurities = async (zcql) => {
  const raw = [];
  let offset = 0;

  while (true) {
    const rows = await zcql.executeZCQLQuery(`
      SELECT ROWID, ISIN, Security_Code, Security_Name, Asset_Class, Fund_Sector
      FROM Security_List
      WHERE ISIN IS NOT NULL
      ORDER BY ISIN ASC, ROWID ASC
      LIMIT ${SECURITY_LIST_BATCH} OFFSET ${offset}
    `);

    if (!rows?.length) break;

    for (const r of rows) {
      const s = r.Security_List || r;
      const isin = String(s.ISIN ?? "").trim();
      if (!isin) continue;
      raw.push({
        rowId: String(s.ROWID),
        isin,
        securityCode: String(s.Security_Code ?? "").trim(),
        securityName: String(s.Security_Name ?? "").trim(),
        assetClass: String(s.Asset_Class ?? "").trim(),
        fundSector: String(s.Fund_Sector ?? "").trim(),
      });
    }

    if (rows.length < SECURITY_LIST_BATCH) break;
    offset += SECURITY_LIST_BATCH;
  }

  const seen = new Set();
  const data = [];
  for (const row of raw) {
    if (seen.has(row.isin)) continue;
    seen.add(row.isin);
    data.push(row);
  }

  data.sort((a, b) =>
    (a.securityName || a.isin).localeCompare(b.securityName || b.isin),
  );

  return data;
};

/**
 * GET /api/security/list
 * All securities from Security_List (deduped by ISIN, sorted by name) — used to
 * populate the Security Name and ISIN search dropdowns. Security_List only.
 */
export const getSecurityList = async (req, res) => {
  try {
    const data = await fetchSecurities(req.catalystApp.zcql());

    return res.json({ data });
  } catch (error) {
    console.error("Security list fetch error:", error);
    res.status(500).json({
      message: "Failed to fetch security list",
      error: error.message,
    });
  }
};

/**
 * GET /api/security/details?isin=...
 * Full record for one ISIN — every column Security_List carries, returned as-is
 * so the UI can render it dynamically. Security_List only.
 */
export const getSecurityDetails = async (req, res) => {
  try {
    const zcql = req.catalystApp.zcql();
    const isin = (req.query.isin || "").trim();

    if (!isin) {
      return res.status(400).json({ message: "isin is required" });
    }

    const rows = await zcql.executeZCQLQuery(
      `SELECT * FROM Security_List WHERE ISIN = '${esc(isin)}'`,
    );

    const records = (rows || []).map((r) => r.Security_List || r);

    if (records.length === 0) {
      return res.status(404).json({
        message: "No security found for the given ISIN",
        data: null,
        records: [],
        count: 0,
      });
    }

    return res.json({
      data: records[0],
      records,
      count: records.length,
    });
  } catch (error) {
    console.error("Security details fetch error:", error);
    res.status(500).json({
      message: "Failed to fetch security details",
      error: error.message,
    });
  }
};

/**
 * POST /api/security/classification   body: { rowId, assetClass, fundSector }
 * Saves Asset Class and Fund Sector on one security. An empty value clears the
 * column. The row is matched by ROWID because the CASH row's ISIN is the text
 * "null".
 */
export const updateSecurityClassification = async (req, res) => {
  const { rowId, assetClass, fundSector } = req.body || {};

  // ROWIDs are longer than a JS number can hold exactly, so only text is accepted.
  if (typeof rowId !== "string" || !/^\d+$/.test(rowId)) {
    return res.status(400).json({ message: "A valid security is required." });
  }
  // Both must be sent: a missing field must not clear a saved value.
  if (typeof assetClass !== "string" || typeof fundSector !== "string") {
    return res
      .status(400)
      .json({ message: "Asset Class and Fund Sector must both be sent as text." });
  }

  const assetClassValue = assetClass.trim();
  const fundSectorValue = fundSector.trim();
  if (
    assetClassValue.length > CLASSIFICATION_MAX ||
    fundSectorValue.length > CLASSIFICATION_MAX
  ) {
    return res.status(400).json({
      message: `Asset Class and Fund Sector can be at most ${CLASSIFICATION_MAX} characters each.`,
    });
  }

  try {
    const existing = await req.catalystApp
      .zcql()
      .executeZCQLQuery(
        `SELECT ROWID FROM Security_List WHERE ROWID = ${rowId} LIMIT 1`,
      );
    if (!existing?.length) {
      return res.status(404).json({ message: "Security not found." });
    }

    await req.catalystApp
      .datastore()
      .table("Security_List")
      .updateRow({
        ROWID: rowId,
        Asset_Class: assetClassValue || null,
        Fund_Sector: fundSectorValue || null,
      });

    return res.json({
      data: { rowId, assetClass: assetClassValue, fundSector: fundSectorValue },
    });
  } catch (error) {
    console.error("Security classification update error:", error);
    res.status(500).json({
      message: "Failed to update the security",
      error: error.message,
    });
  }
};

/* Reads the uploaded file and compares it with the saved securities. */
const planFromUpload = async (req) => {
  const file = req.files?.file;
  if (!file || Array.isArray(file)) {
    throw new ClassificationFileError("Choose one CSV file.");
  }
  if (!file.name.toLowerCase().endsWith(".csv")) {
    throw new ClassificationFileError("Only CSV files can be uploaded.");
  }
  const rows = await parseClassificationCsv(file.data);
  const securities = await fetchSecurities(req.catalystApp.zcql());
  return planClassificationChanges(rows, securities);
};

const failBulkUpdate = (res, error, message) => {
  if (error instanceof ClassificationFileError) {
    return res.status(400).json({ message: error.message });
  }
  console.error("Security bulk update error:", error);
  return res.status(500).json({ message, error: error.message });
};

/**
 * POST /api/security/classification/preview   multipart: file
 * What the file would change. Nothing is saved.
 */
export const previewClassificationFile = async (req, res) => {
  try {
    return res.json({ data: await planFromUpload(req) });
  } catch (error) {
    return failBulkUpdate(res, error, "Failed to check the file");
  }
};

/**
 * POST /api/security/classification/apply   multipart: file
 * Saves what the preview showed. The file is compared again here, so uploading
 * it again after a failure only saves the rows that are still different.
 */
export const applyClassificationFile = async (req, res) => {
  const saved = [];
  let total = 0;
  try {
    const { changes, skipped } = await planFromUpload(req);
    total = changes.length;
    const table = req.catalystApp.datastore().table("Security_List");

    for (let i = 0; i < changes.length; i += CLASSIFICATION_UPDATE_BATCH) {
      const batch = changes.slice(i, i + CLASSIFICATION_UPDATE_BATCH);
      await table.updateRows(
        batch.map((c) => ({
          ROWID: c.rowId,
          Asset_Class: c.assetClass || null,
          Fund_Sector: c.fundSector || null,
        })),
      );
      for (const { rowId, assetClass, fundSector } of batch) {
        saved.push({ rowId, assetClass, fundSector });
      }
    }

    return res.json({ data: { saved, skipped } });
  } catch (error) {
    return failBulkUpdate(
      res,
      error,
      `The update stopped after ${saved.length} of ${total} securities. Upload the same file again to save the rest.`,
    );
  }
};
