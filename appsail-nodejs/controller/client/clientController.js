const esc = (s) => String(s ?? "").replace(/'/g, "''");
const CLIENT_LIST_BATCH = 270;

/*
 * Catalyst's own bookkeeping columns and others the page does not need. Every other clientIds column goes to the
 * Client page, including PAN, Aadhaar and bank details: the operators
 * need them, and the page lets each user choose which columns to show.
 * ROWID is still selected for row keys; it is just not offered as a column.
 */
const SYSTEM_COLUMNS = [
  "CREATORID", "CREATEDTIME", "MODIFIEDTIME",
  // Used only by the CRM sync functions to find a record's rows.
  "CRM_Client_Id", "CRM_UCC_Id", "CRM_Enrollment_Id", "CRM_Nominee_Id",
  // Still in the table but not needed on the page. DOB repeats Date_Of_Birth.
  "User_Name", "DOB",
  "Account_Code", "Annual_Income", "Auto_Mail_Flag", "Ayan_Branch", "Bill_Group",
  "Client_Mother_s_Name", "Father_Husband_Name", "Gender", "Intermediary", "Group_Contact",
  "Nationality", "Net_Worth", "Place_Of_Birth", "Relationship_Mgr", "Village_Town_Area", "CP_Code",
  "Taxable", "Custodian", "Depository", "Account_Type", "Operation_Type", "Salutation", "Firm_Code",
  "WS_client_id", "Activation_Status", "Dividend_Account_No",
  "Second_Holder_Name", "Second_Holder_PAN", "Second_Holder_DOB", "Second_Holder_Aadhaar",
  "Second_Holder_Contact", "Second_Holder_Email", "Second_Holder_KYC_Status",
];

/** A clientIds row without the Catalyst system columns. */
const withoutSystemColumns = (row) => {
  const kept = { ...row };
  for (const column of SYSTEM_COLUMNS) delete kept[column];
  return kept;
};

/**
 * GET /api/client/list
 * Every client from the `clientIds` table (deduped by account code), with
 * every column except the system ones. `columns` lists those column names in
 * table order, so the page can offer them even when they are blank.
 */
export const getClientList = async (req, res) => {
  try {
    const zcql = req.catalystApp.zcql();
    const rows = [];
    const seen = new Set();
    let offset = 0;

    while (true) {
      const batch = await zcql.executeZCQLQuery(
        `SELECT * FROM clientIds ORDER BY WS_Account_code ASC, ROWID ASC LIMIT ${CLIENT_LIST_BATCH} OFFSET ${offset}`,
      );
      if (!batch?.length) break;

      for (const r of batch) {
        const row = r.clientIds || r;
        const code = String(row.WS_Account_code ?? "").trim();
        if (code && seen.has(code)) continue;
        if (code) seen.add(code);
        rows.push(withoutSystemColumns(row));
      }

      if (batch.length < CLIENT_LIST_BATCH) break;
      offset += CLIENT_LIST_BATCH;
    }

    // Collected across all rows, in first-seen order, so a column that is
    // blank on the first client is still offered.
    const columnSet = new Set();
    for (const row of rows) {
      for (const column of Object.keys(row)) {
        if (column !== "ROWID") columnSet.add(column);
      }
    }
    const columns = [...columnSet];

    return res.json({ data: rows, columns, count: rows.length });
  } catch (error) {
    console.error("Client list fetch error:", error);
    res.status(500).json({
      message: "Failed to fetch client list",
      error: error.message,
    });
  }
};

/**
 * GET /api/client/nominees?accountCode=
 * The nominees of the client that owns this account. A client's nominees are stored
 * once, so every account of the client returns the same list. Rows copied from the
 * old client master have no CRM id and are found by the client's PAN.
 */
export const getClientNominees = async (req, res) => {
  try {
    const zcql = req.catalystApp.zcql();
    const accountCode = String(req.query.accountCode || "").trim();
    if (!accountCode) {
      return res.status(400).json({ message: "accountCode is required" });
    }

    const clientRows = await zcql.executeZCQLQuery(
      `SELECT CRM_Client_Id, First_Holder_PAN FROM clientIds WHERE WS_Account_code = '${esc(accountCode)}' LIMIT 1`,
    );
    const client = clientRows?.[0]?.clientIds;
    if (!client) {
      return res.status(404).json({ message: "No client found for the given account code" });
    }

    const pan = String(client.First_Holder_PAN ?? "").trim().toUpperCase();
    const conditions = [];
    if (client.CRM_Client_Id) conditions.push(`CRM_Client_Id = '${esc(client.CRM_Client_Id)}'`);
    if (pan) conditions.push(`Client_PAN = '${esc(pan)}'`);
    if (conditions.length === 0) return res.json({ data: [] });

    const rows = await zcql.executeZCQLQuery(
      `SELECT * FROM Client_Nominees WHERE ${conditions.join(" OR ")} ORDER BY ROWID ASC`,
    );
    return res.json({ data: (rows || []).map((r) => withoutSystemColumns(r.Client_Nominees)) });
  } catch (error) {
    console.error("Client nominees fetch error:", error);
    res.status(500).json({ message: "Failed to fetch nominees", error: error.message });
  }
};

/**
 * Client master details for one account code from the `clientIds` table, with
 * every column except the system ones.
 */
export const getClientDetails = async (req, res) => {
  try {
    const zcql = req.catalystApp.zcql();
    const accountCode = (req.query.accountCode || "").trim();

    if (!accountCode) {
      return res.status(400).json({ message: "accountCode is required" });
    }

    const rows = await zcql.executeZCQLQuery(
      `SELECT * FROM clientIds WHERE WS_Account_code = '${esc(accountCode)}'`,
    );

    const records = (rows || []).map((r) => withoutSystemColumns(r.clientIds || r));

    if (records.length === 0) {
      return res.status(404).json({
        message: "No client found for the given account code",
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
    console.error("Client details fetch error:", error);
    res.status(500).json({
      message: "Failed to fetch client details",
      error: error.message,
    });
  }
};
