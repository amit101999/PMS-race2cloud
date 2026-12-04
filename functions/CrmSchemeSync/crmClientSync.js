"use strict";

/**
 * Saves Zoho CRM records into `clientIds` (one row = one CRM Scheme Enrollment) and
 * each client's nominee subform into `Client_Nominees` (one row = one nominee).
 *
 * COPIED into CrmClientMasterSync, CrmUccSync, CrmSchemeEnrollmentSync,
 * CrmAccountGroupMasterSync, CrmDealSync and CrmSchemeSync (Catalyst deploys each
 * function on its own). Change all six copies together.
 *
 * - An enrollment event reads its client, UCC, deal and scheme (and the group with
 *   the client's PAN) from CRM and adds or updates the whole row.
 * - A client, UCC, group, deal or scheme event updates its own columns on the rows
 *   linked to it.
 * - Each column has one source module. Deal and scheme fields fill only the columns
 *   listed below, never a same-named column, so they cannot overwrite client data.
 * - An empty CRM field keeps the old value.
 * - A nominee removed in CRM is deleted from `Client_Nominees`.
 * - A field is saved only when its column exists, so a column added later starts
 *   filling without a code change when it has the CRM field's API name.
 *
 * Logs carry ids and field names only, never PAN, Aadhaar or other values.
 */

const TABLE = "clientIds";
const NOMINEE_TABLE = "Client_Nominees";
const CONNECTION = "zoho_crm_connection";
const CRM_BASE = "https://www.zohoapis.in/crm/v6";
const PAGE_SIZE = 270;
const CRM_TIMEOUT_MS = 20000;

/** catalyst column -> CRM field */
const CLIENT_FIELDS = {
  Client_name: "Name",
  Status: "Active_Inactive",
  Client_Status: "Client_Type",
  Residential_Status: "Residential_Status",
  Activation_Status: "Activation_Status",
  Account_Type: "Account_Type",
  Relationship_Mgr: "Owner",
  Address_1: "Address",
  City: "City",
  State: "State",
  Pin_Code: "Pin_Code",
  Country: "Country",
  Mobile_No: "Client_Phone",
  Email: "Email",
  Occupation: "Occupation",
  DP_Client_Id: "DP_Client_ID",
  MICR: "MICR",
  Client_Bank_Name: "Bank_Name",
  Client_Bank_Branch: "Bank_Branch",
  Client_Bank_Account_No: "Account_Number",
  Client_Bank_IFSC: "Bank_IFSC",
  Date_Of_Birth: "Date_Of_Birth",
  First_Holder_DOB: "Date_Of_Birth",
  Gender: "Gender",
  Father_Husband_Name: "Client_Father_s_Name",
  First_Holder_PAN: "Client_PAN_No",
  First_Holder_Aadhaar: "Client_Aadhar_No",
  Mode_Of_Holding: "Mode_of_Holding",
  Type_Of_Holding: "Type_Of_Holding",
  Secondary_Email: "Secondary_Email",
};

/** Client address fields saved together in one column, in this order. */
const CLIENT_ADDRESSES = {
  Corporate_Address: ["Corporate_Address", "Corporate_Town_Area", "Corporate_City", "Corporate_State", "Corporate_Country", "Corporate_Pincode"],
  Foreign_Address: ["Foreign_Address", "Foreign_Town_Area", "Foreign_City", "Foreign_State_Province", "Foreign_Country", "Foreign_Pin_Code"],
};

const UCC_FIELDS = {
  Actual_Code: "Name",
};

const ENROLLMENT_FIELDS = {
  Scheme_Code: "Scheme",
};

/** Account details that only the deal holds. */
const DEAL_FIELDS = {
  Agreement_Date: "Agreement_Date",
  Inception_Date: "Inception_Date",
  DP_Id: "DP_ID1",
  Bill_Group: "Bill_Group",
  Intermediary: "Intermediary",
  Operation_Type: "Operation_Type",
  Branch_Code: "Ayan_Branch1",
  Bank_Code: "PMS_Bank_Name",
  Bank_Account_Id: "PMS_Bank_Account_No",
  PMS: "PMS_Bank_Account_No",
  PIS: "Bank_2_Account_Number",
};

/** CRM Products module = schemes. */
const SCHEME_FIELDS = {
  Dividend_Account_No: "Dividend_Bank_Account",
};

const GROUP_FIELDS = {
  Group_Name: "Name",
  Group_Contact: "Contact",
};

const NOMINEE_FIELDS = {
  Nominee_Name: "Nominee_Name",
  Nominee_PAN: "Nominee_PAN",
  Nominee_Aadhar: "Nominee_Aadhar",
  Nominee_Relationship: "Nominee_Relationship",
  Nominee_Phone: "Nominee_Phone",
  Nominee_Email: "Nominee_Email",
  Nominee_Address: "Nominee_Address",
  Nominee_Weightage: "Weightage",
};

/** Columns that a same-named CRM field must never fill by itself. */
const RESERVED_COLUMNS = new Set([
  "ROWID", "CREATORID", "CREATEDTIME", "MODIFIEDTIME",
  "WS_client_id", "WS_Account_code", "CRM_Client_Id", "CRM_UCC_Id", "CRM_Enrollment_Id", "CRM_Nominee_Id", "Client_PAN",
  "Bank_Account_Id", "Account_Code",
  ...Object.keys(CLIENT_ADDRESSES),
  ...[CLIENT_FIELDS, UCC_FIELDS, ENROLLMENT_FIELDS, GROUP_FIELDS, DEAL_FIELDS, SCHEME_FIELDS].flatMap((fields) => Object.keys(fields)),
]);

/** CRM system and excluded fields, left out of the "not saved" log line. */
const IGNORED_FIELDS =
  /^(\$|_|id$|Currency$|Exchange_Rate$|Layout$|Is_Record_Duplicate$|Email_Opt_Out$|Record_Status__s$|Record_Approval_Status$|Change_Log_Time__s$|Awaiting_Status__s$|entity_creation_source__s$|Client$|UCC$|module$|additional_info$|Owner$|Created_|Modified_|Last_Activity|Unsubscribed|Tag$|Locked__s$|Record_Image$|Affected_Fields__s$|Common_Status$|Nominees_Details$|Name$|Account_Group$|DP_ID$|PAN$|Deal|Contact$|Source_Name$|Account_Name$|Name_As_Per_|Client_Name$|Active_Inactive$|Corporate_|Foreign_|Valuation_Date$|Date_As_Of$|Portfolio_Value$|Total_Portfolio_Value$|Available_Cash_and_Eq$|Check_Cash_Balance$|Realized_Gain$|Unrealized_Gain$|Gain_Prior_to_Take_over$|Income_Received$|Accrued_Income$|Fees_and_Expenses$|Net_Capital_In_Out$)|_JPG$/;

const esc = (value) => String(value ?? "").replace(/'/g, "''");
const isBlank = (value) => value === null || value === undefined || String(value).trim() === "";
const normalise = (value) => String(value ?? "").trim().toUpperCase();

/** A lookup arrives as { name, id } and a multi-select as a list. */
function plainValue(value) {
  if (isBlank(value)) return null;
  if (Array.isArray(value)) {
    const parts = value.filter((part) => typeof part !== "object");
    return parts.length ? parts.join(", ") : null;
  }
  if (typeof value === "object") return isBlank(value.name) ? null : String(value.name).trim();
  return typeof value === "string" ? value.trim() : value;
}

/** The value in the column's own type, or null when it cannot be stored there. */
function toColumnValue(value, column) {
  if (column.data_type === "date") {
    // CRM dates are already YYYY-MM-DD (a datetime has the time after it).
    const match = /^\d{4}-\d{2}-\d{2}/.exec(String(value));
    return match ? match[0] : null;
  }
  if (["double", "int", "bigint"].includes(column.data_type)) {
    const number = Number(String(value).replace(/,/g, ""));
    return Number.isFinite(number) ? number : null;
  }
  const text = String(value);
  const maxLength = Number(column.max_length);
  if (column.data_type === "varchar" && maxLength && text.length > maxLength) {
    console.warn(`[crmClientSync] ${column.column_name} cut to ${maxLength} characters`);
    return text.slice(0, maxLength);
  }
  return text;
}

/**
 * Column values for one CRM record. Empty CRM fields are left out.
 * With `sameNames`, a CRM field also fills a column that has its exact name.
 */
function mapRecord(record, fields, columns, sameNames = true) {
  const values = {};
  const put = (columnName, raw) => {
    const column = columns.get(columnName);
    const value = plainValue(raw);
    if (!column || value === null) return;
    const stored = toColumnValue(value, column);
    if (stored !== null) values[columnName] = stored;
  };

  for (const [columnName, crmField] of Object.entries(fields)) put(columnName, record[crmField]);
  if (!sameNames) return values;

  const mappedFields = new Set(Object.values(fields));
  for (const [crmField, raw] of Object.entries(record)) {
    if (mappedFields.has(crmField) || RESERVED_COLUMNS.has(crmField)) continue;
    put(crmField, raw);
  }
  return values;
}

/** The client's own fields plus its combined addresses. */
function mapClient(client, columns) {
  const values = mapRecord(client, CLIENT_FIELDS, columns);
  for (const [columnName, crmFields] of Object.entries(CLIENT_ADDRESSES)) {
    const column = columns.get(columnName);
    const parts = crmFields.map((field) => plainValue(client[field])).filter((part) => part !== null);
    if (column && parts.length) values[columnName] = toColumnValue(parts.join(", "), column);
  }
  return values;
}

/** Names the CRM fields that hold a value but have no column, so they are noticed. */
function logUnsavedFields(module, record, fields, columns) {
  const mappedFields = new Set(Object.values(fields));
  const unmapped = Object.keys(record).filter((field) =>
    !IGNORED_FIELDS.test(field) && !mappedFields.has(field) && !columns.has(field)
    && plainValue(record[field]) !== null);
  const missingColumns = Object.keys(fields).filter((columnName) =>
    !columns.has(columnName) && plainValue(record[fields[columnName]]) !== null);
  const names = [...unmapped, ...missingColumns];
  if (names.length) console.warn(`[crmClientSync] ${module}: not saved, no column: ${names.join(", ")}`);
}

/** CRM holds some Aadhaar numbers masked; a full number already stored is kept. */
function keepFullAadhaar(values, existingRow, columnName) {
  const isMasked = (value) => /[X*]{4,}/i.test(String(value ?? ""));
  const stored = existingRow[columnName];
  if (isMasked(values[columnName]) && !isBlank(stored) && !isMasked(stored)) {
    delete values[columnName];
  }
}

/* ───────────────────────────── Data Store ───────────────────────────── */

async function loadColumns(app, table) {
  const columns = await app.datastore().table(table).getAllColumns();
  return new Map(columns.map((column) => [column.column_name, column]));
}

async function findRows(app, where, table = TABLE) {
  const rows = [];
  for (let offset = 0; ; offset += PAGE_SIZE) {
    const batch = await app.zcql().executeZCQLQuery(
      `SELECT * FROM ${table} WHERE ${where} ORDER BY ROWID ASC LIMIT ${PAGE_SIZE} OFFSET ${offset}`,
    );
    for (const item of batch || []) rows.push(item[table] || item);
    if (!batch || batch.length < PAGE_SIZE) return rows;
  }
}

async function updateRow(app, row, values, table = TABLE) {
  if (Object.keys(values).length === 0) return;
  await app.datastore().table(table).updateRow({ ...values, ROWID: row.ROWID });
}

/* ───────────────────────────── Zoho CRM ───────────────────────────── */

async function crmGet(app, path) {
  const credentials = await app.connections().getConnectionCredentials(CONNECTION);
  const url = new URL(`${CRM_BASE}/${path}`);
  for (const [key, value] of Object.entries(credentials.parameters || {})) url.searchParams.set(key, value);
  const response = await fetch(url, { headers: credentials.headers, signal: AbortSignal.timeout(CRM_TIMEOUT_MS) });
  if (response.status === 204) return null;
  if (!response.ok) {
    const body = await response.json().catch(() => ({}));
    throw new Error(`CRM ${path.split("?")[0]} failed: ${response.status} ${body.code || ""}`);
  }
  return response.json();
}

async function getRecord(app, module, id) {
  if (!id) return null;
  const body = await crmGet(app, `${module}/${id}`);
  return body?.data?.[0] || null;
}

/** The Account Group with this PAN. Read as a list because the connection has no search scope. */
async function findGroupByPan(app, pan) {
  if (isBlank(pan)) return null;
  const fields = "Name,PAN,Account_Group_Code,Ayan_Branch,Contact";
  let pageToken = "";
  while (true) {
    const tokenParam = pageToken ? `&page_token=${encodeURIComponent(pageToken)}` : "";
    const body = await crmGet(app, `Account_Group_Master?fields=${fields}&per_page=200${tokenParam}`);
    const match = (body?.data || []).find((group) => normalise(group.PAN) === normalise(pan));
    if (match) return match;
    pageToken = body?.info?.more_records ? body.info.next_page_token : "";
    if (!pageToken) return null;
  }
}

/* ───────────────────────────── One handler per module ───────────────────────────── */

/**
 * Makes the client's rows in Client_Nominees match its CRM nominee subform.
 * `client` is the full record read from CRM: a "created" event has no nominee list.
 */
async function syncNominees(app, client) {
  const nominees = client.Nominees_Details;
  if (!Array.isArray(nominees)) {
    console.warn(`[crmClientSync] client ${client.id}: CRM sent no nominee list, nominees unchanged`);
    return;
  }

  const columns = await loadColumns(app, NOMINEE_TABLE);
  const table = app.datastore().table(NOMINEE_TABLE);
  const clientId = String(client.id);
  const clientPan = normalise(client.Client_PAN_No);
  const existing = await findRows(app, `CRM_Client_Id = '${esc(clientId)}'`, NOMINEE_TABLE);

  for (const nominee of nominees) {
    const nomineeId = String(nominee.id || "");
    if (!nomineeId) throw new Error(`client ${clientId}: a nominee has no CRM row id`);
    const values = mapRecord(nominee, NOMINEE_FIELDS, columns);
    values.CRM_Client_Id = clientId;
    if (clientPan) values.Client_PAN = clientPan;

    let row = existing.find((item) => String(item.CRM_Nominee_Id) === nomineeId);
    if (!row) {
      try {
        await table.insertRow({ ...values, CRM_Nominee_Id: nomineeId });
        continue;
      } catch (err) {
        // CRM_Nominee_Id is unique: another event may have added it in between.
        row = (await findRows(app, `CRM_Nominee_Id = '${esc(nomineeId)}'`, NOMINEE_TABLE))[0];
        if (!row) throw err;
      }
    }
    // A different person typed over the old one must not keep the old person's details.
    if (normalise(row.Nominee_Name) !== normalise(nominee.Nominee_Name)) {
      for (const columnName of [...Object.keys(NOMINEE_FIELDS), "Nominee_DOB", "Nominee_Guardian", "Old_Account_Codes"]) {
        if (columns.has(columnName) && !(columnName in values)) values[columnName] = null;
      }
    } else {
      keepFullAadhaar(values, row, "Nominee_Aadhar");
    }
    await updateRow(app, row, values, NOMINEE_TABLE);
  }

  const currentIds = new Set(nominees.map((nominee) => String(nominee.id)));
  const removed = existing.filter((row) => !currentIds.has(String(row.CRM_Nominee_Id)));
  // Nominees copied from the old client master are replaced by the CRM list.
  if (clientPan && nominees.length > 0) {
    removed.push(...await findRows(app, `Client_PAN = '${esc(clientPan)}' AND CRM_Client_Id IS NULL`, NOMINEE_TABLE));
  }
  for (const row of removed) await table.deleteRow(row.ROWID);
  console.log(`[crmClientSync] client ${clientId}: ${nominees.length} nominee(s) saved, ${removed.length} removed`);
}

async function syncClient(app, client, columns) {
  logUnsavedFields("Client_Masters", client, CLIENT_FIELDS, columns);
  const rows = await findRows(app, `CRM_Client_Id = '${esc(client.id)}'`);
  for (const row of rows) {
    const values = mapClient(client, columns);
    keepFullAadhaar(values, row, "First_Holder_Aadhaar");
    await updateRow(app, row, values);
  }
  const fullClient = await getRecord(app, "Client_Masters", client.id);
  if (fullClient) await syncNominees(app, fullClient);
  // No row yet: the client is saved when its enrollment arrives.
  console.log(`[crmClientSync] client ${client.id}: ${rows.length} row(s) updated`);
}

async function syncUcc(app, ucc, columns) {
  logUnsavedFields("UCCs", ucc, UCC_FIELDS, columns);
  const rows = await findRows(app, `CRM_UCC_Id = '${esc(ucc.id)}'`);
  // Rows from the old master file have no CRM id yet; the UCC code itself links them.
  if (!isBlank(ucc.Name)) {
    rows.push(...await findRows(app, `Actual_Code = '${esc(ucc.Name.trim())}' AND CRM_UCC_Id IS NULL`));
  }
  for (const row of rows) {
    const values = mapRecord(ucc, UCC_FIELDS, columns);
    values.CRM_UCC_Id = String(ucc.id);
    if (ucc.Client?.id) values.CRM_Client_Id = String(ucc.Client.id);
    await updateRow(app, row, values);
  }
  console.log(`[crmClientSync] UCC ${ucc.id}: ${rows.length} row(s) updated`);
}

async function syncGroup(app, group, columns) {
  logUnsavedFields("Account_Group_Master", group, GROUP_FIELDS, columns);
  if (isBlank(group.PAN)) {
    console.warn(`[crmClientSync] group ${group.id}: no PAN, nothing to match`);
    return;
  }
  const rows = await findRows(app, `First_Holder_PAN = '${esc(group.PAN.trim())}'`);
  const values = mapRecord(group, GROUP_FIELDS, columns);
  for (const row of rows) await updateRow(app, row, values);
  console.log(`[crmClientSync] group ${group.id}: ${rows.length} row(s) updated`);
}

async function syncDeal(app, deal, columns) {
  const enrollmentId = deal.Scheme_Enrollment?.id;
  const virtualCode = plainValue(deal.Scheme_Enrollment);
  let rows = enrollmentId ? await findRows(app, `CRM_Enrollment_Id = '${esc(enrollmentId)}'`) : [];
  // The enrollment event may not have reached the row yet; its virtual code still links it.
  if (rows.length === 0 && virtualCode) rows = await findRows(app, `WS_Account_code = '${esc(virtualCode)}'`);
  const values = mapRecord(deal, DEAL_FIELDS, columns, false);
  for (const row of rows) await updateRow(app, row, values);
  console.log(`[crmClientSync] deal ${deal.id}: ${rows.length} row(s) updated`);
}

/** A scheme is shared by every client in it, so its rows are found by scheme name. */
async function syncScheme(app, scheme, columns) {
  const schemeName = plainValue(scheme.Product_Name);
  if (!schemeName) {
    console.warn(`[crmClientSync] scheme ${scheme.id}: no Product Name, nothing to match`);
    return;
  }
  const rows = await findRows(app, `Scheme_Code = '${esc(schemeName)}'`);
  const values = mapRecord(scheme, SCHEME_FIELDS, columns, false);
  for (const row of rows) await updateRow(app, row, values);
  console.log(`[crmClientSync] scheme ${scheme.id}: ${rows.length} row(s) updated`);
}

/**
 * Trades and holdings are stored by virtual code, so an edited code is applied
 * only when the old one has no trades and no other row holds the new one.
 */
async function canChangeVirtualCode(app, oldCode, newCode) {
  const trades = await app.zcql().executeZCQLQuery(
    `SELECT ROWID FROM Transaction WHERE WS_Account_code = '${esc(oldCode)}' LIMIT 1`,
  );
  if (trades?.length) return false;
  const taken = await findRows(app, `WS_Account_code = '${esc(newCode)}'`);
  return taken.length === 0;
}

async function syncEnrollment(app, enrollment, columns) {
  const virtualCode = plainValue(enrollment.Name);
  if (!virtualCode) {
    console.warn(`[crmClientSync] enrollment ${enrollment.id}: no Scheme Code, skipped`);
    return;
  }

  const client = await getRecord(app, "Client_Masters", enrollment.Client?.id);
  const ucc = await getRecord(app, "UCCs", enrollment.UCC?.id);
  const deal = await getRecord(app, "Deals", enrollment.Deal_Name?.id);
  const scheme = await getRecord(app, "Products", enrollment.Scheme?.id);
  const group = await findGroupByPan(app, client?.Client_PAN_No);

  // The enrollment may be the first event for a client saved before this sync existed.
  if (client) await syncNominees(app, client);

  logUnsavedFields("Scheme_Enrollments", enrollment, ENROLLMENT_FIELDS, columns);
  if (client) logUnsavedFields("Client_Masters", client, CLIENT_FIELDS, columns);
  if (ucc) logUnsavedFields("UCCs", ucc, UCC_FIELDS, columns);

  const buildValues = (existingRow) => {
    const values = { CRM_Enrollment_Id: String(enrollment.id) };
    if (enrollment.Client?.id) values.CRM_Client_Id = String(enrollment.Client.id);
    if (enrollment.UCC?.id) values.CRM_UCC_Id = String(enrollment.UCC.id);
    // The client comes last: it owns any same-named field.
    if (group) Object.assign(values, mapRecord(group, GROUP_FIELDS, columns));
    Object.assign(values, mapRecord(enrollment, ENROLLMENT_FIELDS, columns));
    if (ucc) Object.assign(values, mapRecord(ucc, UCC_FIELDS, columns));
    if (deal) Object.assign(values, mapRecord(deal, DEAL_FIELDS, columns, false));
    if (scheme) Object.assign(values, mapRecord(scheme, SCHEME_FIELDS, columns, false));
    if (client) Object.assign(values, mapClient(client, columns));
    keepFullAadhaar(values, existingRow, "First_Holder_Aadhaar");
    return values;
  };

  const findByCode = async () => (await findRows(app, `WS_Account_code = '${esc(virtualCode)}'`))[0];
  let row = (await findRows(app, `CRM_Enrollment_Id = '${esc(enrollment.id)}'`))[0] || await findByCode();

  if (!row) {
    try {
      await app.datastore().table(TABLE).insertRow({ WS_Account_code: virtualCode, ...buildValues({}) });
      console.log(`[crmClientSync] enrollment ${enrollment.id}: row added`);
      return;
    } catch (err) {
      // A trade upload or a second event may have added the code in between.
      row = await findByCode();
      if (!row) throw err;
    }
  }

  const values = buildValues(row);
  if (row.WS_Account_code !== virtualCode) {
    if (await canChangeVirtualCode(app, row.WS_Account_code, virtualCode)) {
      values.WS_Account_code = virtualCode;
    } else {
      console.error(`[crmClientSync] enrollment ${enrollment.id}: virtual code kept; the old code has trades or the new code is taken`);
    }
  }
  await updateRow(app, row, values);
  console.log(`[crmClientSync] enrollment ${enrollment.id}: row updated`);
}

/* ───────────────────────────── Event ───────────────────────────── */

function parseRawEvent(event) {
  let raw;
  if (event != null && typeof event.getRawData === "function") raw = event.getRawData();
  if (raw === undefined || raw === null) raw = event?.data ?? event?.payload ?? event;
  if (Buffer.isBuffer(raw)) raw = raw.toString("utf8");
  if (typeof raw === "string") {
    try {
      raw = JSON.parse(raw);
    } catch {
      return null;
    }
  }
  return raw && typeof raw === "object" ? raw : null;
}

/** Runs `sync` for every created or updated record in the payload. Throws so Signals retries. */
async function runSync(app, event, sync) {
  const raw = parseRawEvent(event);
  const records = (raw?.events || [])
    .filter((item) => /_(created|updated)$/.test(item.event_config?.api_name || ""))
    .map((item) => item.data)
    .filter((record) => record?.id);
  if (records.length === 0) {
    console.warn("[crmClientSync] No created or updated record in the payload");
    return;
  }
  const columns = await loadColumns(app, TABLE);
  for (const record of records) await sync(app, record, columns);
}

module.exports = { runSync, syncClient, syncUcc, syncGroup, syncEnrollment, syncDeal, syncScheme };
