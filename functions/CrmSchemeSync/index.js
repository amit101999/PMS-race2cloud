"use strict";

/**
 * CrmSchemeSync (Catalyst Event Function)
 *
 * Signals target for the Zoho CRM publisher, module Products (created and updated).
 * Saves the record into clientIds; see crmClientSync.js.
 */

const catalyst = require("zcatalyst-sdk-node");
const { runSync, syncScheme } = require("./crmClientSync");

module.exports = async (event, context) => {
  try {
    await runSync(catalyst.initialize(context), event, syncScheme);
    context.closeWithSuccess();
  } catch (err) {
    console.error("[CrmSchemeSync] error:", err);
    context.closeWithFailure();
  }
};
