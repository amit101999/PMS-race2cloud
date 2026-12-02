"use strict";

/**
 * CrmClientMasterSync (Catalyst Event Function)
 *
 * Signals target for the Zoho CRM publisher, module Client_Masters (created and updated).
 * Saves the record into clientIds; see crmClientSync.js.
 */

const catalyst = require("zcatalyst-sdk-node");
const { runSync, syncClient } = require("./crmClientSync");

module.exports = async (event, context) => {
  try {
    await runSync(catalyst.initialize(context), event, syncClient);
    context.closeWithSuccess();
  } catch (err) {
    console.error("[CrmClientMasterSync] error:", err);
    context.closeWithFailure();
  }
};
