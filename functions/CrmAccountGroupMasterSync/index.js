"use strict";

/**
 * CrmAccountGroupMasterSync (Catalyst Event Function)
 *
 * Signals target for the Zoho CRM publisher, module Account_Group_Master (created and updated).
 * Saves the record into clientIds; see crmClientSync.js.
 */

const catalyst = require("zcatalyst-sdk-node");
const { runSync, syncGroup } = require("./crmClientSync");

module.exports = async (event, context) => {
  try {
    await runSync(catalyst.initialize(context), event, syncGroup);
    context.closeWithSuccess();
  } catch (err) {
    console.error("[CrmAccountGroupMasterSync] error:", err);
    context.closeWithFailure();
  }
};
