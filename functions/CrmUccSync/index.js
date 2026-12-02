"use strict";

/**
 * CrmUccSync (Catalyst Event Function)
 *
 * Signals target for the Zoho CRM publisher, module UCCs (created and updated).
 * Saves the record into clientIds; see crmClientSync.js.
 */

const catalyst = require("zcatalyst-sdk-node");
const { runSync, syncUcc } = require("./crmClientSync");

module.exports = async (event, context) => {
  try {
    await runSync(catalyst.initialize(context), event, syncUcc);
    context.closeWithSuccess();
  } catch (err) {
    console.error("[CrmUccSync] error:", err);
    context.closeWithFailure();
  }
};
