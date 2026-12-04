"use strict";

/**
 * CrmDealSync (Catalyst Event Function)
 *
 * Signals target for the Zoho CRM publisher, module Deals (created and updated).
 * Saves the record into clientIds; see crmClientSync.js.
 */

const catalyst = require("zcatalyst-sdk-node");
const { runSync, syncDeal } = require("./crmClientSync");

module.exports = async (event, context) => {
  try {
    await runSync(catalyst.initialize(context), event, syncDeal);
    context.closeWithSuccess();
  } catch (err) {
    console.error("[CrmDealSync] error:", err);
    context.closeWithFailure();
  }
};
