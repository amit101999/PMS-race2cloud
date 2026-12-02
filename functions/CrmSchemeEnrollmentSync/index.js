"use strict";

/**
 * CrmSchemeEnrollmentSync (Catalyst Event Function)
 *
 * Signals target for the Zoho CRM publisher, module Scheme_Enrollments (created and updated).
 * Saves the record into clientIds; see crmClientSync.js.
 */

const catalyst = require("zcatalyst-sdk-node");
const { runSync, syncEnrollment } = require("./crmClientSync");

module.exports = async (event, context) => {
  try {
    await runSync(catalyst.initialize(context), event, syncEnrollment);
    context.closeWithSuccess();
  } catch (err) {
    console.error("[CrmSchemeEnrollmentSync] error:", err);
    context.closeWithFailure();
  }
};
