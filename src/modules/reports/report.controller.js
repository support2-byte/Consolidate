import logger from "../../services/logger.js";
import { renderReportHtml } from "../../services/reportTemplate.js";
import { renderReportPdf } from "../../services/reportPdf.js";
import { getReportRecipients } from "../../services/reportMailer.js";
import {
  REPORTS,
  buildSpec,
  enqueueReportEmail,
} from "./report.queue.service.js";

/* ------------------------------ validation ------------------------------ */

const EMAIL_PATTERN = /^[^\s@,;<>"]+@[^\s@,;<>"]+\.[^\s@,;<>"]+$/;
const MAX_RECIPIENTS = 25;

const asList = (v) => [
  ...new Set(
    (Array.isArray(v) ? v : String(v ?? "").split(/[,;\s]+/))
      .map((e) => String(e).trim().toLowerCase())
      .filter(Boolean),
  ),
];

const parseRecipients = (b) => {
  const to = asList(b.to);
  // each list is kept exactly as entered (duplicates are removed inside a list only)
  const cc = asList(b.cc);
  const bcc = asList(b.bcc);
  const all = [...new Set([...to, ...cc, ...bcc])];
  if (!to.length) return { error: "Add at least one recipient in To" };
  const bad = all.find((e) => e.length > 254 || !EMAIL_PATTERN.test(e));
  if (bad) return { error: `Invalid email address: ${bad}` };
  if (all.length > MAX_RECIPIENTS) {
    return { error: `Too many recipients (maximum ${MAX_RECIPIENTS})` };
  }
  return { to, cc, bcc };
};

/* -------------------------------- handlers ------------------------------ */

// GET  /<report>        -> { report, html, recipients }
export const previewReport = (key) => async (req, res) => {
  try {
    const { report, spec } = await buildSpec(key);
    return res.json({
      success: true,
      report,
      html: renderReportHtml(spec),
      recipients: getReportRecipients(),
    });
  } catch (err) {
    logger.error(`[${REPORTS[key].tag}] preview failed`, { err: err.message });
    return res
      .status(500)
      .json({ success: false, message: "Failed to generate the report" });
  }
};

// GET  /<report>/pdf
export const pdfReport = (key) => async (req, res) => {
  try {
    const { spec } = await buildSpec(key);
    const buf = await renderReportPdf(spec);
    res.setHeader("Content-Type", "application/pdf");
    res.setHeader(
      "Content-Disposition",
      `attachment; filename="${spec.fileName}"`,
    );
    return res.send(buf);
  } catch (err) {
    logger.error(`[${REPORTS[key].tag}] pdf failed`, { err: err.message });
    return res
      .status(500)
      .json({ success: false, message: "Failed to generate the PDF" });
  }
};

// POST /send   (admin)  { reports, to, cc, bcc, subject, message }
// Builds the reports now and stores the e-mail in the queue (not sent yet).
export const queueReports = async (req, res) => {
  const b = req.body || {};
  const keys = [...new Set(Array.isArray(b.reports) ? b.reports : [])].filter(
    (k) => Object.hasOwn(REPORTS, k),
  );
  if (!keys.length) {
    return res
      .status(400)
      .json({ success: false, message: "Select at least one report" });
  }
  const rec = parseRecipients(b);
  if (rec.error) {
    return res.status(400).json({ success: false, message: rec.error });
  }
  const subject = String(b.subject ?? "")
    .replace(/[\r\n]+/g, " ")
    .trim()
    .slice(0, 200);
  const message = String(b.message ?? "").slice(0, 5000);

  try {
    const made = await enqueueReportEmail({
      keys,
      to: rec.to,
      cc: rec.cc,
      bcc: rec.bcc,
      subject,
      message,
      queuedBy: req.user?.email || null,
    });
    logger.info("[REPORT] queued", { id: made.id, by: req.user?.email, keys });
    return res.status(201).json({
      success: true,
      id: made.id,
      reports: keys,
      recipients: { to: rec.to, cc: rec.cc, bcc: rec.bcc },
      invoiceSync: made.invoiceSync,
    });
  } catch (err) {
    logger.error("[REPORT] queue failed", { err: err.message });
    return res
      .status(500)
      .json({ success: false, message: "Failed to queue the report email" });
  }
};
