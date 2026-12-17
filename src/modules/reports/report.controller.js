import logger from "../../lib/logger.js";
import { renderReportHtml } from "../../services/reports/reportTemplate.js";
import { renderReportPdf } from "../../services/reports/reportPdf.js";
import { getReportRecipients } from "../../services/reports/reportMailer.js";
import {
  REPORTS,
  buildSpec,
  enqueueReportEmail,
} from "./report.queue.service.js";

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

const MAX_STATUSES = 30;

const cleanDate = (v) => {
  const s = String(v ?? "").trim();
  return /^\d{4}-\d{2}-\d{2}$/.test(s) && !Number.isNaN(Date.parse(s))
    ? s
    : null;
};

const dateRange = (from, to) => {
  const a = cleanDate(from);
  const b = cleanDate(to);
  return a && b && a > b ? [b, a] : [a, b];
};

const statusOpts = (src = {}) => {
  const [createdFrom, createdTo] = dateRange(src.createdFrom, src.createdTo);
  return {
    statuses: cleanStatuses(src.statuses),
    createdFrom,
    createdTo,
  };
};

const cleanStatuses = (v) =>
  [
    ...new Set(
      (Array.isArray(v) ? v : String(v ?? "").split("|"))
        .map((s) => String(s).trim())
        .filter(Boolean),
    ),
  ].slice(0, MAX_STATUSES);

export const previewReport = (key) => async (req, res) => {
  try {
    const { report, spec } = await buildSpec(key, statusOpts(req.query));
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

export const pdfReport = (key) => async (req, res) => {
  try {
    const { spec } = await buildSpec(key, statusOpts(req.query));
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
      ...statusOpts(b),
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
