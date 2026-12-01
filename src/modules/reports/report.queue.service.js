import pool from "../../db/pool.js";
import logger from "../../services/logger.js";
import {
  generateRfdReport,
  generateCollectionsReport,
} from "./report.service.js";
import { renderReportHtml } from "../../services/reportTemplate.js";
import { renderReportPdf } from "../../services/reportPdf.js";
import { rfdSpec, collectionsSpec } from "../../services/reportSpecs.js";
import {
  sendReportEmail,
  getReportRecipients,
  getReportCc,
  getReportDubaiRecipients,
} from "../../services/reportMailer.js";

export const REPORTS = {
  rfd: { tag: "RFD-REPORT", generate: generateRfdReport, toSpec: rfdSpec },
  collections: {
    tag: "COLLECTIONS-REPORT",
    generate: generateCollectionsReport,
    toSpec: collectionsSpec,
  },
};

const opts = () => ({
  warehouseLabel: process.env.RFD_REPORT_WAREHOUSE_LABEL || "Dubai warehouse",
});

export const buildSpec = async (key, genOpts = {}) => {
  const r = REPORTS[key];
  const report = await r.generate(new Date(), genOpts);
  return { key, report, spec: r.toSpec(report, opts()) };
};

const esc = (v) =>
  String(v ?? "")
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;");

const DEFAULT_MESSAGE = "Please find the attached reports.";

const emailBody = (specs, message) => {
  const intro = String(message || "").trim() || DEFAULT_MESSAGE;
  const paragraphs = intro
    .split(/\n{2,}/)
    .map((p) => `<p>${esc(p).replace(/\n/g, "<br>")}</p>`)
    .join("");
  const list = specs
    .map(
      (s) =>
        `<li style="margin-bottom:6px"><b>${esc(s.title)}</b><br><span style="color:#65746a">${esc(s.subtitle)}</span></li>`,
    )
    .join("");
  const html = `<div style="font-family:Arial,sans-serif;font-size:14px;color:#263c30;line-height:1.6"><p>Hello,</p>${paragraphs}<p>Attached:</p><ul>${list}</ul><p>Regards,<br>Royal Gulf Shipping &amp; Logistics LLC</p></div>`;
  const text = [
    "Hello,",
    intro,
    `Attached:\n${specs.map((s) => `- ${s.title}`).join("\n")}`,
    "Regards,\nRoyal Gulf Shipping & Logistics LLC",
  ].join("\n\n");
  return { html, text };
};

// builds the chosen reports now: specs, PDFs and the e-mail body
const buildReportEmail = async (keys, message, genOpts = {}) => {
  const built = await Promise.all(keys.map((k) => buildSpec(k, genOpts)));
  const pdfs = await Promise.all(built.map((b) => renderReportPdf(b.spec)));
  const body = emailBody(
    built.map((b) => b.spec),
    message,
  );
  return { built, pdfs, body, reportDay: built[0].report.reportDate };
};

/**
 * Manual send: builds the chosen reports NOW and stores the e-mail together
 * with the finished PDFs/HTML. Sending later (even days later) sends exactly
 * this snapshot, never a fresh report.
 */
export const enqueueReportEmail = async ({
  keys,
  to,
  cc = [],
  bcc = [],
  subject,
  message,
  queuedBy = null,
}) => {
  const { built, pdfs, body, reportDay } = await buildReportEmail(
    keys,
    message,
  );
  const finalSubject = subject || `Daily Management Reports - ${reportDay}`;

  const client = await pool.connect();
  try {
    await client.query("BEGIN");
    const { rows } = await client.query(
      `INSERT INTO report_email_queue
         (report_day, reports, to_emails, cc_emails, bcc_emails,
          subject, body_html, body_text, queued_by)
       VALUES ($1::date, $2, $3, $4, $5, $6, $7, $8, $9)
       RETURNING id`,
      [
        reportDay,
        keys,
        to,
        cc,
        bcc,
        finalSubject,
        body.html,
        body.text,
        queuedBy,
      ],
    );
    const id = rows[0].id;
    for (let i = 0; i < built.length; i++) {
      await client.query(
        `INSERT INTO report_email_attachments
           (queue_id, report_key, file_name, report_html, pdf)
         VALUES ($1, $2, $3, $4, $5)`,
        [
          id,
          built[i].key,
          built[i].spec.fileName,
          renderReportHtml(built[i].spec),
          pdfs[i],
        ],
      );
    }
    await client.query("COMMIT");
    return { id, reportDay };
  } catch (err) {
    await client.query("ROLLBACK").catch(() => {});
    throw err;
  } finally {
    client.release();
  }
};

/** Sends a queued e-mail from its stored snapshot. */
export const sendQueuedReportEmail = async (id) => {
  // claim it so a double click / second instance cannot send twice
  const { rows: claimed } = await pool.query(
    `UPDATE report_email_queue
        SET status = 'processing', claimed_at = NOW(), attempts = attempts + 1
      WHERE id = $1
        AND (status IN ('pending', 'failed', 'sent')
             OR (status = 'processing' AND claimed_at < NOW() - INTERVAL '10 minutes'))
    RETURNING *`,
    [id],
  );
  if (!claimed.length) {
    const { rows } = await pool.query(
      "SELECT 1 FROM report_email_queue WHERE id = $1",
      [id],
    );
    return rows.length
      ? { ok: false, code: 409, message: "This email is already being sent" }
      : { ok: false, code: 404, message: "Report email not found" };
  }
  const q = claimed[0];

  try {
    const { rows: files } = await pool.query(
      `SELECT file_name, pdf FROM report_email_attachments
        WHERE queue_id = $1 ORDER BY id`,
      [id],
    );
    if (!files.length) throw new Error("Stored reports are missing");

    await sendReportEmail({
      to: q.to_emails,
      cc: q.cc_emails,
      bcc: q.bcc_emails,
      subject: q.subject,
      html: q.body_html,
      text: q.body_text,
      attachments: files.map((f) => ({
        filename: f.file_name,
        content: Buffer.from(f.pdf),
        contentType: "application/pdf",
      })),
    });

    const { rows } = await pool.query(
      `UPDATE report_email_queue
          SET status = 'sent', sent_at = NOW(), last_error = NULL
        WHERE id = $1
      RETURNING id, status, attempts, last_error, sent_at`,
      [id],
    );
    return { ok: true, row: rows[0] };
  } catch (err) {
    logger.error("[REPORT-QUEUE] send failed", { id, err: err.message });
    const { rows } = await pool.query(
      `UPDATE report_email_queue
          SET status = 'failed', last_error = $2
        WHERE id = $1
      RETURNING id, status, attempts, last_error, sent_at`,
      [id, String(err.message).slice(0, 500)],
    );
    return {
      ok: false,
      code: 500,
      message: "Failed to send email",
      row: rows[0],
    };
  }
};

/**
 * What node-cron runs: builds both reports and sends them straight away to
 * RFD_REPORT_RECIPIENTS (cc: RFD_REPORT_CC). No queue involved.
 */
export const runDailyReportEmail = async () => {
  const to = getReportRecipients();
  if (!to.length) {
    logger.error("[REPORT-CRON] RFD_REPORT_RECIPIENTS is not configured");
    return;
  }
  const lower = to.map((e) => e.toLowerCase());
  const cc = getReportCc().filter((e) => !lower.includes(e));

  const { built, pdfs, body, reportDay } = await buildReportEmail(
    Object.keys(REPORTS),
    "Please find attached the daily management reports.",
  );
  await sendReportEmail({
    to,
    cc,
    subject: `Daily Management Reports - ${reportDay}`,
    html: body.html,
    text: body.text,
    attachments: built.map((b, i) => ({
      filename: b.spec.fileName,
      content: pdfs[i],
      contentType: "application/pdf",
    })),
  });
  logger.info("[REPORT-CRON] daily email sent", { reportDay, to, cc });

  // extra person: only when a Dubai consignment is in either report, and
  // only the Dubai rows. A failure here never affects the main email.
  try {
    const dubaiTo = getReportDubaiRecipients();
    if (!dubaiTo.length) {
      logger.info(
        "[REPORT-CRON] Dubai email skipped: RFD_REPORT_DUBAI_RECIPIENTS is empty / not set",
      );
      return;
    }
    const dLower = dubaiTo.map((e) => e.toLowerCase());
    const dCc = getReportCc().filter((e) => !dLower.includes(e));

    logger.info("[REPORT-CRON] building Dubai email", { to: dubaiTo });
    const d = await buildReportEmail(
      Object.keys(REPORTS),
      "Please find attached the daily management reports for Dubai consignments.",
      { dubaiOnly: true },
    );
    const hasDubai = d.built.some((b) => (b.report.rows || []).length > 0);
    if (!hasDubai) {
      logger.info(
        "[REPORT-CRON] Dubai email skipped: no Dubai rows in either report",
        { rows: d.built.map((b) => [b.key, (b.report.rows || []).length]) },
      );
      return;
    }
    await sendReportEmail({
      to: dubaiTo,
      cc: dCc,
      subject: `Daily Management Reports (Dubai) - ${d.reportDay}`,
      html: d.body.html,
      text: d.body.text,
      attachments: d.built.map((b, i) => ({
        filename: b.spec.fileName.replace(/\.pdf$/i, "-Dubai.pdf"),
        content: d.pdfs[i],
        contentType: "application/pdf",
      })),
    });
    logger.info("[REPORT-CRON] Dubai email sent", { to: dubaiTo, cc: dCc });
  } catch (err) {
    logger.error("[REPORT-CRON] Dubai email failed", { err: err.message });
  }
};
