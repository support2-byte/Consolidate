import pool from "../../db/pool.js";
import logger from "../../services/logger.js";
import { sendQueuedReportEmail } from "./report.queue.service.js";

const LABELS = {
  rfd: "Warehouse Outstanding",
  collections: "Delivery & Collection",
  collected: "Daily Collection",
  due: "Collection with Due Payments",
};

// GET /api/notifications/report-emails
export const getReportEmails = async (req, res) => {
  try {
    const { rows } = await pool.query(
      `SELECT id, report_day, reports,
              array_to_string(to_emails, ', ')  AS recipient_email,
              array_to_string(cc_emails, ', ')  AS cc_emails,
              array_to_string(bcc_emails, ', ') AS bcc_emails,
              status, attempts, last_error, queued_by, created_at, sent_at
         FROM report_email_queue
        ORDER BY created_at DESC, id DESC`,
    );
    return res.json({
      success: true,
      notifications: rows.map((r) => ({
        ...r,
        reports: r.reports.map((k) => LABELS[k] || k).join(", "),
      })),
    });
  } catch (err) {
    logger.error("getReportEmails failed", { err: err.message });
    return res
      .status(500)
      .json({ success: false, message: "Failed to load report emails" });
  }
};

// GET /api/notifications/report-emails/:id  -> stored e-mail + report previews
export const getReportEmail = async (req, res) => {
  try {
    const { rows } = await pool.query(
      `SELECT id, subject, body_html, to_emails, cc_emails, bcc_emails, report_day
         FROM report_email_queue WHERE id = $1`,
      [req.params.id],
    );
    if (!rows.length) {
      return res.status(404).json({ success: false, message: "Not found" });
    }
    const { rows: files } = await pool.query(
      `SELECT id, report_key, file_name, report_html
         FROM report_email_attachments WHERE queue_id = $1 ORDER BY id`,
      [req.params.id],
    );
    return res.json({ success: true, email: rows[0], attachments: files });
  } catch (err) {
    logger.error("getReportEmail failed", { err: err.message });
    return res.status(500).json({ success: false, message: "Failed to load" });
  }
};

// GET /api/notifications/report-emails/:id/attachments/:fileId/pdf
export const downloadReportEmailPdf = async (req, res) => {
  try {
    const { rows } = await pool.query(
      `SELECT file_name, pdf FROM report_email_attachments
        WHERE id = $1 AND queue_id = $2`,
      [req.params.fileId, req.params.id],
    );
    if (!rows.length) {
      return res.status(404).json({ success: false, message: "Not found" });
    }
    res.setHeader("Content-Type", "application/pdf");
    res.setHeader(
      "Content-Disposition",
      `attachment; filename="${rows[0].file_name}"`,
    );
    return res.send(rows[0].pdf);
  } catch (err) {
    logger.error("downloadReportEmailPdf failed", { err: err.message });
    return res.status(500).json({ success: false, message: "Failed" });
  }
};

// POST /api/notifications/report-emails/:id/resend  (also used for first send)
export const resendReportEmail = async (req, res) => {
  const result = await sendQueuedReportEmail(req.params.id);
  if (result.ok) {
    return res.json({ success: true, message: "Email sent", row: result.row });
  }
  return res
    .status(result.code)
    .json({ success: false, message: result.message, row: result.row });
};

// DELETE /api/notifications/report-emails/:id/delete
export const deleteReportEmail = async (req, res) => {
  try {
    const { rows } = await pool.query(
      "SELECT status FROM report_email_queue WHERE id = $1",
      [req.params.id],
    );
    if (!rows.length) {
      return res
        .status(404)
        .json({ success: false, message: "Queue entry not found" });
    }
    if (["sent", "processing"].includes(rows[0].status)) {
      return res.status(400).json({
        success: false,
        message: "Sent emails cannot be deleted.",
      });
    }
    await pool.query("DELETE FROM report_email_queue WHERE id = $1", [
      req.params.id,
    ]);
    return res.json({ success: true, message: "Queue entry deleted" });
  } catch (err) {
    logger.error("deleteReportEmail failed", { err: err.message });
    return res
      .status(500)
      .json({ success: false, message: "Failed to delete queue entry" });
  }
};
