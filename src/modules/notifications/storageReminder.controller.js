import pool from "../../db/pool.js";
import logger from "../../lib/logger.js";
import { queueStorageReminders } from "../../services/reminders/storageReminder.service.js";
import { sendStorageReminderById } from "../../services/reminders/storageReminderSender.js";

const LIST_SQL = `SELECT q.id, q.order_number,
  concat_ws(' - ', NULLIF(btrim(oi.category), ''), NULLIF(btrim(oi.subcategory), '')) AS item,
  q.recipient_type, q.recipient_name, q.recipient_email,
  to_char(q.rfd_date, 'YYYY-MM-DD') AS rfd_date,
  q.pending_qty, q.elapsed_days, q.billable_days, q.accrued_amount,
  to_char(q.reminder_date, 'YYYY-MM-DD') AS reminder_date,
  q.status, q.attempts, q.last_error, q.created_at, q.sent_at,
  q.item_ref AS item_ref_tip
  FROM storage_reminder_email_queue q
  LEFT JOIN order_items oi ON oi.id = q.order_item_id`;

const loadRow = async (id) => {
  const { rows } = await pool.query(`${LIST_SQL} WHERE q.id = $1`, [id]);
  return rows[0];
};

export const getStorageReminderEmails = async (req, res) => {
  try {
    const { rows } = await pool.query(
      `${LIST_SQL} ORDER BY q.created_at DESC, q.id DESC`,
    );
    return res.json({ success: true, notifications: rows });
  } catch (err) {
    logger.error("getStorageReminderEmails failed", { err: err.message });
    return res
      .status(500)
      .json({ success: false, message: "Failed to load storage reminders" });
  }
};

export const getStorageReminderEmail = async (req, res) => {
  try {
    const { rows } = await pool.query(
      "SELECT id, subject, body_html FROM storage_reminder_email_queue WHERE id = $1",
      [req.params.id],
    );
    if (!rows.length) {
      return res.status(404).json({ success: false, message: "Not found" });
    }
    return res.json({
      success: true,
      subject: rows[0].subject,
      html: rows[0].body_html,
    });
  } catch (err) {
    logger.error("getStorageReminderEmail failed", { err: err.message });
    return res.status(500).json({ success: false, message: "Failed to load" });
  }
};

export const generateStorageReminders = async (req, res) => {
  try {
    const summary = await queueStorageReminders({
      queuedBy: req.user?.email || "manual",
    });
    return res.json({
      success: true,
      message: `Queued ${summary.queued} new and refreshed ${summary.refreshed} pending reminder(s). ${summary.alreadyQueued} already sent today, ${summary.noEmail} without an email address, ${summary.duplicateEmail} skipped as duplicate email.`,
      summary,
    });
  } catch (err) {
    logger.error("generateStorageReminders failed", { err: err.message });
    return res
      .status(500)
      .json({ success: false, message: "Failed to generate reminders" });
  }
};

export const resendStorageReminderEmail = async (req, res) => {
  const { id } = req.params;
  try {
    const result = await sendStorageReminderById(id);

    if (!result.success) {
      const message = result.error || result.message || "Unknown error";
      const { rowCount } = await pool.query(
        `UPDATE storage_reminder_email_queue
            SET status = $2,
                attempts = attempts + $3,
                last_error = $4
          WHERE id = $1`,
        [
          id,
          result.skipped ? "skipped" : "failed",
          result.skipped ? 0 : 1,
          message,
        ],
      );
      if (!rowCount) {
        return res
          .status(404)
          .json({ success: false, message: "Reminder not found" });
      }
      return res
        .status(result.skipped ? 409 : 500)
        .json({ success: false, message, row: await loadRow(id) });
    }

    await pool.query(
      `UPDATE storage_reminder_email_queue
          SET status = 'sent', attempts = attempts + 1,
              sent_at = NOW(), last_error = NULL
        WHERE id = $1`,
      [id],
    );
    return res.json({
      success: true,
      message: "Email sent",
      row: await loadRow(id),
    });
  } catch (err) {
    logger.error("resendStorageReminderEmail failed", {
      id,
      err: err.message,
    });
    return res
      .status(500)
      .json({ success: false, message: "Failed to send email" });
  }
};

export const deleteStorageReminderEmail = async (req, res) =>
  res.status(400).json({
    success: false,
    message: "Reminder history is kept and cannot be deleted.",
  });
