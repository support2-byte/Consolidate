import pool from "../../db/pool.js";
import logger from "../../lib/logger.js";
import {
  loadOrderStorageItems,
  queueStorageReminders,
} from "../../services/reminders/storageReminder.service.js";
import { sendStorageReminderById } from "../../services/reminders/storageReminderSender.js";

const LIST_SQL = `SELECT q.id, q.order_id, q.order_number,
  concat_ws(' - ', NULLIF(btrim(oi.category), ''), NULLIF(btrim(oi.subcategory), '')) AS item,
  q.recipient_type, q.recipient_name, q.recipient_email,
  (SELECT COUNT(*)::int FROM storage_reminder_email_queue h
    WHERE h.status = 'sent'
      AND lower(btrim(h.recipient_email)) = lower(btrim(q.recipient_email))) AS sent_count,
  to_char(q.rfd_date, 'YYYY-MM-DD') AS rfd_date,
  q.pending_qty, q.elapsed_days,
  CASE WHEN q.free_days IS NULL THEN NULL
       ELSE GREATEST(q.free_days - COALESCE(q.elapsed_days, 0), 0) END AS free_days_left,
  q.billable_days, q.accrued_amount,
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

export const getStorageReminderHistory = async (req, res) => {
  const email = String(req.query.email || "").trim();
  if (!email) {
    return res
      .status(400)
      .json({ success: false, message: "Recipient email is required" });
  }
  try {
    const { rows } = await pool.query(
      `SELECT q.id, q.order_number,
        concat_ws(' - ', NULLIF(btrim(oi.category), ''), NULLIF(btrim(oi.subcategory), '')) AS item,
        q.recipient_type, q.recipient_name, q.recipient_email,
        q.pending_qty, q.billable_days, q.accrued_amount,
        to_char(q.reminder_date, 'YYYY-MM-DD') AS reminder_date,
        q.sent_at, q.queued_by
        FROM storage_reminder_email_queue q
        LEFT JOIN order_items oi ON oi.id = q.order_item_id
        WHERE q.status = 'sent'
          AND lower(btrim(q.recipient_email)) = lower($1)
        ORDER BY q.sent_at DESC NULLS LAST, q.id DESC`,
      [email],
    );
    return res.json({ success: true, rows });
  } catch (err) {
    logger.error("getStorageReminderHistory failed", { err: err.message });
    return res
      .status(500)
      .json({ success: false, message: "Failed to load sent history" });
  }
};

export const getOrderStorage = async (req, res) => {
  const orderId = Number(req.params.orderId);
  if (!Number.isInteger(orderId) || orderId <= 0) {
    return res.status(400).json({ success: false, message: "Invalid order" });
  }
  try {
    const [{ items, settings }, log] = await Promise.all([
      loadOrderStorageItems(orderId),
      pool.query(
        `SELECT q.id, q.order_item_id, q.recipient_type, q.recipient_name,
                q.recipient_email, q.pending_qty, q.billable_days,
                q.accrued_amount, q.sent_at,
                to_char(q.reminder_date, 'YYYY-MM-DD') AS reminder_date
           FROM storage_reminder_email_queue q
          WHERE q.order_id = $1 AND q.status = 'sent'
          ORDER BY q.sent_at DESC NULLS LAST, q.id DESC`,
        [orderId],
      ),
    ]);

    const sentByItem = new Map();
    for (const r of log.rows) {
      const key = Number(r.order_item_id);
      sentByItem.set(key, (sentByItem.get(key) || 0) + 1);
    }

    const rows = items.map((c) => ({
      itemId: c.itemId,
      receiverId: c.receiverId,
      item: c.shipmentReference,
      itemRef: c.itemRef,
      unit: c.unit,
      qty: c.qty,
      weightKg: c.weightKg,
      rfdDate: c.rfdDate,
      elapsedDays: c.elapsedDays,
      freeDays: c.freeDays,
      freeDaysLeft: Math.max(c.freeDays - c.elapsedDays, 0),
      freeEndDate: c.freeEndDay,
      billableDays: c.billableDays,
      rate: c.rate,
      dailyCharge: c.dailyCharge,
      accrued: c.accrued,
      sentCount: sentByItem.get(c.itemId) || 0,
    }));

    return res.json({
      success: true,
      settings,
      items: rows,
      totals: {
        qty: rows.reduce((s, r) => s + r.qty, 0),
        dailyCharge: Number(
          rows.reduce((s, r) => s + r.dailyCharge, 0).toFixed(2),
        ),
        accrued: Number(rows.reduce((s, r) => s + r.accrued, 0).toFixed(2)),
        sent: log.rows.length,
      },
      log: log.rows,
    });
  } catch (err) {
    logger.error("getOrderStorage failed", { err: err.message, orderId });
    return res
      .status(500)
      .json({ success: false, message: "Failed to load storage details" });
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
      message: `Queued ${summary.queued} new and refreshed ${summary.refreshed} pending reminder(s). ${summary.alreadyQueued} already sent today, ${summary.noEmail} without an email address, ${summary.duplicateEmail} skipped as duplicate email, ${summary.removedCollected} pending removed because the cargo was delivered or collected.`,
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
