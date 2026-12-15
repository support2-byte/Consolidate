import pool from "../../db/pool.js";
import { sendStorageReminderEmail } from "../email/sendStorageReminderEmail.js";
import { loadStorageReminderCandidates } from "./storageReminder.service.js";

export const sendStorageReminderById = async (id) => {
  const { rows } = await pool.query(
    "SELECT * FROM storage_reminder_email_queue WHERE id = $1",
    [id],
  );
  if (!rows.length) return { success: false, error: "Reminder not found" };

  const n = rows[0];
  if (!n.recipient_email) {
    return { success: false, error: "No recipient email" };
  }

  const stillDue = await loadStorageReminderCandidates({
    itemIds: [n.order_item_id],
  });
  if (!stillDue.length) {
    return {
      success: false,
      skipped: true,
      message: "Nothing left to collect or storage charges no longer apply",
    };
  }

  return sendStorageReminderEmail({
    email: n.recipient_email,
    subject: n.subject,
    html: n.body_html,
  });
};
