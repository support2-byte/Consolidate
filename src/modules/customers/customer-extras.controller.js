import pool from "../../db/pool.js";
import logger from "../../lib/logger.js";

const idOf = (req) => String(req.params.zoho_id || "").trim();

export const getCustomerKyc = async (req, res) => {
  const zohoId = idOf(req);
  if (!zohoId) {
    return res
      .status(400)
      .json({ success: false, message: "Customer id is required" });
  }
  try {
    const { rows: forms } = await pool.query(
      `SELECT id, form_id, customer_ref, company, name, email, phone, address,
              emirates_id, passport_number, trade_license, created_at,
              status, remarks, signature_url
         FROM kyc_form
        WHERE customer_ref = $1
        ORDER BY created_at DESC`,
      [zohoId],
    );

    const ids = forms.map((f) => f.id);
    const [logs, attachments] = ids.length
      ? await Promise.all([
          pool.query(
            `SELECT id, form_id, ip_address, location, browser, created_at
               FROM kyc_form_logs
              WHERE form_id = ANY($1::int[])
              ORDER BY created_at DESC`,
            [ids],
          ),
          pool.query(
            `SELECT id, form_id, url, created_at
               FROM kyc_form_attachments
              WHERE form_id = ANY($1::int[])
              ORDER BY created_at ASC`,
            [ids],
          ),
        ])
      : [{ rows: [] }, { rows: [] }];

    const group = (list) =>
      list.reduce((m, r) => {
        (m[r.form_id] ||= []).push(r);
        return m;
      }, {});
    const logsBy = group(logs.rows);
    const filesBy = group(attachments.rows);

    return res.json({
      success: true,
      submissions: forms.map((f) => ({
        ...f,
        logs: logsBy[f.id] || [],
        attachments: filesBy[f.id] || [],
      })),
    });
  } catch (err) {
    logger.error("Failed to load customer KYC", { err: err.message });
    return res
      .status(500)
      .json({ success: false, message: "Failed to load KYC" });
  }
};

export const getCustomerComments = async (req, res) => {
  const zohoId = idOf(req);
  if (!zohoId) {
    return res
      .status(400)
      .json({ success: false, message: "Customer id is required" });
  }
  try {
    const { rows } = await pool.query(
      `SELECT id, comment, created_by_name AS "createdByName",
              created_by_email AS "createdByEmail", created_at AS "createdAt"
         FROM customer_comments
        WHERE customer_zoho_id = $1
        ORDER BY created_at DESC, id DESC`,
      [zohoId],
    );
    return res.json({ success: true, comments: rows });
  } catch (err) {
    logger.error("Failed to load customer comments", { err: err.message });
    return res
      .status(500)
      .json({ success: false, message: "Failed to load comments" });
  }
};

export const addCustomerComment = async (req, res) => {
  const zohoId = idOf(req);
  const comment = String(req.body?.comment || "").trim();
  if (!zohoId) {
    return res
      .status(400)
      .json({ success: false, message: "Customer id is required" });
  }
  if (!comment) {
    return res
      .status(400)
      .json({ success: false, message: "Comment cannot be empty" });
  }
  if (comment.length > 4000) {
    return res
      .status(400)
      .json({ success: false, message: "Comment is too long" });
  }
  try {
    const email = req.user?.email || null;
    const name = req.user?.username || req.user?.name || email || "Unknown";
    const { rows } = await pool.query(
      `INSERT INTO customer_comments
         (customer_zoho_id, comment, created_by_name, created_by_email)
       VALUES ($1, $2, $3, $4)
       RETURNING id, comment, created_by_name AS "createdByName",
                 created_by_email AS "createdByEmail", created_at AS "createdAt"`,
      [zohoId, comment, name, email],
    );
    return res.status(201).json({ success: true, comment: rows[0] });
  } catch (err) {
    logger.error("Failed to add customer comment", { err: err.message });
    return res
      .status(500)
      .json({ success: false, message: "Failed to add comment" });
  }
};

const EMAILS_SQL = `
WITH addrs AS (
  SELECT DISTINCT lower(btrim(e)) AS email
    FROM (
      SELECT email AS e FROM customers WHERE zoho_id = $1
      UNION ALL
      SELECT sender_email FROM senders WHERE sender_ref = $1
      UNION ALL
      SELECT receiver_email FROM receivers WHERE receiver_ref = $1
    ) x
   WHERE NULLIF(btrim(e), '') IS NOT NULL
)
SELECT * FROM (
  SELECT 'shipment'::text AS source, eq.id, eq.email_type::text AS "emailType",
         o.rgl_booking_number::text AS reference, eq.recipient_name::text AS "recipientName",
         eq.recipient_email::text AS "recipientEmail", eq.status::text AS status,
         eq.attempts AS attempts, eq.last_error::text AS "lastError",
         eq.created_at AS "createdAt", eq.sent_at AS "sentAt"
    FROM email_queue eq
    LEFT JOIN orders o ON o.id = eq.order_id
   WHERE lower(btrim(eq.recipient_email)) IN (SELECT email FROM addrs)
  UNION ALL
  SELECT 'kyc', k.id, 'KYC form', k.company::text, k.customer_name::text,
         k.customer_email::text, k.status::text, k.attempts, k.last_error::text,
         k.created_at, k.sent_at
    FROM kyc_email_queue k
   WHERE k.customer_id::text = $1
      OR lower(btrim(k.customer_email)) IN (SELECT email FROM addrs)
  UNION ALL
  SELECT 'confirmation', c.id, 'Booking confirmation', bc.form_id::text, NULL,
         c.recipient_email::text, c.status::text, c.attempts, c.last_error::text,
         c.created_at, c.sent_at
    FROM confirmation_email_queue c
    LEFT JOIN booking_confirmations bc ON bc.id = c.order_confirmation_id
   WHERE lower(btrim(c.recipient_email)) IN (SELECT email FROM addrs)
  UNION ALL
  SELECT 'invoice', q.id, q.email_type::text, q.item_ref::text, q.recipient_name::text,
         q.recipient_email::text, q.status::text, q.attempts, NULL,
         q.created_at, q.sent_at
    FROM invoice_email_queue q
   WHERE lower(btrim(q.recipient_email)) IN (SELECT email FROM addrs)
  UNION ALL
  SELECT 'signing', s.id, 'Signing request', r.request_no::text, s.recipient_name::text,
         s.recipient_email::text, s.status::text, s.attempts, s.last_error::text,
         s.created_at, s.sent_at
    FROM signing_email_queue s
    LEFT JOIN signing_requests r ON r.id = s.request_id
   WHERE lower(btrim(s.recipient_email)) IN (SELECT email FROM addrs)
  UNION ALL
  SELECT 'storage', st.id, 'Storage reminder', st.order_number::text,
         st.recipient_name::text, st.recipient_email::text, st.status::text,
         st.attempts, st.last_error::text, st.created_at, st.sent_at
    FROM storage_reminder_email_queue st
   WHERE lower(btrim(st.recipient_email)) IN (SELECT email FROM addrs)
) m
ORDER BY "createdAt" DESC NULLS LAST
LIMIT 500`;

export const getCustomerEmails = async (req, res) => {
  const zohoId = idOf(req);
  if (!zohoId) {
    return res
      .status(400)
      .json({ success: false, message: "Customer id is required" });
  }
  try {
    const { rows } = await pool.query(EMAILS_SQL, [zohoId]);
    return res.json({ success: true, emails: rows });
  } catch (err) {
    logger.error("Failed to load customer emails", { err: err.message });
    return res
      .status(500)
      .json({ success: false, message: "Failed to load emails" });
  }
};
