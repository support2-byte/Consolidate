import pool from "../../db/pool.js";
import logger from "../../lib/logger.js";

const BASE_CURRENCY = "AED";

const ROLES = {
  sender: { table: "senders", ref: "sender_ref", name: "sender_name" },
  receiver: { table: "receivers", ref: "receiver_ref", name: "receiver_name" },
};

const formatAddress = (addr) => {
  if (!addr) return null;
  let obj = addr;
  if (typeof addr === "string") {
    const t = addr.trim();
    if (!t.startsWith("{")) return t || null;
    try {
      obj = JSON.parse(t);
    } catch {
      return t;
    }
  }
  if (typeof obj !== "object") return null;
  const parts = [
    obj.address,
    obj.street2,
    obj.city,
    obj.state,
    obj.zip,
    obj.country,
  ]
    .map((p) => (p == null ? "" : String(p).trim()))
    .filter(Boolean);
  return parts.length ? parts.join(", ") : null;
};

const listSql = ({ table, ref, name }) => `
  WITH p AS (
    SELECT btrim(x.${ref}) AS zoho_id, x.order_id, x.${name} AS party_name, o.created_at
      FROM ${table} x
      JOIN orders o ON o.id = x.order_id
     WHERE btrim(COALESCE(x.${ref}, '')) <> ''
  ),
  agg AS (
    SELECT zoho_id,
           COUNT(DISTINCT order_id)::int AS orders_count,
           MAX(created_at) AS last_order_at,
           (array_agg(party_name ORDER BY created_at DESC))[1] AS party_name
      FROM p
     GROUP BY zoho_id
  )
  SELECT a.zoho_id AS "zohoId",
         COALESCE(NULLIF(btrim(c.contact_name), ''), a.party_name) AS name,
         c.email,
         c.phone_number AS phone,
         c.status,
         a.orders_count AS "ordersCount",
         a.last_order_at AS "lastOrderAt"
    FROM agg a
    LEFT JOIN customers c ON c.zoho_id::text = a.zoho_id
   ORDER BY a.last_order_at DESC NULLS LAST, name`;

const FINANCE_MAP_SQL = `
  SELECT customer_id::text AS "zohoId",
         COUNT(*) FILTER (WHERE status <> 'void')::int AS "invoicesCount",
         COALESCE(SUM(total * rate) FILTER (WHERE status <> 'void'), 0)::float8 AS invoiced,
         COALESCE(SUM(balance * rate) FILTER (WHERE status <> 'void'), 0)::float8 AS outstanding,
         COUNT(*) FILTER (WHERE status <> 'void' AND rate IS NULL)::int AS "missingRate"
    FROM (
      SELECT customer_id, status, total, balance,
             CASE WHEN currency_code = '${BASE_CURRENCY}' THEN 1 ELSE exchange_rate END AS rate
        FROM zoho_invoices
       WHERE customer_id IS NOT NULL
    ) z
   GROUP BY customer_id`;

const CUSTOMER_SQL = `
  SELECT zoho_id AS "zohoId", contact_name AS name, email, phone_number AS phone,
         address, zoho_notes AS notes, contact_type AS "contactType", status, created_time AS "createdTime"
    FROM customers
   WHERE zoho_id::text = $1`;

const SENDER_ORDERS_SQL = `
  SELECT * FROM (
    SELECT DISTINCT ON (o.id)
           o.id,
           btrim(o.rgl_booking_number) AS "formNo",
           o.booking_ref AS "bookingRef",
           o.tracking_id AS "trackingId",
           o.status,
           o.created_at AS "createdAt",
           s.sender_name AS "partyName",
           s.cnic,
           s.emirates_id AS "emiratesId",
           s.passport_number AS passport,
           (SELECT COALESCE(jsonb_agg(DISTINCT jsonb_build_object(
                      'zohoId', NULLIF(btrim(r2.receiver_ref), ''),
                      'name', NULLIF(btrim(r2.receiver_name), ''))), '[]'::jsonb)
              FROM receivers r2
             WHERE r2.order_id = o.id
               AND (NULLIF(btrim(r2.receiver_ref), '') IS NOT NULL
                    OR NULLIF(btrim(r2.receiver_name), '') IS NOT NULL)) AS counterparties
      FROM senders s
      JOIN orders o ON o.id = s.order_id
     WHERE btrim(s.sender_ref) = $1
     ORDER BY o.id, s.id
  ) t
  ORDER BY "createdAt" DESC NULLS LAST`;

const RECEIVER_ORDERS_SQL = `
  SELECT * FROM (
    SELECT DISTINCT ON (o.id)
           o.id,
           btrim(o.rgl_booking_number) AS "formNo",
           o.booking_ref AS "bookingRef",
           o.tracking_id AS "trackingId",
           o.status AS "orderStatus",
           COALESCE(NULLIF(btrim(r.status), ''), o.status) AS status,
           o.created_at AS "createdAt",
           r.receiver_name AS "partyName",
           r.eta,
           r.etd,
           r.total_number AS "totalNumber",
           r.total_weight AS "totalWeight",
           r.cnic,
           r.emirates_id AS "emiratesId",
           r.passport_number AS passport,
           (SELECT COALESCE(jsonb_agg(DISTINCT jsonb_build_object(
                      'zohoId', NULLIF(btrim(s2.sender_ref), ''),
                      'name', NULLIF(btrim(s2.sender_name), ''))), '[]'::jsonb)
              FROM senders s2
             WHERE s2.order_id = o.id
               AND (NULLIF(btrim(s2.sender_ref), '') IS NOT NULL
                    OR NULLIF(btrim(s2.sender_name), '') IS NOT NULL)) AS counterparties
      FROM receivers r
      JOIN orders o ON o.id = r.order_id
     WHERE btrim(r.receiver_ref) = $1
     ORDER BY o.id, r.id
  ) t
  ORDER BY "createdAt" DESC NULLS LAST`;

const INVOICES_SQL = `
  SELECT i.zoho_invoice_id AS id,
         i.invoice_number AS number,
         i.customer_name AS customer,
         i.status,
         i.currency_code AS currency,
         i.total::float8 AS total,
         i.balance::float8 AS balance,
         i.exchange_rate::float8 AS "exchangeRate",
         i.consignment_number AS "consignmentNumber",
         i.order_number AS "orderNumber",
         regexp_replace(lower(btrim(COALESCE(i.order_number, ''))), '[a-z]+$', '') AS "orderKey",
         o.id AS "orderId",
         btrim(o.rgl_booking_number) AS "formNo",
         o.booking_ref AS "bookingRef",
         to_char(i.invoice_date, 'YYYY-MM-DD') AS date,
         to_char(i.due_date, 'YYYY-MM-DD') AS "dueDate"
    FROM zoho_invoices i
    LEFT JOIN LATERAL (
      SELECT id, rgl_booking_number, booking_ref
        FROM orders
       WHERE btrim(COALESCE(i.order_number, '')) <> ''
         AND lower(btrim(rgl_booking_number)) =
             regexp_replace(lower(btrim(i.order_number)), '[a-z]+$', '')
       ORDER BY id
       LIMIT 1
    ) o ON true
   WHERE i.customer_id::text = $1
   ORDER BY i.invoice_date DESC NULLS LAST, i.zoho_invoice_id`;

const withAed = (d) => {
  const rate =
    d.currency === BASE_CURRENCY ? 1 : Number(d.exchangeRate) || null;
  return {
    ...d,
    exchangeRate: rate,
    totalAed: rate ? Number((d.total * rate).toFixed(2)) : null,
    balanceAed: rate ? Number((d.balance * rate).toFixed(2)) : null,
  };
};

export const getCustomerParties = async (req, res) => {
  const cfg = ROLES[req.params.role];
  if (!cfg) {
    return res
      .status(400)
      .json({ success: false, message: "Role must be sender or receiver" });
  }
  try {
    const { rows } = await pool.query(listSql(cfg));
    return res.json({ success: true, parties: rows });
  } catch (err) {
    logger.error("Failed to load customer parties", { err: err.message });
    return res
      .status(500)
      .json({ success: false, message: "Failed to load customers" });
  }
};

export const getPartyFinanceMap = async (req, res) => {
  try {
    const { rows } = await pool.query(FINANCE_MAP_SQL);
    const finance = rows.reduce((m, { zohoId, ...rest }) => {
      m[zohoId] = rest;
      return m;
    }, {});
    return res.json({ success: true, currency: BASE_CURRENCY, finance });
  } catch (err) {
    logger.error("Failed to load party finance map", { err: err.message });
    return res
      .status(500)
      .json({ success: false, message: "Failed to load finance summary" });
  }
};

export const getCustomerPartyOverview = async (req, res) => {
  const zohoId = String(req.params.zoho_id || "").trim();
  if (!zohoId) {
    return res
      .status(400)
      .json({ success: false, message: "Customer id is required" });
  }
  try {
    const [cust, asSender, asReceiver] = await Promise.all([
      pool.query(CUSTOMER_SQL, [zohoId]),
      pool.query(SENDER_ORDERS_SQL, [zohoId]),
      pool.query(RECEIVER_ORDERS_SQL, [zohoId]),
    ]);

    const row = cust.rows[0];
    if (!row && !asSender.rows.length && !asReceiver.rows.length) {
      return res
        .status(404)
        .json({ success: false, message: "Customer not found" });
    }

    const fallbackName =
      asSender.rows[0]?.partyName || asReceiver.rows[0]?.partyName || null;

    const newest = [...asSender.rows, ...asReceiver.rows].sort(
      (a, b) => new Date(b.createdAt) - new Date(a.createdAt),
    );
    const latest = (key) => {
      const hit = newest.find((o) => o[key] && String(o[key]).trim());
      return hit ? String(hit[key]).trim() : null;
    };

    const customer = {
      zohoId,
      name: row?.name || fallbackName,
      email: row?.email || null,
      phone: row?.phone || null,
      address: formatAddress(row?.address),
      notes: row?.notes || null,
      emiratesId: latest("emiratesId"),
      cnic: latest("cnic"),
      passport: latest("passport"),
      contactType: row?.contactType || null,
      status: row ? !!row.status : null,
      createdTime: row?.createdTime || null,
      inCustomers: !!row,
    };

    return res.json({
      success: true,
      customer,
      senderOrders: asSender.rows,
      receiverOrders: asReceiver.rows,
    });
  } catch (err) {
    logger.error("Failed to load customer overview", { err: err.message });
    return res
      .status(500)
      .json({ success: false, message: "Failed to load customer" });
  }
};

export const getCustomerPartyInvoices = async (req, res) => {
  const zohoId = String(req.params.zoho_id || "").trim();
  if (!zohoId) {
    return res
      .status(400)
      .json({ success: false, message: "Customer id is required" });
  }
  try {
    const { rows } = await pool.query(INVOICES_SQL, [zohoId]);
    return res.json({
      success: true,
      currency: BASE_CURRENCY,
      invoices: rows.map(withAed),
    });
  } catch (err) {
    logger.error("Failed to load customer invoices", { err: err.message });
    return res
      .status(500)
      .json({ success: false, message: "Failed to load invoices" });
  }
};
