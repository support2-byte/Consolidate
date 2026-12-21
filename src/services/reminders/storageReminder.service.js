import pool from "../../db/pool.js";
import logger from "../../lib/logger.js";
import { FREE_STORAGE_DAYS, dayNumber, ymd } from "../reports/reportBuilder.js";
import { money, int } from "../reports/reportTemplate.js";
import { loadItemContainers } from "../orders/collectionContainers.js";
import {
  buildStorageReminderSubject,
  renderStorageReminderHtml,
} from "./storageReminderEmail.js";

export const DEFAULT_STORAGE_RATE_AED = 50;
export const SEND_AFTER_DAYS = 0;

const RATE_KEY = /^storage[\s_-]*rate$/i;
const FREE_DAYS_KEY = /^(storage[\s_-]*)?free[\s_-]*(storage[\s_-]*)?days$/i;
const VALUE_FIELDS = ["value", "setting_value", "val", "amount"];
const MONTHS = [
  "Jan",
  "Feb",
  "Mar",
  "Apr",
  "May",
  "Jun",
  "Jul",
  "Aug",
  "Sep",
  "Oct",
  "Nov",
  "Dec",
];

const isRfd = (status) =>
  String(status ?? "")
    .trim()
    .toLowerCase() === "ready for delivery";

const round2 = (n) => Number(Number(n || 0).toFixed(2));

const addDays = (iso, days) => {
  const [y, m, d] = iso.split("-").map(Number);
  return new Date(Date.UTC(y, m - 1, d + days)).toISOString().slice(0, 10);
};

const formatDay = (iso) => {
  const [y, m, d] = iso.split("-");
  return `${d} ${MONTHS[Number(m) - 1]} ${y}`;
};

const readSetting = (rows, keyPattern, fallback) => {
  const row = rows.find((r) =>
    Object.values(r).some(
      (v) => typeof v === "string" && keyPattern.test(v.trim()),
    ),
  );
  if (!row) return fallback;
  for (const field of VALUE_FIELDS) {
    const raw = row[field];
    if (raw === null || raw === undefined || String(raw).trim() === "") {
      continue;
    }
    const n = Number(raw);
    if (Number.isFinite(n) && n >= 0) return n;
  }
  return fallback;
};

export const readStorageSettings = (rows) => ({
  rate: readSetting(rows, RATE_KEY, DEFAULT_STORAGE_RATE_AED),
  freeDays: Math.floor(readSetting(rows, FREE_DAYS_KEY, FREE_STORAGE_DAYS)),
});

export const getStorageSettings = async () => {
  try {
    const { rows } = await pool.query("SELECT * FROM system_settings");
    return readStorageSettings(rows);
  } catch (err) {
    logger.warn("Storage settings lookup failed, using defaults", {
      err: err.message,
    });
    return readStorageSettings([]);
  }
};

const ITEMS_SQL = `
  SELECT oi.id AS item_id, oi.order_id, oi.item_ref, oi.type,
         oi.category, oi.subcategory,
         COALESCE(NULLIF(oi.status, ''), oi.consignment_status, '') AS item_status,
         COALESCE(oi.total_number, 0)::int AS total_qty,
         COALESCE(NULLIF(oi.weight, 0), oi.total_weight, 0)::float8 AS weight,
         GREATEST(0, COALESCE(oi.remaining_qty, oi.total_number, 0))::int AS remaining_qty,
         o.tracking_id AS order_tracking_id, o.booking_ref, o.rgl_booking_number,
         o.storage_rate AS order_storage_rate,
         o.storage_free_days AS order_storage_free_days,
         COALESCE(pl.name, o.place_of_delivery::text) AS warehouse,
         r.id AS receiver_id, r.receiver_ref, r.email_opt_in,
         COALESCE(kyc.name, cust.contact_name, r.receiver_name) AS recipient_name,
         COALESCE(kyc.email, cust.email, r.receiver_email) AS recipient_email,
         snd.sender_ref, snd.email_opt_in AS sender_opt_in,
         snd.name AS sender_recipient_name, snd.email AS sender_recipient_email
    FROM order_items oi
    JOIN orders o ON o.id = oi.order_id
    JOIN receivers r ON r.id = oi.receiver_id
    LEFT JOIN LATERAL (
      SELECT p.name FROM places p
       WHERE p.id::text = btrim(o.place_of_delivery::text)
          OR lower(btrim(p.name)) = lower(btrim(o.place_of_delivery::text))
       LIMIT 1
    ) pl ON TRUE
    LEFT JOIN LATERAL (
      SELECT kf.name, kf.email
        FROM kyc_form kf
       WHERE kf.customer_ref = r.receiver_ref AND kf.status = 'approved'
       ORDER BY kf.created_at DESC
       LIMIT 1
    ) kyc ON TRUE
    LEFT JOIN customers cust ON cust.zoho_id = r.receiver_ref
    LEFT JOIN LATERAL (
      SELECT s.sender_ref, s.email_opt_in,
             COALESCE(skyc.name, scust.contact_name, s.sender_name) AS name,
             COALESCE(skyc.email, scust.email, s.sender_email) AS email
        FROM senders s
        LEFT JOIN LATERAL (
          SELECT kf.name, kf.email
            FROM kyc_form kf
           WHERE kf.customer_ref = s.sender_ref AND kf.status = 'approved'
           ORDER BY kf.created_at DESC
           LIMIT 1
        ) skyc ON TRUE
        LEFT JOIN customers scust ON scust.zoho_id = s.sender_ref
       WHERE s.order_id = o.id
       ORDER BY s.id
       LIMIT 1
    ) snd ON TRUE
   WHERE GREATEST(0, COALESCE(oi.remaining_qty, oi.total_number, 0)) > 0
     AND o.status IS DISTINCT FROM 'Cancelled'
     AND ($1::int[] IS NULL OR oi.id = ANY($1::int[]))
     AND EXISTS (
       SELECT 1 FROM order_tracking t
        WHERE t.order_id = oi.order_id
          AND t.item_ref = oi.item_ref
          AND t.status = 'Ready for Delivery'
     )
   ORDER BY oi.id`;

const RFD_SQL = `
  SELECT oi.id AS item_id, t.container_id, MAX(t.created_time) AS rfd_time
    FROM order_items oi
    JOIN order_tracking t
      ON t.order_id = oi.order_id AND t.item_ref = oi.item_ref
   WHERE oi.id = ANY($1::int[]) AND t.status = 'Ready for Delivery'
   GROUP BY oi.id, t.container_id`;

const LATEST_STATUS_SQL = `
  SELECT DISTINCT ON (oi.id, t.container_id)
         oi.id AS item_id, t.container_id, t.status
    FROM order_items oi
    JOIN order_tracking t
      ON t.order_id = oi.order_id AND t.item_ref = oi.item_ref
   WHERE oi.id = ANY($1::int[])
   ORDER BY oi.id, t.container_id, t.created_time DESC, t.id DESC`;

const isClosed = (status) => {
  const text = String(status ?? "");
  if (/\b(rejected|cancelled|canceled)\b/i.test(text)) return true;
  return (
    /\bdelivered\b/i.test(text) &&
    !/partial|not\s+delivered|undelivered/i.test(text)
  );
};

const CONSIGNMENT_SQL = `
  SELECT a.detail_id, a.cid,
         COALESCE(cons.consignment_number, lc.consignment_number) AS consignment_number
    FROM (
      SELECT DISTINCT ON (h.detail_id, h.cid)
             h.detail_id, h.cid, h.consignment_id, h.action_type
        FROM container_assignment_history h
       WHERE h.detail_id = ANY($1::int[])
       ORDER BY h.detail_id, h.cid, h.id DESC
    ) a
    LEFT JOIN consignments cons ON cons.id = a.consignment_id
    LEFT JOIN LATERAL (
      SELECT c2.consignment_number
        FROM container_consignment_history cch
        JOIN consignments c2 ON c2.id = cch.consignment_id
       WHERE a.consignment_id IS NULL
         AND cch.container_id = a.cid
       ORDER BY cch.active DESC NULLS LAST, cch.id DESC
       LIMIT 1
    ) lc ON TRUE
   WHERE a.action_type = 'ASSIGN'`;

const rfdTimeFor = (rfdTimes, cid) =>
  rfdTimes.get(cid) ?? rfdTimes.get(null) ?? rfdTimes.get("latest") ?? null;

const numberOr = (value, fallback) =>
  value === null || value === undefined || value === ""
    ? fallback
    : Number(value);

export const evaluateItem = ({
  item,
  containers,
  rfdTimes,
  consignments,
  today,
  delivered = new Set(),
  defaultFreeDays = FREE_STORAGE_DAYS,
  defaultRate = DEFAULT_STORAGE_RATE_AED,
  minDays = SEND_AFTER_DAYS,
}) => {
  if (isClosed(item.item_status)) return null;
  const todayNo = dayNumber(today);
  const freeDays = numberOr(item.order_storage_free_days, defaultFreeDays);
  const rate = numberOr(item.order_storage_rate, defaultRate);
  const slots = containers.length
    ? containers
        .filter(
          (c) =>
            isRfd(c.status) && c.remaining > 0 && !delivered.has(String(c.cid)),
        )
        .map((c) => ({ cid: c.cid, qty: c.remaining }))
    : isRfd(item.item_status) && !delivered.has("null")
      ? [{ cid: null, qty: item.remaining_qty }]
      : [];

  const due = [];
  for (const slot of slots) {
    const day = ymd(rfdTimeFor(rfdTimes, slot.cid));
    if (!day) continue;
    const days = Math.max(0, todayNo - dayNumber(day));
    if (days >= minDays) due.push({ ...slot, day, days });
  }
  if (!due.length) return null;

  const rawQty = due.reduce((sum, s) => sum + s.qty, 0);
  const qty = Math.min(rawQty, item.remaining_qty);
  if (qty <= 0) return null;
  const scale = rawQty > qty ? qty / rawQty : 1;

  let dailyCharge = 0;
  let accrued = 0;
  for (const s of due) {
    const billable = Math.max(0, s.days - freeDays);
    if (billable > 0) {
      dailyCharge += rate * s.qty * scale;
      accrued += rate * s.qty * scale * billable;
    }
  }

  const oldest = due.reduce((a, b) => (b.days > a.days ? b : a));
  const billableDays = Math.max(0, oldest.days - freeDays);
  const perUnit =
    item.total_qty > 0 ? Number(item.weight) / item.total_qty : item.weight;
  const numbers = new Set(
    due
      .map((s) => consignments.get(s.cid))
      .filter(Boolean)
      .map((n) => String(n).trim().toLowerCase()),
  );

  return {
    itemId: Number(item.item_id),
    orderId: Number(item.order_id),
    receiverId: Number(item.receiver_id),
    itemRef: item.item_ref || "",
    orderNumber: item.rgl_booking_number || item.order_tracking_id || "-",
    shipmentReference:
      [item.category, item.subcategory]
        .map((v) => String(v || "").trim())
        .filter(Boolean)
        .join(" - ") || "-",
    warehouse: item.warehouse || "-",
    unit: item.type ? String(item.type).toUpperCase() : "PKGS",
    recipients: [
      {
        type: "receiver",
        name: item.recipient_name || "Valued Customer",
        email: String(item.recipient_email || "").trim(),
        optIn: item.email_opt_in !== false,
        ref: String(item.receiver_ref || "").trim() || "-",
      },
      {
        type: "sender",
        name: item.sender_recipient_name || "Valued Customer",
        email: String(item.sender_recipient_email || "").trim(),
        optIn: item.sender_opt_in !== false,
        ref: String(item.sender_ref || "").trim() || "-",
      },
    ],
    qty,
    weightKg: round2(perUnit * qty),
    rfdDate: oldest.day,
    elapsedDays: oldest.days,
    freeDays,
    billableDays,
    rate,
    dailyCharge: round2(dailyCharge),
    accrued: round2(accrued),
    showCharges: billableDays > 0 && rate > 0,
    showFreeNotice: billableDays === 0,
    freeEndDay: addDays(oldest.day, freeDays),
    freeDaysLeft: Math.max(0, freeDays - oldest.days),
    consignmentCount: numbers.size ? String(numbers.size) : "-",
  };
};

export const loadStorageReminderCandidates = async ({
  itemIds = null,
  now = new Date(),
  settings = null,
  minDays = SEND_AFTER_DAYS,
} = {}) => {
  const { rows: items } = await pool.query(ITEMS_SQL, [itemIds]);
  if (!items.length) return [];

  const defaults = settings || (await getStorageSettings());
  const ids = items.map((i) => Number(i.item_id));
  const today = ymd(now);

  const [containersByItem, rfdRes, consRes, latestRes] = await Promise.all([
    loadItemContainers(pool, ids),
    pool.query(RFD_SQL, [ids]),
    pool.query(CONSIGNMENT_SQL, [ids]),
    pool.query(LATEST_STATUS_SQL, [ids]),
  ]);

  const deliveredByItem = new Map();
  for (const r of latestRes.rows) {
    if (!isClosed(r.status)) continue;
    const id = Number(r.item_id);
    if (!deliveredByItem.has(id)) deliveredByItem.set(id, new Set());
    deliveredByItem.get(id).add(String(r.container_id));
  }

  const rfdByItem = new Map();
  for (const r of rfdRes.rows) {
    const id = Number(r.item_id);
    if (!rfdByItem.has(id)) rfdByItem.set(id, new Map());
    const m = rfdByItem.get(id);
    const cid = r.container_id == null ? null : Number(r.container_id);
    m.set(cid, r.rfd_time);
    const latest = m.get("latest");
    if (!latest || new Date(r.rfd_time) > new Date(latest)) {
      m.set("latest", r.rfd_time);
    }
  }

  const consByItem = new Map();
  for (const r of consRes.rows) {
    const id = Number(r.detail_id);
    if (!consByItem.has(id)) consByItem.set(id, new Map());
    consByItem.get(id).set(Number(r.cid), r.consignment_number);
  }

  const out = [];
  for (const item of items) {
    const id = Number(item.item_id);
    const candidate = evaluateItem({
      item,
      containers: containersByItem.get(id) || [],
      rfdTimes: rfdByItem.get(id) || new Map(),
      consignments: consByItem.get(id) || new Map(),
      delivered: deliveredByItem.get(id) || new Set(),
      today,
      defaultFreeDays: defaults.freeDays,
      defaultRate: defaults.rate,
      minDays,
    });
    if (candidate) out.push(candidate);
  }
  return out;
};

export const loadOrderStorageItems = async (orderId, now = new Date()) => {
  const settings = await getStorageSettings();
  const { rows } = await pool.query(
    "SELECT id FROM order_items WHERE order_id = $1",
    [orderId],
  );
  if (!rows.length) return { items: [], settings };
  const items = await loadStorageReminderCandidates({
    itemIds: rows.map((r) => Number(r.id)),
    now,
    settings,
    minDays: 0,
  });
  return { items, settings };
};

export const buildStorageReminderValues = (c, recipient, today) => ({
  Report_Date: formatDay(today),
  Customer_Name: recipient.name,
  Order_Number: c.orderNumber,
  Customer_Reference: recipient.ref,
  Shipment_Reference: c.shipmentReference,
  RFD_Date: formatDay(c.rfdDate),
  Warehouse: c.warehouse,
  Consignment_Count: c.consignmentCount,
  Pending_Packages: int(c.qty),
  Package_Unit: c.unit,
  Pending_Weight_KG: money(c.weightKg),
  Elapsed_Days: String(c.elapsedDays),
  Free_Days: String(c.freeDays),
  Free_End_Date: formatDay(c.freeEndDay),
  Free_Days_Left_Text:
    c.freeDaysLeft > 0
      ? `${c.freeDaysLeft} free day${c.freeDaysLeft === 1 ? "" : "s"} remaining.`
      : "Today is your last free storage day.",
  Billable_Days: String(c.billableDays),
  Daily_Storage_AED: money(c.dailyCharge),
  Accrued_Storage_AED: money(c.accrued),
});

const INSERT_SQL = `
  INSERT INTO storage_reminder_email_queue (
    order_id, order_item_id, receiver_id, item_ref, order_number,
    recipient_name, recipient_email, reminder_date, rfd_date, pending_qty,
    pending_weight, elapsed_days, billable_days, daily_rate, accrued_amount,
    subject, body_html, queued_by, recipient_type, free_days
  ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8::date,$9::date,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20)
  ON CONFLICT (order_item_id, reminder_date, recipient_type) DO UPDATE SET
    receiver_id = EXCLUDED.receiver_id,
    item_ref = EXCLUDED.item_ref,
    order_number = EXCLUDED.order_number,
    recipient_name = EXCLUDED.recipient_name,
    recipient_email = EXCLUDED.recipient_email,
    rfd_date = EXCLUDED.rfd_date,
    pending_qty = EXCLUDED.pending_qty,
    pending_weight = EXCLUDED.pending_weight,
    elapsed_days = EXCLUDED.elapsed_days,
    billable_days = EXCLUDED.billable_days,
    free_days = EXCLUDED.free_days,
    daily_rate = EXCLUDED.daily_rate,
    accrued_amount = EXCLUDED.accrued_amount,
    subject = EXCLUDED.subject,
    body_html = EXCLUDED.body_html,
    queued_by = EXCLUDED.queued_by
  WHERE storage_reminder_email_queue.status = 'pending'
  RETURNING (xmax = 0) AS inserted`;

export const queueStorageReminders = async ({
  now = new Date(),
  queuedBy = "system",
} = {}) => {
  const today = ymd(now);
  const settings = await getStorageSettings();
  const candidates = await loadStorageReminderCandidates({ now, settings });

  await pool.query(
    `UPDATE storage_reminder_email_queue
        SET status = 'skipped', last_error = 'Superseded by a newer reminder'
      WHERE status = 'pending' AND reminder_date < $1::date`,
    [today],
  );

  const { rowCount: skippedCollected } = await pool.query(
    `UPDATE storage_reminder_email_queue
        SET status = 'skipped',
            last_error = 'Collected or no longer eligible for storage reminders'
      WHERE status = 'pending'
        AND NOT (order_item_id = ANY($1::int[]))`,
    [candidates.map((c) => c.itemId)],
  );

  const summary = {
    skippedCollected,
    date: today,
    rate: settings.rate,
    freeDays: settings.freeDays,
    eligible: candidates.length,
    queued: 0,
    refreshed: 0,
    alreadyQueued: 0,
    noEmail: 0,
    optedOut: 0,
    duplicateEmail: 0,
  };

  for (const c of candidates) {
    const seen = new Set();
    for (const recipient of c.recipients) {
      if (!recipient.optIn) {
        summary.optedOut += 1;
        continue;
      }
      if (!recipient.email) {
        summary.noEmail += 1;
        continue;
      }
      const emailKey = recipient.email.toLowerCase();
      if (seen.has(emailKey)) {
        summary.duplicateEmail += 1;
        continue;
      }
      seen.add(emailKey);

      const values = buildStorageReminderValues(c, recipient, today);
      const { rows } = await pool.query(INSERT_SQL, [
        c.orderId,
        c.itemId,
        c.receiverId,
        c.itemRef,
        c.orderNumber,
        recipient.name,
        recipient.email,
        today,
        c.rfdDate,
        c.qty,
        c.weightKg,
        c.elapsedDays,
        c.billableDays,
        c.rate,
        c.accrued,
        buildStorageReminderSubject(c.orderNumber),
        renderStorageReminderHtml(values, {
          showCharges: c.showCharges,
          showFreeNotice: c.showFreeNotice,
        }),
        queuedBy,
        recipient.type,
        c.freeDays,
      ]);
      if (!rows.length) summary.alreadyQueued += 1;
      else if (rows[0].inserted) summary.queued += 1;
      else summary.refreshed += 1;
    }
  }

  logger.info("[STORAGE-REMINDER] queued", summary);
  return summary;
};
