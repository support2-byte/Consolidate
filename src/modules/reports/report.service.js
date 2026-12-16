import pool from "../../db/pool.js";
import logger from "../../lib/logger.js";
import {
  buildRfdReport,
  buildStatusReport,
  buildCollectionsReport,
  partyInvoices,
  REPORT_TZ,
} from "../../services/reports/reportBuilder.js";

const dayKey = (d) =>
  new Intl.DateTimeFormat("en-CA", {
    timeZone: REPORT_TZ,
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
  }).format(d);

const RFD_LATERAL = `
  LEFT JOIN LATERAL (
    SELECT t.created_time
      FROM order_tracking t
     WHERE t.order_id = oi.order_id
       AND t.item_ref = oi.item_ref
       AND t.status = 'Ready for Delivery'
     ORDER BY t.created_time DESC, t.id DESC
     LIMIT 1
  ) rfd ON TRUE`;

const norm = (v) =>
  String(v ?? "")
    .trim()
    .toLowerCase();

const formKeyOf = (v) => norm(v).replace(/[a-z]+$/, "");

const digitKeyOf = (v) => {
  const runs = String(v ?? "").match(/\d{4,}/g);
  return runs && runs.length === 1 ? runs[0].replace(/^0+/, "") || null : null;
};

const mapAssigns = (rows) =>
  rows.map((a) => ({
    detailId: Number(a.detail_id),
    consignmentNumber: a.consignment_number,
    containerNumber: a.container_number,
    assignedQty: Number(a.assigned_qty) || 0,
  }));

const loadAssigns = async (itemIds) => {
  if (!itemIds.length) return [];
  const { rows } = await pool.query(
    `SELECT a.detail_id, a.assigned_qty, cm.container_number,
            COALESCE(cons.consignment_number, lc.consignment_number) AS consignment_number
       FROM (
         SELECT DISTINCT ON (h.detail_id, h.cid)
                h.detail_id, h.cid, h.consignment_id, h.assigned_qty, h.action_type
           FROM container_assignment_history h
          WHERE h.detail_id = ANY($1::int[])
          ORDER BY h.detail_id, h.cid, h.id DESC
       ) a
       LEFT JOIN container_master cm ON cm.cid = a.cid
       LEFT JOIN consignments cons   ON cons.id = a.consignment_id
       LEFT JOIN LATERAL (
         SELECT c2.consignment_number
           FROM container_consignment_history cch
           JOIN consignments c2 ON c2.id = cch.consignment_id
          WHERE a.consignment_id IS NULL
            AND cch.container_id = a.cid
          ORDER BY cch.active DESC NULLS LAST, cch.id DESC
          LIMIT 1
       ) lc ON TRUE
      WHERE a.action_type = 'ASSIGN'`,
    [itemIds],
  );
  return mapAssigns(rows);
};

const loadShipping = async (itemIds) => {
  if (!itemIds.length) return [];
  const { rows } = await pool.query(
    `SELECT a.detail_id, cm.container_size, cm.container_type,
            c.consignment_number, c.voyage, c.seal_no, v.name AS vessel,
            COALESCE(NULLIF(TRIM(c.shipping_line_name), ''), sl.name,
                     NULLIF(TRIM(c.shipping_line::text), '')) AS shipping_line
       FROM (
         SELECT DISTINCT ON (h.detail_id, h.cid)
                h.detail_id, h.cid, h.consignment_id, h.action_type
           FROM container_assignment_history h
          WHERE h.detail_id = ANY($1::int[])
          ORDER BY h.detail_id, h.cid, h.id DESC
       ) a
       LEFT JOIN container_master cm ON cm.cid = a.cid
       LEFT JOIN LATERAL (
         SELECT cch.consignment_id
           FROM container_consignment_history cch
          WHERE a.consignment_id IS NULL
            AND cch.container_id = a.cid
          ORDER BY cch.active DESC NULLS LAST, cch.id DESC
          LIMIT 1
       ) lc ON TRUE
       LEFT JOIN consignments c ON c.id = COALESCE(a.consignment_id, lc.consignment_id)
       LEFT JOIN vessels v ON v.id = c.vessel
       LEFT JOIN shipping_lines sl
         ON sl.id::text = COALESCE(NULLIF(TRIM(c.shipping_line_id::text), ''),
                                   NULLIF(TRIM(c.shipping_line::text), ''))
      WHERE a.action_type = 'ASSIGN'`,
    [itemIds],
  );
  return rows.map((r) => ({
    detailId: Number(r.detail_id),
    consignmentNumber: r.consignment_number,
    vessel: r.vessel,
    voyage: r.voyage,
    shippingLine: r.shipping_line,
    sealNo: r.seal_no,
    size: r.container_size,
    type: r.container_type,
  }));
};

const buildKeyIndex = (orders) => {
  const exact = new Map();
  const digits = new Map();
  const put = (m, k, fk) => {
    if (k && !m.has(k)) m.set(k, fk);
  };
  for (const o of orders) {
    const fk = formKeyOf(o.formNo);
    if (!fk) continue;
    put(exact, norm(o.formNo), fk);
    put(exact, fk, fk);
    put(exact, norm(o.bookingRef), fk);
    put(digits, digitKeyOf(fk), fk);
  }
  return { exact, digits };
};

const resolveFormKey = (inv, idx) => {
  const on = norm(inv.order_number);
  const tokens = (String(inv.order_number ?? "").match(/\d{4,}/g) || []).map(
    (t) => t.replace(/^0+/, ""),
  );
  return (
    idx.exact.get(on) ??
    idx.exact.get(on.replace(/[a-z]+$/, "")) ??
    tokens.map((t) => idx.digits.get(t)).find(Boolean) ??
    idx.exact.get(norm(inv.reference_number)) ??
    null
  );
};

const INVOICE_SQL = `
  SELECT order_number, reference_number,
         regexp_replace(lower(btrim(consignment_number)), '^c(?=[0-9])', '') AS cons,
         customer_name, currency_code,
         COALESCE(total, 0)::float8   AS total,
         COALESCE(balance, 0)::float8 AS balance,
         exchange_rate::float8        AS rate,
         payment_mode,
         status,
         COALESCE(
           CASE
             WHEN last_payment_date IS NOT NULL
               THEN last_payment_date::date = $3::date
             -- sync does not fill last_payment_date: for an invoice that has
             -- a payment, use the day Zoho last modified it (UAE time)
             WHEN COALESCE(total, 0) - COALESCE(balance, 0) > 0
               THEN (last_modified_time::timestamptz AT TIME ZONE 'Asia/Dubai')::date = $3::date
           END, false) AS paid_today
    FROM zoho_invoices
   WHERE COALESCE(status, '') <> 'void'
     AND (
          lower(btrim(order_number)) = ANY($1::text[])
       OR regexp_replace(lower(btrim(order_number)), '[a-z]+$', '') = ANY($1::text[])
       OR lower(btrim(reference_number)) = ANY($1::text[])
       OR EXISTS (
            SELECT 1
              FROM regexp_matches(COALESCE(order_number, ''), '[0-9]{4,}', 'g') AS m(parts)
             WHERE ltrim((m.parts)[1], '0') = ANY($2::text[])
          )
     )`;

const loadInvoices = async (orders, today) => {
  const idx = buildKeyIndex(orders);
  if (!idx.exact.size) return { fetched: 0, invoices: [], unmatched: [] };

  const { rows } = await pool.query(INVOICE_SQL, [
    [...idx.exact.keys()],
    [...idx.digits.keys()],
    today,
  ]);

  const invoices = [];
  const unmatched = [];
  for (const i of rows) {
    const formKey = resolveFormKey(i, idx);
    if (!formKey) {
      unmatched.push(i.order_number);
      continue;
    }
    invoices.push({
      formKey,
      cons: i.cons,
      customer: i.customer_name,
      currency: i.currency_code,
      total: i.total,
      balance: i.balance,
      rate: i.rate,
      mode: i.payment_mode,
      status: i.status,
      paidToday: i.paid_today === true,
    });
  }
  return { fetched: rows.length, invoices, unmatched };
};

const loadPortConsignments = async (column, port, tag) => {
  if (!["destination", "origin"].includes(column))
    throw new Error("bad column");
  const { rows } = await pool.query(
    `SELECT DISTINCT regexp_replace(lower(btrim(c.consignment_number)), '^c(?=[0-9])', '') AS cons
       FROM consignments c
       JOIN places p ON lower(btrim(p.name)) = lower(btrim(c.${column}))
      WHERE lower(btrim(p.port)) = $1
        AND c.consignment_number IS NOT NULL`,
    [port],
  );
  const set = new Set(rows.map((r) => r.cons));

  try {
    const { rows: st } = await pool.query(
      `SELECT COUNT(*)::int AS total,
              COUNT(*) FILTER (WHERE NULLIF(btrim(c.${column}), '') IS NOT NULL)::int AS with_value,
              COUNT(*) FILTER (WHERE EXISTS (
                SELECT 1 FROM places p WHERE lower(btrim(p.name)) = lower(btrim(c.${column}))
              ))::int AS place_matched,
              COUNT(*) FILTER (WHERE EXISTS (
                SELECT 1 FROM places p
                 WHERE lower(btrim(p.name)) = lower(btrim(c.${column}))
                   AND lower(btrim(p.port)) = $1
              ))::int AS port_matched
         FROM consignments c`,
      [port],
    );
    const { rows: unm } = await pool.query(
      `SELECT DISTINCT c.${column} AS v
         FROM consignments c
        WHERE NULLIF(btrim(c.${column}), '') IS NOT NULL
          AND NOT EXISTS (
            SELECT 1 FROM places p WHERE lower(btrim(p.name)) = lower(btrim(c.${column})))
        LIMIT 10`,
    );
    const { rows: ports } = await pool.query(
      `SELECT DISTINCT port FROM places WHERE port ILIKE $1 LIMIT 10`,
      [`%${port.slice(0, 3)}%`],
    );
    logger.info(`[${tag}-CHECK] consignments`, {
      column,
      ...st[0],
      numbers: [...set].slice(0, 10),
      valuesWithoutPlace: unm.map((r) => r.v),
      portValuesLike: ports.map((r) => r.port),
    });
  } catch (err) {
    logger.error(`[${tag}-CHECK] diagnostics failed`, { err: err.message });
  }
  return set;
};

const REGIONS = {
  dubai: { column: "destination", port: "dubai", tag: "DUBAI" },
  karachi: { column: "origin", port: "karachi", tag: "KARACHI" },
};
const loadRegionConsignments = (region) =>
  loadPortConsignments(
    REGIONS[region].column,
    REGIONS[region].port,
    REGIONS[region].tag,
  );

const isRegionAssign = (set, a) =>
  set.has(
    String(a.consignmentNumber ?? "")
      .trim()
      .toLowerCase()
      .replace(/^c(?=[0-9])/, ""),
  );

const logInvoiceSample = async (tag, orders) => {
  try {
    const { rows } = await pool.query(
      `SELECT order_number, reference_number, consignment_number, status
         FROM zoho_invoices ORDER BY id DESC LIMIT 5`,
    );
    logger.warn(`[${tag}] no invoice matched any order`, {
      forms: orders.slice(0, 5).map((o) => [o.formNo, o.bookingRef]),
      latestInvoices: rows,
    });
  } catch (err) {
    logger.warn(`[${tag}] invoice sample failed`, { err: err.message });
  }
};

const RFD_STATUS = "Ready for Delivery";

export const generateRfdReport = async (
  now = new Date(),
  { dubaiOnly = false, karachiOnly = false } = {},
) => {
  const t0 = Date.now();
  const today = dayKey(now);
  const empty = () =>
    buildRfdReport({ items: [], assigns: [], invoices: [], now });

  const { rows: consRows } = await pool.query(
    `SELECT id FROM consignments WHERE status = $1`,
    [RFD_STATUS],
  );
  const consIds = consRows.map((r) => Number(r.id));
  let consAssigns = [];
  if (consIds.length) {
    const { rows } = await pool.query(
      `SELECT a.detail_id, a.assigned_qty, cm.container_number, cons.consignment_number
         FROM (
           SELECT DISTINCT ON (h.detail_id, h.cid)
                  h.detail_id, h.cid, h.consignment_id, h.assigned_qty, h.action_type
             FROM container_assignment_history h
            WHERE h.consignment_id = ANY($1::int[])
            ORDER BY h.detail_id, h.cid, h.id DESC
         ) a
         LEFT JOIN container_master cm ON cm.cid = a.cid
         LEFT JOIN consignments cons   ON cons.id = a.consignment_id
        WHERE a.action_type = 'ASSIGN'`,
      [consIds],
    );
    consAssigns = mapAssigns(rows);
  }

  const { rows: statusRows } = await pool.query(
    `SELECT oi.id
       FROM order_items oi
      WHERE COALESCE(NULLIF(oi.status, ''), oi.consignment_status, '') = $1`,
    [RFD_STATUS],
  );
  const itemWiseIds = new Set(statusRows.map((r) => Number(r.id)));
  const itemAssigns = await loadAssigns([...itemWiseIds]);

  const assignsByItem = new Map();
  for (const a of itemAssigns) {
    if (!assignsByItem.has(a.detailId)) assignsByItem.set(a.detailId, []);
    assignsByItem.get(a.detailId).push(a);
  }
  for (const a of consAssigns) {
    if (itemWiseIds.has(a.detailId)) continue;
    if (!assignsByItem.has(a.detailId)) assignsByItem.set(a.detailId, []);
    assignsByItem.get(a.detailId).push(a);
  }
  const itemIds = [...new Set([...itemWiseIds, ...assignsByItem.keys()])];
  if (!itemIds.length) return empty();

  const { rows: itemRows } = await pool.query(
    `SELECT oi.id AS item_id, oi.order_id, o.rgl_booking_number AS form_no,
            o.booking_ref, o.created_at, s.sender_name, r.receiver_name,
            COALESCE(oi.total_number, 0)::int AS total_qty,
            COALESCE(oi.weight, 0)::float8 AS weight,
            GREATEST(0, COALESCE(oi.remaining_qty, oi.total_number, 0))::int AS remaining_qty,
            rfd.created_time AS rfd_time
       FROM order_items oi
       JOIN orders o    ON o.id = oi.order_id
       JOIN receivers r ON r.id = oi.receiver_id
       LEFT JOIN senders s ON s.order_id = o.id
       ${RFD_LATERAL}
      WHERE oi.id = ANY($1::int[])`,
    [itemIds],
  );

  const items = itemRows
    .map((r) => {
      const id = Number(r.item_id);
      const assigned = (assignsByItem.get(id) || []).reduce(
        (n, a) => n + a.assignedQty,
        0,
      );
      const total = Number(r.total_qty);
      const left = Number(r.remaining_qty);
      const remaining = itemWiseIds.has(id)
        ? left
        : Math.min(assigned || left, left);
      return {
        itemId: id,
        orderId: Number(r.order_id),
        formNo: r.form_no,
        bookingRef: r.booking_ref,
        createdAt: r.created_at,
        senderName: r.sender_name,
        receiverName: r.receiver_name,
        remaining: Math.max(0, remaining),
        totalQty: total,
        weight: Number(r.weight),
        rfdTime: r.rfd_time,
      };
    })
    .filter((i) => i.remaining > 0);

  if (items.length) {
    const { rows: done } = await pool.query(
      `SELECT oi.order_id
         FROM order_items oi
         LEFT JOIN (SELECT order_item_id, SUM(qty_delivered)::float8 AS got
                      FROM order_collection_items GROUP BY order_item_id) c
                ON c.order_item_id = oi.id
        WHERE oi.order_id = ANY($1::int[])
        GROUP BY oi.order_id
       HAVING BOOL_AND(COALESCE(oi.total_number, 0) > 0
                       AND COALESCE(c.got, 0) >= oi.total_number)`,
      [[...new Set(items.map((i) => i.orderId))]],
    );
    const fully = new Set(done.map((r) => Number(r.order_id)));
    if (fully.size) {
      logger.info("[RFD] fully collected orders excluded", {
        count: fully.size,
      });
      for (let k = items.length - 1; k >= 0; k--)
        if (fully.has(items[k].orderId)) items.splice(k, 1);
    }
  }
  if (!items.length) return empty();

  let rfdItems = items;
  const region = dubaiOnly ? "dubai" : karachiOnly ? "karachi" : null;
  if (region) {
    const dubai = await loadRegionConsignments(region);
    for (const [id, list] of assignsByItem) {
      assignsByItem.set(
        id,
        list.filter((a) => isRegionAssign(dubai, a)),
      );
    }
    rfdItems = items.filter((i) => (assignsByItem.get(i.itemId) || []).length);
    logger.info(`[${REGIONS[region].tag}-CHECK] RFD`, {
      dubaiConsignments: dubai.size,
      itemsBefore: items.length,
      itemsDubai: rfdItems.length,
      sampleAssignedConsignments: [
        ...new Set(
          [...assignsByItem.values()].flat().map((a) => a.consignmentNumber),
        ),
      ].slice(0, 10),
    });
    if (!rfdItems.length) return empty();
  }
  if (region) {
    items.length = 0;
    items.push(...rfdItems);
  }

  const assigns = items.flatMap((i) => assignsByItem.get(i.itemId) || []);
  const { fetched, invoices, unmatched } = await loadInvoices(items, today);

  const report = buildRfdReport({ items, assigns, invoices, now });

  logger.info("[RFD-REPORT] generated", {
    consignmentsAtRfd: consIds.length,
    itemsItemWise: itemWiseIds.size,
    invoicesFetched: fetched,
    invoicesMatched: invoices.length,
    invoicesUnmatched: unmatched.slice(0, 5),
    rowsWithInvoice: report.rows.filter((r) => r.hasInvoice).length,
    rows: report.rows.length,
    orders: report.tiles.orders,
    ms: Date.now() - t0,
  });
  if (!invoices.length) await logInvoiceSample("RFD-REPORT", items);
  return report;
};

const ITEM_STATUS_SQL = `COALESCE(NULLIF(oi.status, ''), oi.consignment_status, '')`;

export const generateStatusReport = async (
  now = new Date(),
  { statuses = [] } = {},
) => {
  const t0 = Date.now();
  const empty = (selected = []) => ({
    ...buildStatusReport({ items: [], assigns: [], now }),
    statusFilter: selected,
  });

  const { rows: known } = await pool.query(
    `SELECT order_status FROM statuses
      WHERE NULLIF(btrim(order_status), '') IS NOT NULL
      ORDER BY sorting_number ASC, id ASC`,
  );
  const knownNames = [...new Set(known.map((r) => r.order_status))];
  const requested = new Set(
    (Array.isArray(statuses) ? statuses : [])
      .map((s) => String(s).trim())
      .filter(Boolean),
  );
  const selected = knownNames.filter((n) => requested.has(n));
  if (requested.size && !selected.length) return empty();

  const { rows: itemRows } = await pool.query(
    `SELECT oi.id AS item_id, oi.order_id, oi.receiver_id, o.rgl_booking_number AS form_no,
            o.booking_ref, o.created_at,
            COALESCE(NULLIF(btrim(pl.name), ''), o.place_of_loading::text) AS place_of_loading,
            COALESCE(NULLIF(btrim(pd.name), ''), o.place_of_delivery::text) AS place_of_delivery,
            COALESCE(NULLIF(btrim(pf.name), ''), o.final_destination::text) AS final_destination,
            o.order_remarks, s.sender_type,
            oi.category, oi.subcategory, oi.type, r.receiver_marks_and_number AS marks,
            COALESCE(NULLIF(btrim(s.sender_name), ''), cs.contact_name) AS sender_name,
            COALESCE(NULLIF(btrim(s.sender_contact), ''), cs.phone_number) AS sender_contact,
            COALESCE(NULLIF(btrim(s.sender_email), ''), cs.email) AS sender_email,
            COALESCE(NULLIF(btrim(s.sender_address), ''), cs.address) AS sender_address,
            s.cnic AS sender_cnic, s.emirates_id AS sender_eid, s.passport_number AS sender_passport,
            COALESCE(NULLIF(btrim(r.receiver_name), ''), cr.contact_name) AS receiver_name,
            COALESCE(NULLIF(btrim(r.receiver_contact), ''), cr.phone_number) AS receiver_contact,
            COALESCE(NULLIF(btrim(r.receiver_email), ''), cr.email) AS receiver_email,
            COALESCE(NULLIF(btrim(r.receiver_address), ''), cr.address) AS receiver_address,
            r.cnic AS receiver_cnic, r.emirates_id AS receiver_eid, r.passport_number AS receiver_passport,
            COALESCE(oi.total_number, 0)::int AS total_qty,
            COALESCE(oi.weight, 0)::float8 AS weight,
            GREATEST(0, COALESCE(oi.remaining_qty, oi.total_number, 0))::int AS remaining_qty,
            ${ITEM_STATUS_SQL} AS item_status,
            st.created_time AS status_time,
            COALESCE(TO_CHAR(st.eta, 'YYYY-MM-DD'), TO_CHAR(la.eta, 'YYYY-MM-DD')) AS eta
       FROM order_items oi
       JOIN orders o    ON o.id = oi.order_id
       JOIN receivers r ON r.id = oi.receiver_id
       LEFT JOIN senders s ON s.order_id = o.id
       LEFT JOIN places pl ON pl.id::text = o.place_of_loading::text
       LEFT JOIN places pd ON pd.id::text = o.place_of_delivery::text
       LEFT JOIN places pf ON pf.id::text = o.final_destination::text
       LEFT JOIN LATERAL (
         SELECT c.contact_name, c.phone_number, c.email, c.address
           FROM customers c WHERE c.zoho_id = s.sender_ref LIMIT 1
       ) cs ON TRUE
       LEFT JOIN LATERAL (
         SELECT c.contact_name, c.phone_number, c.email, c.address
           FROM customers c WHERE c.zoho_id = r.receiver_ref LIMIT 1
       ) cr ON TRUE
       LEFT JOIN LATERAL (
         SELECT t.created_time, t.eta
           FROM order_tracking t
          WHERE t.order_id = oi.order_id
            AND t.item_ref = oi.item_ref
            AND t.status = ${ITEM_STATUS_SQL}
          ORDER BY t.created_time DESC, t.id DESC
          LIMIT 1
       ) st ON TRUE
       LEFT JOIN LATERAL (
         SELECT t.eta
           FROM order_tracking t
          WHERE t.order_id = oi.order_id
            AND t.item_ref = oi.item_ref
            AND t.eta IS NOT NULL
          ORDER BY t.created_time DESC, t.id DESC
          LIMIT 1
       ) la ON TRUE
      WHERE ${ITEM_STATUS_SQL} <> ''
        AND GREATEST(0, COALESCE(oi.remaining_qty, oi.total_number, 0)) > 0
        AND ($1::text[] IS NULL OR ${ITEM_STATUS_SQL} = ANY($1::text[]))`,
    [selected.length ? selected : null],
  );

  const items = itemRows.map((r) => ({
    itemId: Number(r.item_id),
    orderId: Number(r.order_id),
    receiverId: Number(r.receiver_id),
    formNo: r.form_no,
    bookingRef: r.booking_ref,
    createdAt: r.created_at,
    senderType: r.sender_type,
    senderName: r.sender_name,
    receiverName: r.receiver_name,
    sender: {
      name: r.sender_name,
      contact: r.sender_contact,
      email: r.sender_email,
      address: r.sender_address,
      cnic: r.sender_cnic,
      eid: r.sender_eid,
      passport: r.sender_passport,
    },
    receiver: {
      name: r.receiver_name,
      contact: r.receiver_contact,
      email: r.receiver_email,
      address: r.receiver_address,
      cnic: r.receiver_cnic,
      eid: r.receiver_eid,
      passport: r.receiver_passport,
    },
    placeOfLoading: r.place_of_loading,
    placeOfDelivery: r.place_of_delivery,
    finalDestination: r.final_destination,
    orderRemarks: r.order_remarks,
    marks: r.marks,
    category: r.category,
    subcategory: r.subcategory,
    type: r.type,
    remaining: Number(r.remaining_qty),
    totalQty: Number(r.total_qty),
    weight: Number(r.weight),
    rfdTime: r.status_time,
    status: r.item_status,
    eta: r.eta,
  }));
  if (!items.length) return empty(selected);

  const { rows: done } = await pool.query(
    `SELECT oi.order_id
       FROM order_items oi
       LEFT JOIN (SELECT order_item_id, SUM(qty_delivered)::float8 AS got
                    FROM order_collection_items GROUP BY order_item_id) c
              ON c.order_item_id = oi.id
      WHERE oi.order_id = ANY($1::int[])
      GROUP BY oi.order_id
     HAVING BOOL_AND(COALESCE(oi.total_number, 0) > 0
                     AND COALESCE(c.got, 0) >= oi.total_number)`,
    [[...new Set(items.map((i) => i.orderId))]],
  );
  const fully = new Set(done.map((r) => Number(r.order_id)));
  const open = items.filter((i) => !fully.has(i.orderId));
  if (!open.length) return empty(selected);

  const openIds = open.map((i) => i.itemId);
  const assigns = await loadAssigns(openIds);
  const shipping = await loadShipping(openIds);
  const report = buildStatusReport({ items: open, assigns, shipping, now });

  logger.info("[STATUS-REPORT] generated", {
    statuses: selected.length ? selected : "all",
    items: open.length,
    rows: report.rows.length,
    orders: report.tiles.orders,
    ms: Date.now() - t0,
  });
  return { ...report, statusFilter: selected };
};

const DUE_LOOKBACK_DAYS = Math.max(
  1,
  Number(process.env.REPORT_DUE_LOOKBACK_DAYS) || 365,
);

const hasDue = (invoices) =>
  invoices.some(
    (i) =>
      !["void", "draft"].includes(String(i.status || "").toLowerCase()) &&
      Number(i.balance) > 0,
  );

export const generateCollectionsReport = async (
  now = new Date(),
  { dubaiOnly = false, karachiOnly = false, view = "all" } = {},
) => {
  const t0 = Date.now();
  const today = dayKey(now);

  const COL_COLS = `oc.id AS collection_id, oc.order_id, o.rgl_booking_number AS form_no,
            o.booking_ref, o.created_at AS order_created, s.sender_name,
            r.receiver_name, oc.collection_method, oc.collection_scope, oc.created_at`;

  const { rows: colRows } = await pool.query(
    `SELECT ${COL_COLS}
       FROM order_collections oc
       JOIN orders o    ON o.id = oc.order_id
       JOIN receivers r ON r.id = oc.receiver_id
       LEFT JOIN senders s ON s.order_id = o.id
      WHERE (oc.created_at AT TIME ZONE $2)::date = $1::date`,
    [today, REPORT_TZ],
  );

  const { rows: pastRows } = await pool.query(
    `SELECT DISTINCT ON (oc.order_id) ${COL_COLS}
       FROM order_collections oc
       JOIN orders o    ON o.id = oc.order_id
       JOIN receivers r ON r.id = oc.receiver_id
       LEFT JOIN senders s ON s.order_id = o.id
      WHERE (oc.created_at AT TIME ZONE $2)::date < $1::date
        AND (oc.created_at AT TIME ZONE $2)::date >= $1::date - $3::int
        AND oc.order_id <> ALL($4::int[])
      ORDER BY oc.order_id, oc.created_at DESC`,
    [
      today,
      REPORT_TZ,
      DUE_LOOKBACK_DAYS,
      colRows.map((c) => Number(c.order_id)),
    ],
  );

  const todayOrderIds = colRows.map((c) => Number(c.order_id));
  const { rows: earlierRows } = todayOrderIds.length
    ? await pool.query(
        `SELECT ${COL_COLS}
           FROM order_collections oc
           JOIN orders o    ON o.id = oc.order_id
           JOIN receivers r ON r.id = oc.receiver_id
           LEFT JOIN senders s ON s.order_id = o.id
          WHERE (oc.created_at AT TIME ZONE $2)::date < $1::date
            AND (oc.created_at AT TIME ZONE $2)::date >= $1::date - $3::int
            AND oc.order_id = ANY($4::int[])`,
        [today, REPORT_TZ, DUE_LOOKBACK_DAYS, todayOrderIds],
      )
    : { rows: [] };

  const toCollection = (c, carried) => ({
    collectionId: Number(c.collection_id),
    orderId: Number(c.order_id),
    formNo: c.form_no,
    bookingRef: c.booking_ref,
    orderCreated: c.order_created,
    sender: c.sender_name,
    receiver: c.receiver_name,
    method: c.collection_method,
    scope: c.collection_scope,
    createdAt: c.created_at,
    carried,
  });

  const todays = colRows.map((c) => toCollection(c, false));
  const candidates = pastRows.map((c) => toCollection(c, true));
  const earlier = earlierRows.map((c) => toCollection(c, false));

  const emptyReport = () =>
    buildCollectionsReport({
      collections: [],
      items: [],
      assigns: [],
      invoices: [],
      now,
      view,
    });
  if (!todays.length && !candidates.length) return emptyReport();

  const inv = await loadInvoices([...todays, ...candidates], today);
  const invForms = new Map();
  for (const i of inv.invoices) {
    if (!invForms.has(i.formKey)) invForms.set(i.formKey, []);
    invForms.get(i.formKey).push(i);
  }
  const todayForms = new Set(todays.map((c) => formKeyOf(c.formNo)));
  const carriedForms = new Set();
  const carried = candidates
    .sort((a, b) => new Date(b.createdAt) - new Date(a.createdAt))
    .filter((c) => {
      const fk = formKeyOf(c.formNo);
      if (!fk || todayForms.has(fk) || carriedForms.has(fk)) return false;
      const mine = partyInvoices(invForms.get(fk) || [], {
        receiver: c.receiver,
        sender: c.sender,
      });
      if (!hasDue(mine)) return false;
      carriedForms.add(fk);
      return true;
    });

  let collections = [...todays, ...earlier, ...carried];
  if (!collections.length) return emptyReport();

  const { rows: itemRows } = await pool.query(
    `SELECT oci.collection_id, oi.id AS item_id, oci.qty_delivered AS qty,
            COALESCE(oi.total_number, 0)::int AS total_qty,
            COALESCE(oi.weight, 0)::float8 AS weight,
            rfd.created_time AS rfd_time
       FROM order_collection_items oci
       JOIN order_items oi ON oi.id = oci.order_item_id
       ${RFD_LATERAL}
      WHERE oci.collection_id = ANY($1::int[])`,
    [collections.map((c) => c.collectionId)],
  );

  let items = itemRows.map((r) => ({
    collectionId: Number(r.collection_id),
    itemId: Number(r.item_id),
    qty: Number(r.qty) || 0,
    totalQty: Number(r.total_qty),
    weight: Number(r.weight),
    rfdTime: r.rfd_time,
  }));

  let assigns = await loadAssigns([...new Set(items.map((i) => i.itemId))]);

  const region = dubaiOnly ? "dubai" : karachiOnly ? "karachi" : null;
  if (region) {
    const dubai = await loadRegionConsignments(region);
    assigns = assigns.filter((a) => isRegionAssign(dubai, a));
    logger.info(`[${REGIONS[region].tag}-CHECK] COLLECTIONS`, {
      dubaiConsignments: dubai.size,
      assignsDubai: assigns.length,
    });
    const ok = new Set(assigns.map((a) => a.detailId));
    items = items.filter((i) => ok.has(i.itemId));
    const keep = new Set(items.map((i) => i.collectionId));
    collections = collections.filter((c) => keep.has(c.collectionId));
    if (!collections.length) return emptyReport();
  }

  const report = buildCollectionsReport({
    collections,
    items,
    assigns,
    invoices: inv.invoices,
    now,
    view,
  });

  const ignored = [];
  for (const c of collections) {
    const all = invForms.get(formKeyOf(c.formNo)) || [];
    const mine = new Set(
      partyInvoices(all, { receiver: c.receiver, sender: c.sender }),
    );
    for (const i of all) {
      if (!mine.has(i)) {
        ignored.push(
          `${c.formNo}:${i.customer}:${i.currency} ${i.total}/${i.balance}`,
        );
      }
    }
  }

  logger.info("[COLLECTIONS-REPORT] generated", {
    otherCustomerInvoicesNotCounted: ignored.slice(0, 15),
    releasedToday: todays.length,
    earlierSameOrder: earlier.length,
    carriedOverDue: carried.length,
    invoicesFetched: inv.fetched,
    invoicesMatched: inv.invoices.length,
    invoicesUnmatched: inv.unmatched.slice(0, 5),
    rowsWithInvoice: report.rows.filter((r) => r.hasInvoice).length,
    rows: report.rows.length,
    orders: report.tiles.orders,
    ms: Date.now() - t0,
  });
  if (!inv.invoices.length) {
    await logInvoiceSample("COLLECTIONS-REPORT", collections);
  }
  return report;
};
