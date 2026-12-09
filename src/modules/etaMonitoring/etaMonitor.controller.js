import pool from "../../db/pool.js";
import logger from "../../services/logger.js";
import { updateItemEta } from "../orders/order.controller.js";
import { updateConsignmentEta } from "../consignment/consignment.controller.js";
import { ETA_PROTECTED_STATUSES } from "../../services/statusSync.js";
import {
  runEtaMonitor,
  MAX_GRACE,
  IDLE_SQL,
  CHECK_AFTER_SQL,
  FINAL_STATUSES,
  ETA_REACHED_SQL,
} from "./etaMonitor.service.js";

const CONSIGNMENT_FINAL = ["Delivered", "Cancelled"];
const DATE_RE = /^\d{4}-\d{2}-\d{2}$/;

const actor = (req) => req.user?.email || req.user?.name || "admin";
const paging = (req) => {
  const page = Math.max(1, Number(req.query.page) || 1);
  const limit = Math.min(100, Math.max(1, Number(req.query.limit) || 25));
  return { page, limit, offset: (page - 1) * limit };
};
const fail = (res, err, msg) => {
  logger.error(msg, { error: err.message });
  return res
    .status(500)
    .json({ success: false, message: "Something went wrong!" });
};
const sqlList = (list) =>
  list.map((s) => `'${s.replace(/'/g, "''")}'`).join(", ");

const FINAL_LIST_SQL = sqlList(FINAL_STATUSES);
const CONSIGNMENT_FINAL_SQL = sqlList(CONSIGNMENT_FINAL);

const NEEDS_ATTENTION_SQL = `(m.is_delayed = false
  AND m.status_snapshot NOT IN (${FINAL_LIST_SQL})
  AND ${IDLE_SQL} >= ${CHECK_AFTER_SQL})`;

const buildFilter = (req, statusCol, searchCols) => {
  const params = [];
  const conds = [];
  const search = (req.query.search || "").trim();
  if (search) {
    params.push(`%${search}%`);
    conds.push(
      `(${searchCols.map((c) => `${c} ILIKE $${params.length}`).join(" OR ")})`,
    );
  }
  const status = (req.query.status || "").trim();
  if (status) {
    params.push(status);
    conds.push(`${statusCol} = $${params.length}`);
  }
  return {
    params,
    conds,
    where: conds.length ? `WHERE ${conds.join(" AND ")}` : "",
  };
};

const addEtaRange = (req, params, conds, etaExpr) => {
  const etaFrom = (req.query.eta_from || "").trim();
  const etaTo = (req.query.eta_to || "").trim();
  if (DATE_RE.test(etaFrom)) {
    params.push(etaFrom);
    conds.push(`${etaExpr}::date >= $${params.length}::date`);
  }
  if (DATE_RE.test(etaTo)) {
    params.push(etaTo);
    conds.push(`${etaExpr}::date <= $${params.length}::date`);
  }
};

const afterSuccess = (res, fn) => {
  const json = res.json.bind(res);
  res.json = (body) => {
    if (res.statusCode < 400 && body?.success) {
      Promise.resolve()
        .then(() => fn(body))
        .catch((err) =>
          logger.error("eta monitor post-action failed", {
            error: err.message,
          }),
        );
    }
    return json(body);
  };
};

const activeItemsSql = (where) => `
  SELECT DISTINCT x.consignment_id, x.detail_id, cs.status AS slot_status, cs.eta AS slot_eta
  FROM (
    SELECT DISTINCT ON (h.detail_id, h.cid, h.consignment_id)
           h.consignment_id, h.detail_id, h.action_type
    FROM container_assignment_history h
    WHERE h.consignment_id IS NOT NULL ${where ? `AND ${where}` : ""}
    ORDER BY h.detail_id, h.cid, h.consignment_id, h.id DESC
  ) x
  JOIN order_items oi0 ON oi0.id = x.detail_id
  LEFT JOIN LATERAL (
    SELECT t.status, t.eta
    FROM (
      SELECT DISTINCT ON (s.cid) s.cid, tt.status, tt.eta
      FROM (
        SELECT DISTINCT ON (h2.cid, h2.consignment_id) h2.cid, h2.consignment_id, h2.action_type
        FROM container_assignment_history h2
        WHERE h2.detail_id = x.detail_id
        ORDER BY h2.cid, h2.consignment_id, h2.id DESC
      ) s
      JOIN LATERAL (
        SELECT t2.status, t2.eta::date AS eta
        FROM order_tracking t2
        WHERE t2.order_id = oi0.order_id AND t2.item_ref = oi0.item_ref
          AND (t2.container_id = s.cid OR t2.container_id IS NULL)
        ORDER BY (t2.container_id IS NOT NULL) DESC, t2.created_time DESC, t2.id DESC
        LIMIT 1
      ) tt ON true
      WHERE s.action_type = 'ASSIGN' AND s.consignment_id = x.consignment_id
      ORDER BY s.cid
    ) t
    LEFT JOIN statuses st ON st.order_status = t.status AND st.status = true
    ORDER BY st.sorting_number ASC NULLS LAST, t.eta ASC NULLS LAST
    LIMIT 1
  ) cs ON true
  WHERE x.action_type = 'ASSIGN'`;

const SLOT_OPEN_SQL = `(COALESCE(a.slot_status, '') NOT IN (${FINAL_LIST_SQL}))`;

const CONSIGNMENT_FLAGGED_CTE = `
  WITH active AS (${activeItemsSql("")}),
  agg AS (
    SELECT a.consignment_id,
           COUNT(*)::int AS total_items,
           COUNT(*) FILTER (WHERE ${SLOT_OPEN_SQL} AND ${NEEDS_ATTENTION_SQL})::int AS needs_attention_items,
           COUNT(*) FILTER (WHERE ${SLOT_OPEN_SQL} AND ${ETA_REACHED_SQL})::int AS eta_reached_items,
           string_agg(concat_ws(' ', o.rgl_booking_number, o.booking_ref, oi.item_ref, r.receiver_name), ' ') AS search_text
    FROM active a
    JOIN eta_monitor m ON m.order_item_id = a.detail_id
    JOIN order_items oi ON oi.id = m.order_item_id
    JOIN receivers r ON r.id = oi.receiver_id
    JOIN orders o ON o.id = r.order_id
    GROUP BY a.consignment_id
  ),
  base AS (
    SELECT c.id,
           c.consignment_number,
           c.status::text AS status,
           c.eta::date::text AS eta,
           COALESCE(g.total_items, 0) AS total_items,
           COALESCE(g.needs_attention_items, 0) AS needs_attention_items,
           COALESCE(g.eta_reached_items, 0) AS eta_reached_items,
           COALESCE(g.search_text, '') AS search_text,
           COALESCE(cm.is_delayed AND cm.status_snapshot = c.status::text, false) AS is_delayed,
           (c.status::text NOT IN (${CONSIGNMENT_FINAL_SQL})) AS is_open
    FROM consignments c
    LEFT JOIN agg g ON g.consignment_id = c.id
    LEFT JOIN eta_consignment_monitor cm ON cm.consignment_id = c.id
  ),
  flagged AS (
    SELECT b.*,
           (b.is_open AND NOT b.is_delayed AND b.needs_attention_items > 0) AS needs_attention,
           (b.is_open AND b.eta_reached_items > 0) AS eta_reached
    FROM base b
  )`;

export const getStatusOptions = async (req, res) => {
  try {
    const { rows } = await pool.query(`
      SELECT x.s AS status
      FROM (
        SELECT status_snapshot AS s FROM eta_monitor
        UNION
        SELECT status FROM eta_monitor_log WHERE status IS NOT NULL
      ) x
      LEFT JOIN statuses st ON st.order_status = x.s
      ORDER BY COALESCE(st.sorting_number, 9999), x.s`);
    return res.json({ success: true, statuses: rows.map((r) => r.status) });
  } catch (err) {
    return fail(res, err, "eta status options");
  }
};

export const getConsignmentStatusOptions = async (req, res) => {
  try {
    const { rows } = await pool.query(`
      SELECT c.status::text AS status
      FROM consignments c
      LEFT JOIN statuses st ON st.consignment_status = c.status::text
      WHERE c.status IS NOT NULL
      GROUP BY c.status::text
      ORDER BY COALESCE(MIN(st.sorting_number), 9999), c.status::text`);
    return res.json({ success: true, statuses: rows.map((r) => r.status) });
  } catch (err) {
    return fail(res, err, "eta consignment status options");
  }
};

export const runNow = async (req, res) => {
  try {
    return res.json({ success: true, summary: await runEtaMonitor() });
  } catch (err) {
    return fail(res, err, "eta run now");
  }
};

const lockItem = async (client, orderItemId) => {
  const { rows } = await client.query(
    `SELECT m.*, oi.receiver_id, oi.item_ref, COALESCE(oi.status, 'Created') AS current_status
     FROM eta_monitor m JOIN order_items oi ON oi.id = m.order_item_id
     WHERE m.order_item_id = $1 FOR UPDATE OF m`,
    [orderItemId],
  );
  const m = rows[0];
  if (!m) return { error: "This item is not being monitored." };
  if (m.current_status !== m.status_snapshot)
    return { error: "The item status has changed. Refresh and try again." };
  if (FINAL_STATUSES.includes(m.current_status))
    return { error: "This item is closed." };
  return { m };
};

const resolvePending = (client, orderItemId, state, by, graceDays = 0) =>
  client.query(
    `UPDATE eta_notifications
        SET state = $2, resolved_by = $3, resolved_at = now(),
            grace_days_added = CASE WHEN $2 = 'grace_added' THEN $4 ELSE grace_days_added END
      WHERE order_item_id = $1 AND state = 'pending'`,
    [orderItemId, state, by, graceDays],
  );

const parseItemId = (req) => {
  const id = Number(req.params.orderItemId);
  return Number.isInteger(id) && id > 0 ? id : null;
};

export const markDelayed = async (req, res) => {
  const orderItemId = parseItemId(req);
  if (!orderItemId) {
    return res.status(400).json({ success: false, message: "Invalid item." });
  }
  const client = await pool.connect();
  try {
    await client.query("BEGIN");
    const { m, error } = await lockItem(client, orderItemId);
    if (error) {
      await client.query("ROLLBACK");
      return res.status(409).json({ success: false, message: error });
    }
    if (m.is_delayed) {
      await client.query("ROLLBACK");
      return res.status(409).json({
        success: false,
        message: "This item is already marked Delayed.",
      });
    }

    await client.query(
      `UPDATE eta_monitor SET is_delayed = true, delayed_at = now(), delayed_reason = 'admin'
       WHERE order_item_id = $1`,
      [orderItemId],
    );
    await resolvePending(client, orderItemId, "delayed", actor(req));
    await client.query(
      `INSERT INTO eta_monitor_log (order_item_id, action, status, grace_used, eta, note, created_by)
       VALUES ($1, 'delayed', $2, $3, eta_latest($1), 'Admin marked Delayed. ETA not changed.', $4)`,
      [orderItemId, m.status_snapshot, m.grace_used, actor(req)],
    );

    await client.query("COMMIT");
    return res.json({ success: true, message: "Marked as Delayed." });
  } catch (err) {
    await client.query("ROLLBACK");
    return fail(res, err, "eta mark delayed");
  } finally {
    client.release();
  }
};

export const updateItemEtaFromMonitor = async (req, res) => {
  const orderItemId = parseItemId(req);
  if (!orderItemId) {
    return res.status(400).json({ success: false, message: "Invalid item." });
  }
  try {
    const { rows } = await pool.query(
      `SELECT oi.order_id, oi.item_ref, COALESCE(oi.status, 'Created') AS status
         FROM order_items oi WHERE oi.id = $1`,
      [orderItemId],
    );
    const item = rows[0];
    if (!item) {
      return res
        .status(404)
        .json({ success: false, message: "Item not found." });
    }
    if (FINAL_STATUSES.includes(item.status)) {
      return res
        .status(409)
        .json({ success: false, message: "This item is closed." });
    }

    const by = actor(req);
    req.params = { orderId: String(item.order_id), itemRef: item.item_ref };
    const requestedEta = String(req.body?.eta || "");
    afterSuccess(res, async () => {
      const upd = await pool.query(
        `UPDATE eta_monitor
            SET grace_used = LEAST(grace_used + 1, $2::int), last_grace_at = now()
          WHERE order_item_id = $1
          RETURNING status_snapshot, grace_used`,
        [orderItemId, MAX_GRACE],
      );
      if (!upd.rowCount) return;
      const u = upd.rows[0];
      await pool.query(
        `UPDATE eta_notifications
            SET state = 'grace_added', resolved_by = $2, resolved_at = now(), grace_days_added = 0
          WHERE order_item_id = $1 AND state = 'pending'`,
        [orderItemId, by],
      );
      await pool.query(
        `INSERT INTO eta_monitor_log (order_item_id, action, status, grace_used, eta, note, created_by)
         VALUES ($1, 'eta_updated', $2, $3, $4::date, $5, $6)`,
        [
          orderItemId,
          u.status_snapshot,
          u.grace_used,
          requestedEta,
          `Admin set ETA manually to ${requestedEta}. Grace ${u.grace_used}/${MAX_GRACE}.`,
          by,
        ],
      );
    });
    return updateItemEta(req, res);
  } catch (err) {
    return fail(res, err, "eta item update");
  }
};

export const getMonitorItems = async (req, res) => {
  try {
    const { page, limit, offset } = paging(req);
    const { params, conds } = buildFilter(req, "m.status_snapshot", [
      "o.rgl_booking_number",
      "o.booking_ref",
      "oi.item_ref",
      "r.receiver_name",
    ]);
    addEtaRange(req, params, conds, "eta_latest(m.order_item_id)");

    const baseWhere = conds.length ? `WHERE ${conds.join(" AND ")}` : "";
    const baseParams = [...params];

    const flag = (req.query.flag || "").trim();
    const flagCond =
      flag === "needs_attention"
        ? NEEDS_ATTENTION_SQL
        : flag === "eta_reached"
          ? ETA_REACHED_SQL
          : "";
    const where = flagCond
      ? baseWhere
        ? `${baseWhere} AND ${flagCond}`
        : `WHERE ${flagCond}`
      : baseWhere;

    const baseFrom = `FROM eta_monitor m
      JOIN order_items oi ON oi.id = m.order_item_id
      JOIN receivers r ON r.id = oi.receiver_id
      JOIN orders o ON o.id = r.order_id`;

    const [rows, count, flagCounts] = await Promise.all([
      pool.query(
        `SELECT m.order_item_id, oi.order_id, o.rgl_booking_number, o.booking_ref,
                oi.item_ref, r.receiver_name,
                m.status_snapshot AS status,
                (CURRENT_DATE - m.status_since::date) AS days_in_status,
                m.grace_used, m.is_delayed, m.delayed_reason,
                (SELECT COALESCE(s.grace_days, 0) FROM statuses s
                  WHERE s.order_status = m.status_snapshot LIMIT 1) AS grace_days,
                eta_latest(m.order_item_id) AS eta,
                COALESCE(${NEEDS_ATTENTION_SQL}, false) AS needs_attention,
                COALESCE(${ETA_REACHED_SQL}, false) AS eta_reached,
                (SELECT COALESCE(jsonb_agg(DISTINCT jsonb_build_object('cid', x.cid, 'container_number', cm.container_number)), '[]'::jsonb)
                   FROM (
                     SELECT DISTINCT ON (h.cid, h.consignment_id) h.cid, h.action_type
                       FROM container_assignment_history h
                      WHERE h.detail_id = m.order_item_id
                      ORDER BY h.cid, h.consignment_id, h.id DESC
                   ) x
                   LEFT JOIN container_master cm ON cm.cid = x.cid
                  WHERE x.action_type = 'ASSIGN') AS containers
         ${baseFrom}
         ${where}
         ORDER BY ${IDLE_SQL} DESC, m.order_item_id DESC
         LIMIT $${params.length + 1} OFFSET $${params.length + 2}`,
        [...params, limit, offset],
      ),
      pool.query(`SELECT COUNT(*) ${baseFrom} ${where}`, params),
      pool.query(
        `SELECT COUNT(*) FILTER (WHERE ${NEEDS_ATTENTION_SQL})::int AS needs_attention,
                COUNT(*) FILTER (WHERE ${ETA_REACHED_SQL})::int AS eta_reached
         ${baseFrom}
         ${baseWhere}`,
        baseParams,
      ),
    ]);

    return res.json({
      success: true,
      rows: rows.rows,
      total: Number(count.rows[0].count),
      counts: flagCounts.rows[0],
    });
  } catch (err) {
    return fail(res, err, "eta monitor items");
  }
};

export const getMonitorConsignments = async (req, res) => {
  try {
    const { page, limit, offset } = paging(req);
    const params = [];
    const conds = ["total_items > 0"];

    const search = (req.query.search || "").trim();
    if (search) {
      params.push(`%${search}%`);
      conds.push(
        `(consignment_number ILIKE $${params.length} OR search_text ILIKE $${params.length})`,
      );
    }
    const status = (req.query.status || "").trim();
    if (status) {
      params.push(status);
      conds.push(`status = $${params.length}`);
    }
    addEtaRange(req, params, conds, "eta");

    const baseWhere = `WHERE ${conds.join(" AND ")}`;
    const baseParams = [...params];

    const flag = (req.query.flag || "").trim();
    const where =
      flag === "needs_attention" || flag === "eta_reached"
        ? `${baseWhere} AND ${flag}`
        : baseWhere;

    const [rows, count, flagCounts] = await Promise.all([
      pool.query(
        `${CONSIGNMENT_FLAGGED_CTE}
         SELECT id, consignment_number, status, eta, total_items, needs_attention_items,
                eta_reached_items, is_delayed, is_open, needs_attention, eta_reached
         FROM flagged ${where}
         ORDER BY needs_attention DESC, eta_reached DESC, id DESC
         LIMIT $${params.length + 1} OFFSET $${params.length + 2}`,
        [...params, limit, offset],
      ),
      pool.query(
        `${CONSIGNMENT_FLAGGED_CTE} SELECT COUNT(*) FROM flagged ${where}`,
        params,
      ),
      pool.query(
        `${CONSIGNMENT_FLAGGED_CTE}
         SELECT COUNT(*) FILTER (WHERE needs_attention)::int AS needs_attention,
                COUNT(*) FILTER (WHERE eta_reached)::int AS eta_reached
         FROM flagged ${baseWhere}`,
        baseParams,
      ),
    ]);

    const ids = rows.rows.map((r) => r.id);
    const itemsByConsignment = new Map();
    if (ids.length) {
      const items = await pool.query(
        `WITH active AS (${activeItemsSql("h.consignment_id = ANY($1::int[])")})
         SELECT a.consignment_id, m.order_item_id, o.rgl_booking_number, o.booking_ref,
                oi.item_ref, r.receiver_name,
                COALESCE(a.slot_status, m.status_snapshot) AS status, m.is_delayed,
                COALESCE(a.slot_eta, eta_latest(m.order_item_id)) AS eta,
                COALESCE(${SLOT_OPEN_SQL} AND ${NEEDS_ATTENTION_SQL}, false) AS needs_attention,
                COALESCE(${SLOT_OPEN_SQL} AND ${ETA_REACHED_SQL}, false) AS eta_reached
         FROM active a
         JOIN eta_monitor m ON m.order_item_id = a.detail_id
         JOIN order_items oi ON oi.id = m.order_item_id
         JOIN receivers r ON r.id = oi.receiver_id
         JOIN orders o ON o.id = r.order_id
         ORDER BY o.rgl_booking_number, oi.item_ref`,
        [ids],
      );
      items.rows.forEach((it) => {
        if (!itemsByConsignment.has(it.consignment_id))
          itemsByConsignment.set(it.consignment_id, []);
        itemsByConsignment.get(it.consignment_id).push(it);
      });
    }

    return res.json({
      success: true,
      rows: rows.rows.map((r) => ({
        ...r,
        items: itemsByConsignment.get(r.id) || [],
      })),
      total: Number(count.rows[0].count),
      counts: flagCounts.rows[0],
    });
  } catch (err) {
    return fail(res, err, "eta monitor consignments");
  }
};

export const markConsignmentDelayed = async (req, res) => {
  const id = Number(req.params.id);
  if (!Number.isInteger(id) || id <= 0) {
    return res
      .status(400)
      .json({ success: false, message: "Invalid consignment." });
  }
  try {
    const { rows } = await pool.query(
      `SELECT status::text AS status FROM consignments WHERE id = $1`,
      [id],
    );
    if (!rows[0]) {
      return res
        .status(404)
        .json({ success: false, message: "Consignment not found." });
    }
    if (CONSIGNMENT_FINAL.includes(rows[0].status)) {
      return res.status(409).json({
        success: false,
        message: `This consignment is ${rows[0].status}.`,
      });
    }
    await pool.query(
      `INSERT INTO eta_consignment_monitor (consignment_id, status_snapshot, is_delayed, delayed_at, delayed_by)
       VALUES ($1, $2, true, now(), $3)
       ON CONFLICT (consignment_id) DO UPDATE
         SET status_snapshot = EXCLUDED.status_snapshot, is_delayed = true,
             delayed_at = now(), delayed_by = EXCLUDED.delayed_by`,
      [id, rows[0].status, actor(req)],
    );
    return res.json({
      success: true,
      message: "Consignment marked as Delayed.",
    });
  } catch (err) {
    return fail(res, err, "eta mark consignment delayed");
  }
};

export const updateConsignmentEtaFromMonitor = async (req, res) => {
  const id = Number(req.params.id);
  if (!Number.isInteger(id) || id <= 0) {
    return res
      .status(400)
      .json({ success: false, message: "Invalid consignment." });
  }
  try {
    const { rows } = await pool.query(
      `SELECT status::text AS status FROM consignments WHERE id = $1`,
      [id],
    );
    if (rows[0] && CONSIGNMENT_FINAL.includes(rows[0].status)) {
      return res.status(409).json({
        success: false,
        message: `This consignment is ${rows[0].status}.`,
      });
    }
    afterSuccess(res, async () => {
      await pool.query(
        `WITH active AS (${activeItemsSql("h.consignment_id = $1")})
         UPDATE eta_monitor
            SET grace_used = LEAST(grace_used + 1, $2::int), last_grace_at = now()
          WHERE order_item_id IN (
                  SELECT detail_id FROM active
                   WHERE COALESCE(slot_status, '') <> ALL($3::text[]))`,
        [id, MAX_GRACE, ETA_PROTECTED_STATUSES],
      );
    });
    return updateConsignmentEta(req, res);
  } catch (err) {
    return fail(res, err, "eta consignment update");
  }
};

export const getMonitorLog = async (req, res) => {
  try {
    const { page, limit, offset } = paging(req);
    const { params, where } = buildFilter(req, "l.status", [
      "o.rgl_booking_number",
      "oi.item_ref",
      "cn.consignment_number",
    ]);
    const base = `FROM eta_monitor_log l
      JOIN order_items oi ON oi.id = l.order_item_id
      JOIN receivers r ON r.id = oi.receiver_id
      JOIN orders o ON o.id = r.order_id
      LEFT JOIN LATERAL (
        SELECT string_agg(DISTINCT c.consignment_number, ', ') AS consignment_number
        FROM (
          SELECT DISTINCT ON (h.cid, h.consignment_id) h.consignment_id, h.action_type
          FROM container_assignment_history h
          WHERE h.detail_id = l.order_item_id AND h.consignment_id IS NOT NULL
          ORDER BY h.cid, h.consignment_id, h.id DESC
        ) x
        JOIN consignments c ON c.id = x.consignment_id
        WHERE x.action_type = 'ASSIGN'
      ) cn ON true ${where}`;

    const [rows, count] = await Promise.all([
      pool.query(
        `SELECT l.id, o.rgl_booking_number, cn.consignment_number, oi.item_ref, l.status, l.action,
                l.created_at, l.created_by, l.eta, l.note
         ${base} ORDER BY l.created_at DESC, l.id DESC
         LIMIT $${params.length + 1} OFFSET $${params.length + 2}`,
        [...params, limit, offset],
      ),
      pool.query(`SELECT COUNT(*) ${base}`, params),
    ]);
    return res.json({
      success: true,
      rows: rows.rows,
      total: Number(count.rows[0].count),
    });
  } catch (err) {
    return fail(res, err, "eta monitor log");
  }
};
