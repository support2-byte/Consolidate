import pool from "../../db/pool.js";
import logger from "../../lib/logger.js";
import { sendEtaReachedEmail } from "./etaMonitor.email.js";
import { cache } from "../../lib/cache/index.js";

export const MAX_GRACE = 2;
export const WINDOW_DAYS = 7;
export const FINAL_STATUSES = ["Shipment Delivered", "Rejected", "Cancelled"];
export const EXCLUDED_STATUSES = [...FINAL_STATUSES, "Ready for Delivery"];

export const EXCLUDED_LIST_SQL = EXCLUDED_STATUSES.map(
  (s) => `'${s.replace(/'/g, "''")}'`,
).join(", ");

const runChecks = async () => {
  const client = await pool.connect();
  try {
    await client.query("BEGIN");

    await client.query(`
      INSERT INTO eta_monitor (order_item_id, status_snapshot, status_since)
      SELECT oi.id, COALESCE(oi.status, 'Created'),
             COALESCE(item_status_since(oi.id), o.created_at, now())
      FROM order_items oi
      JOIN receivers r ON r.id = oi.receiver_id
      JOIN orders o ON o.id = r.order_id
      ON CONFLICT (order_item_id) DO NOTHING`);

    const reset = await client.query(`
      WITH changed AS (
        UPDATE eta_monitor m
        SET status_snapshot = COALESCE(oi.status, 'Created'),
            status_since = COALESCE(item_status_since(oi.id), now()),
            grace_used = 0, last_grace_at = NULL,
            is_delayed = false, delayed_at = NULL, delayed_reason = NULL
        FROM order_items oi
        WHERE oi.id = m.order_item_id
          AND m.status_snapshot IS DISTINCT FROM COALESCE(oi.status, 'Created')
        RETURNING m.order_item_id, m.status_snapshot AS status
      ), closed AS (
        UPDATE eta_notifications n SET state = 'superseded', resolved_at = now()
        FROM changed c WHERE n.order_item_id = c.order_item_id AND n.state = 'pending'
        RETURNING n.id
      )
      INSERT INTO eta_monitor_log (order_item_id, action, status, grace_used, eta, note)
      SELECT order_item_id, 'status_changed', status, 0, eta_latest(order_item_id),
             'Status changed. Grace counter reset.'
      FROM changed`);

    await client.query("COMMIT");
    return { statusChanges: reset.rowCount };
  } catch (err) {
    await client.query("ROLLBACK");
    throw err;
  } finally {
    client.release();
  }
};

const notifyEtaReached = async () => {
  try {
    const { rows } = await pool.query(
      `SELECT m.order_item_id, m.status_snapshot AS status, r.receiver_name,
              o.rgl_booking_number, eta_latest(m.order_item_id) AS eta,
              (eta_latest(m.order_item_id)::date - CURRENT_DATE) AS days_left
       FROM eta_monitor m
       JOIN order_items oi ON oi.id = m.order_item_id
       JOIN receivers r ON r.id = oi.receiver_id
       JOIN orders o ON o.id = r.order_id
       WHERE m.status_snapshot NOT IN (${EXCLUDED_LIST_SQL})
         AND eta_latest(m.order_item_id) IS NOT NULL
         AND eta_latest(m.order_item_id)::date <= CURRENT_DATE + ${WINDOW_DAYS}
       ORDER BY days_left ASC, o.rgl_booking_number, m.order_item_id`,
    );
    if (!rows.length) return { sent: false, count: 0 };
    return await sendEtaReachedEmail(rows);
  } catch (err) {
    logger.error("ETA email failed", { error: err.message });
    return { sent: false, error: err.message };
  }
};

export const runEtaMonitor = async () => {
  try {
    const summary = await runChecks();
    summary.email = await notifyEtaReached();
    return summary;
  } finally {
    await cache.invalidate("eta-monitor");
  }
};
