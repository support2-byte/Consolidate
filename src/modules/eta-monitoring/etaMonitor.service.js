import pool from "../../db/pool.js";
import logger from "../../lib/logger.js";
import { sendEtaReachedEmail } from "./etaMonitor.email.js";
import { cache } from "../../lib/cache/index.js";

export const MAX_GRACE = 2;
export const FINAL_STATUSES = ["Shipment Delivered", "Rejected", "Cancelled"];

export const IDLE_SQL = `(CURRENT_DATE - GREATEST(m.status_since, COALESCE(m.last_grace_at, m.status_since))::date)`;

export const CHECK_AFTER_SQL = `eta_check_after(m.order_item_id)`;

const FINAL_LIST_SQL = FINAL_STATUSES.map(
  (s) => `'${s.replace(/'/g, "''")}'`,
).join(", ");

export const ETA_REACHED_SQL = `(m.status_snapshot NOT IN (${FINAL_LIST_SQL})
  AND eta_latest(m.order_item_id)::date <= CURRENT_DATE
  AND (m.is_delayed = true OR ${IDLE_SQL} >= ${CHECK_AFTER_SQL}))`;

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

    const notified = await client.query(
      `
      WITH due AS (
        SELECT m.order_item_id, m.status_snapshot AS status,
               ${IDLE_SQL} AS idle_days, ${CHECK_AFTER_SQL} AS check_after
        FROM eta_monitor m
        WHERE m.is_delayed = false
          AND m.status_snapshot <> ALL($1::text[])
          AND ${IDLE_SQL} >= ${CHECK_AFTER_SQL}
      ), ins AS (
        INSERT INTO eta_notifications (order_item_id, status, idle_days)
        SELECT order_item_id, status, idle_days FROM due
        ON CONFLICT (order_item_id) WHERE state = 'pending' DO NOTHING
        RETURNING order_item_id, status, idle_days
      )
      INSERT INTO eta_monitor_log (order_item_id, action, status, grace_used, eta, note)
      SELECT ins.order_item_id, 'admin_notified', ins.status,
             (SELECT grace_used FROM eta_monitor WHERE order_item_id = ins.order_item_id),
             eta_latest(ins.order_item_id),
             'Idle ' || ins.idle_days || ' days in "' || ins.status || '" (check point: '
               || due.check_after || ' days). Admin notified.'
      FROM ins JOIN due ON due.order_item_id = ins.order_item_id`,
      [FINAL_STATUSES],
    );

    await client.query("COMMIT");
    return {
      statusChanges: reset.rowCount,
      notified: notified.rowCount,
    };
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
              (CURRENT_DATE - eta_latest(m.order_item_id)::date) AS overdue_days
       FROM eta_monitor m
       JOIN order_items oi ON oi.id = m.order_item_id
       JOIN receivers r ON r.id = oi.receiver_id
       JOIN orders o ON o.id = r.order_id
       WHERE ${ETA_REACHED_SQL}
       ORDER BY overdue_days DESC, o.rgl_booking_number, m.order_item_id`,
    );
    if (!rows.length) return { sent: false, count: 0 };
    return await sendEtaReachedEmail(rows);
  } catch (err) {
    logger.error("ETA reached email failed", { error: err.message });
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
