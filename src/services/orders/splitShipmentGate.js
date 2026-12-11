import { ASSIGNED_ROWS_SQL } from "./assignedRows.js";

const READY_STATUSES = ["ready for delivery", "shipment delivered"];

const isContainerReady = (status) =>
  READY_STATUSES.includes(
    String(status ?? "")
      .trim()
      .toLowerCase(),
  );

export async function findSplitItemsWaiting(db, itemIds) {
  const ids = [...new Set((itemIds || []).map(Number).filter(Boolean))];
  if (!ids.length) return [];

  const { rows } = await db.query(
    `SELECT oi.id, oi.item_ref, cm.container_number,
            COALESCE(ct.status, 'Created') AS status
       FROM order_items oi
       CROSS JOIN LATERAL (${ASSIGNED_ROWS_SQL}) ar
       JOIN container_master cm ON cm.cid = ar.cid
       LEFT JOIN LATERAL (
         SELECT t.status
           FROM order_tracking t
          WHERE t.order_id = oi.order_id
            AND t.item_ref = oi.item_ref
            AND (t.container_id = ar.cid OR t.container_id IS NULL)
          ORDER BY (t.container_id IS NOT NULL) DESC,
                   t.created_time DESC, t.id DESC
          LIMIT 1
       ) ct ON true
      WHERE oi.id = ANY($1::int[])
      ORDER BY oi.id, cm.container_number`,
    [ids],
  );

  const byItem = new Map();
  for (const r of rows) {
    if (!byItem.has(r.id)) byItem.set(r.id, { itemRef: r.item_ref, list: [] });
    byItem.get(r.id).list.push(r);
  }

  return [...byItem.values()]
    .filter((i) => i.list.length > 1)
    .map((i) => ({
      itemRef: i.itemRef,
      waiting: i.list
        .filter((c) => !isContainerReady(c.status))
        .map((c) => ({ container: c.container_number, status: c.status })),
    }))
    .filter((i) => i.waiting.length > 0);
}

export const splitWaitingMessage = (items) =>
  `Split shipment: every container must be Ready for Delivery or Shipment Delivered before collection. Waiting: ${items
    .map(
      (i) =>
        `${i.itemRef} (${i.waiting.map((w) => `${w.container} ${w.status}`).join(", ")})`,
    )
    .join("; ")}`;
