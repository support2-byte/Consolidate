import { ASSIGNED_ROWS_SQL } from "./assignedRows.js";

const READY_STATUSES = ["ready for delivery", "shipment delivered"];

export const isContainerReady = (status) =>
  READY_STATUSES.includes(
    String(status ?? "")
      .trim()
      .toLowerCase(),
  );

export const isSplit = (containers) => (containers?.length || 0) > 1;

export async function loadItemContainers(db, itemIds) {
  const ids = [...new Set((itemIds || []).map(Number).filter(Boolean))];
  const byItem = new Map();
  if (!ids.length) return byItem;

  const { rows } = await db.query(
    `SELECT oi.id AS item_id, ar.cid,
            COALESCE(cm.container_number, 'Unknown') AS container_number,
            COALESCE(ar.assigned_qty, 0)::int AS assigned,
            COALESCE(cd.qty, 0)::int AS delivered,
            COALESCE(ct.status, 'Created') AS status
       FROM order_items oi
       CROSS JOIN LATERAL (${ASSIGNED_ROWS_SQL}) ar
       LEFT JOIN container_master cm ON cm.cid = ar.cid
       LEFT JOIN LATERAL (
         SELECT SUM(oci.qty_delivered) AS qty
           FROM order_collection_items oci
          WHERE oci.order_item_id = oi.id AND oci.container_id = ar.cid
       ) cd ON true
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

  for (const r of rows) {
    if (!byItem.has(r.item_id)) byItem.set(r.item_id, []);
    byItem.get(r.item_id).push({
      cid: Number(r.cid),
      container: r.container_number,
      assigned: r.assigned,
      delivered: r.delivered,
      remaining: Math.max(0, r.assigned - r.delivered),
      status: r.status,
      ready: isContainerReady(r.status),
    });
  }
  return byItem;
}

export const containerIdFor = (containers, requestedId) => {
  if (isSplit(containers)) return Number(requestedId) || null;
  return containers?.[0]?.cid ?? null;
};

export function checkSplitPicks(entries, containersByItem, remainingByItem) {
  const usedByContainer = new Map();
  const usedByItem = new Map();

  for (const e of entries) {
    const containers = containersByItem.get(e.orderItemId) || [];
    if (!isSplit(containers)) continue;

    const container = containers.find((c) => c.cid === Number(e.containerId));
    if (!e.containerId) {
      return `${e.itemRef} is split across containers; choose which container is being collected`;
    }
    if (!container) {
      return `${e.itemRef}: the selected container does not belong to this item`;
    }
    if (!container.ready) {
      return `${e.itemRef}: container ${container.container} is ${container.status}; it must be Ready for Delivery or Shipment Delivered`;
    }

    const containerKey = `${e.orderItemId}:${container.cid}`;
    const containerUsed = (usedByContainer.get(containerKey) || 0) + e.qty;
    usedByContainer.set(containerKey, containerUsed);
    if (containerUsed > container.remaining) {
      return `${e.itemRef}: container ${container.container} has only ${container.remaining} boxes left to collect`;
    }

    const itemUsed = (usedByItem.get(e.orderItemId) || 0) + e.qty;
    usedByItem.set(e.orderItemId, itemUsed);
    if (itemUsed > (remainingByItem.get(e.orderItemId) ?? 0)) {
      return `${e.itemRef}: quantity is more than what is left to collect`;
    }
  }
  return null;
}
