import { resolvedConsignmentSql } from "../orders/assignedRows.js";
import { calculateETA } from "../orders/calculateEta.js";
import { createOrderTracking } from "../orders/createOrderTracking.js";

function parseArray(value) {
  if (Array.isArray(value)) return value;
  try {
    const parsed = JSON.parse(value || "[]");
    return Array.isArray(parsed) ? parsed : [];
  } catch {
    return [];
  }
}

async function findAssignedPairs(client, consignmentId) {
  const { rows } = await client.query(
    `SELECT x.detail_id, x.cid, oi.order_id, oi.receiver_id
       FROM (
         SELECT DISTINCT ON (h.detail_id, h.cid)
                h.detail_id, h.cid, h.action_type,
                ${resolvedConsignmentSql("h")} AS consignment_id
           FROM container_assignment_history h
          WHERE h.detail_id IN (
            SELECT detail_id FROM container_assignment_history WHERE consignment_id = $1
          )
          ORDER BY h.detail_id, h.cid, h.id DESC
       ) x
       JOIN order_items oi ON oi.id = x.detail_id
      WHERE x.action_type = 'ASSIGN' AND x.consignment_id = $1
      ORDER BY oi.order_id, oi.receiver_id, x.detail_id, x.cid`,
    [consignmentId],
  );
  return rows;
}

async function unassignPair(client, pair, createdBy, consignmentId) {
  const totals = await client.query(
    `SELECT COALESCE(SUM(assigned_qty), 0) AS qty,
            COALESCE(SUM(assigned_weight_kg), 0) AS kg
       FROM container_assignment_history
      WHERE detail_id = $1 AND cid = $2 AND action_type = 'ASSIGN'
        AND id > COALESCE((
          SELECT MAX(id) FROM container_assignment_history
           WHERE detail_id = $1 AND cid = $2 AND action_type = 'UNASSIGN'
        ), 0)`,
    [pair.detail_id, pair.cid],
  );
  const qty = Number(totals.rows[0].qty);
  const kg = Number(totals.rows[0].kg);

  const container = await client.query(
    `SELECT container_number FROM container_master WHERE cid = $1`,
    [pair.cid],
  );
  const containerNumber = container.rows[0]?.container_number || "UNKNOWN";

  await client.query(
    `INSERT INTO container_assignment_history (
       cid, container_number, order_id, receiver_id, detail_id,
       assigned_qty, assigned_weight_kg, status, previous_status,
       action_type, changed_by, notes, consignment_id, created_at
     ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, NOW())`,
    [
      pair.cid,
      containerNumber,
      pair.order_id,
      pair.receiver_id,
      pair.detail_id,
      -qty,
      -kg,
      "Unassigned",
      "Ready for Loading",
      "UNASSIGN",
      createdBy,
      `Removed from consignment: ${qty} boxes, ${kg.toFixed(2)} kg`,
      consignmentId,
    ],
  );

  return { qty, kg, containerNumber };
}

async function updateItem(
  client,
  itemId,
  pairs,
  createdBy,
  resetStatus,
  consignmentId,
) {
  const itemRes = await client.query(
    `SELECT id, order_id, receiver_id, item_ref, total_number,
            assigned_boxes, assigned_weight_kg, container_details
       FROM order_items WHERE id = $1 FOR UPDATE`,
    [itemId],
  );
  if (!itemRes.rowCount) return 0;
  const item = itemRes.rows[0];

  let removedQty = 0;
  let removedKg = 0;
  const removedCids = new Set();

  for (const pair of pairs) {
    const removed = await unassignPair(client, pair, createdBy, consignmentId);
    removedQty += removed.qty;
    removedKg += removed.kg;
    removedCids.add(Number(pair.cid));
  }

  const newBoxes = Math.max(0, Number(item.assigned_boxes || 0) - removedQty);
  const newKg = Math.max(0, Number(item.assigned_weight_kg || 0) - removedKg);
  const details = parseArray(item.container_details)
    .filter((entry) => !removedCids.has(Number(entry?.container?.cid)))
    .map((entry) => ({
      ...entry,
      remaining_items: String(Number(item.total_number || 0) - newBoxes),
    }));

  await client.query(
    `UPDATE order_items
        SET assigned_boxes = $1,
            assigned_weight_kg = $2,
            container_details = $3::jsonb,
            assigned_at = CASE WHEN $4::boolean THEN assigned_at ELSE NULL END,
            updated_at = NOW()
      WHERE id = $5`,
    [newBoxes, newKg, JSON.stringify(details), newBoxes > 0, item.id],
  );

  if (resetStatus) {
    const status = newBoxes <= 0 ? "Created" : "Partially Assigned";
    const { eta } = await calculateETA(client, status);
    await createOrderTracking(client, {
      orderId: item.order_id,
      receiverId: item.receiver_id,
      containerId: null,
      status,
      createdBy,
      itemRef: item.item_ref,
      eta,
      etd: eta,
      moduleId: 5,
    });
  }

  return removedQty;
}

async function updateReceiver(
  client,
  receiverId,
  removedQty,
  removedCids,
  resetStatus,
) {
  const receiverRes = await client.query(
    `SELECT qty_delivered, containers FROM receivers WHERE id = $1 FOR UPDATE`,
    [receiverId],
  );
  if (!receiverRes.rowCount) return;
  const receiver = receiverRes.rows[0];

  const items = await client.query(
    `SELECT container_details FROM order_items WHERE receiver_id = $1`,
    [receiverId],
  );
  const stillUsed = new Set(
    items.rows.flatMap((row) =>
      parseArray(row.container_details).map((e) => Number(e?.container?.cid)),
    ),
  );
  const dropped = await client.query(
    `SELECT container_number FROM container_master WHERE cid = ANY($1::int[])`,
    [[...removedCids].filter((cid) => !stillUsed.has(cid))],
  );
  const droppedNumbers = new Set(dropped.rows.map((r) => r.container_number));
  const containers = parseArray(receiver.containers).filter(
    (c) => !droppedNumbers.has(c),
  );
  const delivered = Math.max(
    0,
    Number(receiver.qty_delivered || 0) - removedQty,
  );

  await client.query(
    `UPDATE receivers
        SET qty_delivered = $1, containers = $2::jsonb, updated_at = NOW()
      WHERE id = $3`,
    [delivered, JSON.stringify(containers), receiverId],
  );

  if (resetStatus) {
    await client.query(
      `UPDATE receivers
          SET status = CASE
                WHEN qty_delivered <= 0 THEN 'Created'
                WHEN qty_delivered < total_number THEN 'Partially Assigned'
                ELSE status
              END
        WHERE id = $1`,
      [receiverId],
    );
  }
}

async function releaseContainers(client, consignmentId, cids) {
  if (!cids.length) return;
  await client.query(
    `UPDATE container_status cs
        SET availability = 'Available'
      WHERE cs.cid = ANY($1::int[])
        AND NOT EXISTS (
          SELECT 1 FROM container_consignment_history cch
           WHERE cch.container_id = cs.cid
             AND cch.active = true
             AND cch.consignment_id <> $2
        )
        AND NOT EXISTS (
          SELECT 1 FROM (
            SELECT DISTINCT ON (h.detail_id) h.action_type
              FROM container_assignment_history h
             WHERE h.cid = cs.cid
             ORDER BY h.detail_id, h.id DESC
          ) x
          WHERE x.action_type = 'ASSIGN'
        )`,
    [cids, consignmentId],
  );
}

export async function unassignConsignmentItems(
  client,
  { consignmentId, removedPairs, releasedCids, createdBy, resetStatus },
) {
  const requested = new Set(
    (removedPairs || []).map(
      (p) => `${Number(p.shippingDetailId)}-${Number(p.containerCid)}`,
    ),
  );
  const released = new Set((releasedCids || []).map(Number));
  const targets = (await findAssignedPairs(client, consignmentId)).filter(
    (p) =>
      released.has(Number(p.cid)) ||
      requested.has(`${Number(p.detail_id)}-${Number(p.cid)}`),
  );

  const byItem = new Map();
  targets.forEach((pair) => {
    if (!byItem.has(pair.detail_id)) byItem.set(pair.detail_id, []);
    byItem.get(pair.detail_id).push(pair);
  });

  const byReceiver = new Map();
  const byOrder = new Map();

  for (const [itemId, pairs] of byItem) {
    const qty = await updateItem(
      client,
      itemId,
      pairs,
      createdBy,
      resetStatus,
      consignmentId,
    );
    const { receiver_id: receiverId, order_id: orderId } = pairs[0];
    const receiver = byReceiver.get(receiverId) || { qty: 0, cids: new Set() };
    receiver.qty += qty;
    pairs.forEach((p) => receiver.cids.add(Number(p.cid)));
    byReceiver.set(receiverId, receiver);
    byOrder.set(orderId, (byOrder.get(orderId) || 0) + qty);
  }

  for (const [receiverId, { qty, cids }] of byReceiver) {
    await updateReceiver(client, receiverId, qty, cids, resetStatus);
  }

  for (const [orderId, qty] of byOrder) {
    await client.query(
      `UPDATE orders
          SET total_assigned_qty = GREATEST(0, total_assigned_qty - $1),
              updated_at = NOW()
        WHERE id = $2`,
      [qty, orderId],
    );
  }

  await releaseContainers(client, consignmentId, [...released]);

  return targets.length;
}
