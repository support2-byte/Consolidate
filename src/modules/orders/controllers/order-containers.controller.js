import {
  applyItemStatus,
  getStatusRow,
} from "../../../services/orders/statusSync.js";
import { calculateETA } from "../../../services/orders/calculateEta.js";
import { createOrderTracking } from "../../../services/orders/createOrderTracking.js";
import pool from "../../../db/pool.js";

function safeParseJsonArrayForMultiple(value) {
  if (!value) return [];
  if (Array.isArray(value)) return value;
  if (typeof value === "string" && value.trim()) {
    try {
      const parsed = JSON.parse(value);
      return Array.isArray(parsed) ? parsed : [];
    } catch (err) {
      console.error(
        `Invalid JSON in container_details:`,
        value.substring(0, 200) + "...",
        "→ error:",
        err.message,
      );
      return [];
    }
  }
  console.warn(`Unexpected type for container_details field:`, typeof value);
  return [];
}

function safeParseJsonArray(val) {
  if (!val) return [];
  if (Array.isArray(val)) return val;

  try {
    const parsed = JSON.parse(val);
    if (Array.isArray(parsed)) return parsed;
    if (typeof parsed === "string") return [parsed];
  } catch {
    return val
      .toString()
      .split(",")
      .map((v) => v.trim())
      .filter(Boolean);
  }

  return [];
}

const parseAssignments = (assignments) => {
  if (
    !assignments ||
    typeof assignments !== "object" ||
    !Object.keys(assignments).length
  ) {
    return { error: "Valid non-empty assignments object required" };
  }
  const orderIds = Object.keys(assignments).map(Number).filter(Boolean);
  if (!orderIds.length) return { error: "No valid order IDs" };
  return { orderIds };
};

export async function assignContainersBatch(req, res) {
  let client;
  try {
    client = await pool.connect();
    await client.query("DISCARD PLANS");
    await client.query("BEGIN");

    const { assignments = [] } = req.body;

    if (!Array.isArray(assignments) || assignments.length === 0) {
      return res.status(400).json({
        success: false,
        message: "assignments must be a non-empty array",
      });
    }

    const results = [];
    const skipped = [];
    const updatedReceivers = new Set();
    const updatedOrders = new Set();

    const currentUserEmail = req.user?.email || "unknown-user";
    const readyRow = await getStatusRow(client, "order", "Ready for Loading");
    const readyEta =
      (await calculateETA(client, "Ready for Loading"))?.eta ?? null;

    for (const ass of assignments) {
      const orderIdNum = Number(ass.orderId);
      const receiverIdNum = Number(ass.receiverId);
      const detailIdxNum = Number(ass.detailIndex ?? "0");
      const containerIdNum = Number(ass.containerId);
      const qtyNum = Number(ass.qty);

      if (
        isNaN(orderIdNum) ||
        orderIdNum <= 0 ||
        isNaN(receiverIdNum) ||
        receiverIdNum <= 0 ||
        isNaN(containerIdNum) ||
        containerIdNum <= 0 ||
        isNaN(qtyNum) ||
        qtyNum <= 0 ||
        isNaN(detailIdxNum) ||
        detailIdxNum < 0
      ) {
        skipped.push({
          ...ass,
          reason: "Invalid numeric values in IDs or qty",
        });
        continue;
      }

      const contRes = await client.query(
        `
        SELECT 
          cm.cid, 
          cm.container_number,
          cs.availability,
          CASE 
            WHEN cs.availability = 'Cleared' THEN 'Cleared'
            WHEN cs.availability IN ('Available', 'Assigned to Job') THEN 'Available'
            ELSE cs.availability
          END as derived_status
        FROM container_master cm
        LEFT JOIN LATERAL (
          SELECT availability
          FROM container_status
          WHERE cid = cm.cid
          ORDER BY sid DESC NULLS LAST
          LIMIT 1
        ) cs ON true
        WHERE cm.cid = $1 
           OR cm.container_number = $2
        `,
        [containerIdNum, String(ass.containerId)],
      );

      if (contRes.rowCount === 0) {
        skipped.push({ ...ass, reason: "container not found" });
        continue;
      }

      const container = contRes.rows[0];
      if (
        !["Available", "Assigned to Job", "Ready for Loading"].includes(
          container.derived_status,
        )
      ) {
        skipped.push({
          ...ass,
          reason: `container not available (status: ${container.derived_status})`,
        });
        continue;
      }

      const cid = container.cid;
      const contNumber = container.container_number;

      const receiverRes = await client.query(
        `
        SELECT
          id,
          receiver_name,
          receiver_email,
          qty_delivered,
          total_number,
          total_weight,
          containers
        FROM receivers
        WHERE id = $1
          AND order_id = $2
        FOR UPDATE
        `,
        [receiverIdNum, orderIdNum],
      );

      if (receiverRes.rowCount === 0) {
        skipped.push({ ...ass, reason: "receiver not found in this order" });
        continue;
      }

      const receiver = receiverRes.rows[0];
      const remainingReceiverQty =
        Number(receiver.total_number) - Number(receiver.qty_delivered || 0);

      if (remainingReceiverQty <= 0) {
        skipped.push({ ...ass, reason: "receiver already fully delivered" });
        continue;
      }

      await client.query(
        `SELECT id, sender_email, sender_name FROM senders WHERE order_id = $1 LIMIT 1`,
        [orderIdNum],
      );

      const itemsRes = await client.query(
        `
        SELECT
          id,
          item_ref,
          total_number,
          total_weight,
          assigned_boxes,
          assigned_weight_kg,
          container_details,
          weight
        FROM order_items
        WHERE receiver_id = $1
        ORDER BY id
        LIMIT 1 OFFSET $2
        FOR UPDATE
        `,
        [receiverIdNum, detailIdxNum],
      );

      if (itemsRes.rowCount === 0) {
        skipped.push({
          ...ass,
          reason: "no item found for this detail index",
        });
        continue;
      }

      const targetItem = itemsRes.rows[0];

      if (
        Number(targetItem.total_number) <=
        Number(targetItem.assigned_boxes || 0)
      ) {
        skipped.push({ ...ass, reason: "target item already fully assigned" });
        continue;
      }
      const targetItemId = targetItem.id;

      const currentAssignedBoxes = Number(targetItem.assigned_boxes || 0);
      const remainingBoxes =
        Number(targetItem.total_number) - currentAssignedBoxes;

      if (remainingBoxes <= 0) {
        skipped.push({ ...ass, reason: "target item already fully assigned" });
        continue;
      }

      const assignBoxes = Math.min(qtyNum, remainingBoxes);

      let assignWeight = 0;

      const totalW = Number(targetItem.weight || targetItem.total_weight || 0);
      const alreadyAssignedWeight = Number(targetItem.assigned_weight_kg || 0);
      const remainingWeight = totalW - alreadyAssignedWeight;
      if (ass.assignedWeightKg != null) {
        assignWeight = Math.min(Number(ass.assignedWeightKg), remainingWeight);

        if (isNaN(assignWeight) || assignWeight < 0) {
          skipped.push({
            ...ass,
            reason: "Invalid custom assignedWeightKg",
          });
          continue;
        }
      } else {
        const fraction = assignBoxes / (remainingBoxes || 1);
        assignWeight = Number((fraction * remainingWeight).toFixed(2));
      }

      if (assignBoxes <= 0) {
        skipped.push({ ...ass, reason: "no boxes remaining to assign" });
        continue;
      }

      let receiverContainers = [];
      try {
        receiverContainers = Array.isArray(receiver.containers)
          ? receiver.containers
          : JSON.parse(receiver.containers || "[]");
      } catch {
        receiverContainers = [];
      }

      const updatedContainers = [
        ...new Set([...receiverContainers, contNumber]),
      ];

      await client.query(
        `
        UPDATE receivers
        SET
          containers = $1::jsonb,
          updated_at = NOW()
        WHERE id = $2
        `,
        [JSON.stringify(updatedContainers), receiverIdNum],
      );

      await client.query(
        `
        INSERT INTO container_assignment_history (
          cid, container_number, order_id, receiver_id, detail_id,
          assigned_qty, assigned_weight_kg, status, previous_status,
          action_type, created_by, updated_by, changed_by, notes, created_at, loaded_at
        ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,NOW(),NOW())
        `,
        [
          cid,
          contNumber,
          orderIdNum,
          receiverIdNum,
          targetItemId,
          assignBoxes,
          assignWeight,
          "Ready for Loading",
          "Created",
          "ASSIGN",
          currentUserEmail,
          currentUserEmail,
          currentUserEmail,
          `Assigned ${assignBoxes} boxes (${assignWeight} kg) via batch`,
        ],
      );

      await client.query(
        `UPDATE container_master SET status = 'Ready for Loading' WHERE cid = $1`,
        [cid],
      );

      let details =
        safeParseJsonArrayForMultiple(targetItem.container_details || "[]") ||
        [];

      let entry = details.find((e) => e?.container?.cid === cid);

      if (!entry) {
        entry = {
          status: "Ready for Loading",
          container: { cid, container_number: contNumber },
          total_number: String(targetItem.total_number || 0),
          assign_weight: "0.00",
          remaining_items: String(targetItem.total_number || 0),
          assign_total_box: "0",
        };
        details.push(entry);
      }

      entry.assign_total_box = String(
        Number(entry.assign_total_box || 0) + assignBoxes,
      );
      entry.assign_weight = (
        Number(entry.assign_weight || 0) + assignWeight
      ).toFixed(2);
      entry.remaining_items = String(
        Number(targetItem.total_number) - (currentAssignedBoxes + assignBoxes),
      );

      await client.query(
        `UPDATE order_items
            SET assigned_boxes = $1,
                assigned_weight_kg = $2,
                container_details = $3::jsonb,
                assigned_at = NOW(),
                updated_at = NOW()
          WHERE id = $4`,
        [
          currentAssignedBoxes + assignBoxes,
          Number(targetItem.assigned_weight_kg || 0) + assignWeight,
          JSON.stringify(details),
          targetItemId,
        ],
      );

      await applyItemStatus(client, {
        itemIds: [targetItemId],
        containerId: cid,
        statusRow: readyRow,
        eta: readyEta,
        createdBy: currentUserEmail,
        moduleId: 5,
        protectDelivered: false,
      });

      results.push({
        orderId: orderIdNum,
        receiverId: receiverIdNum,
        itemId: targetItemId,
        container: contNumber,
        assignedQty: assignBoxes,
        assignedWeightKg: assignWeight,
      });

      updatedOrders.add(orderIdNum);

      const recsInOrder = await client.query(
        "SELECT id FROM receivers WHERE order_id = $1",
        [orderIdNum],
      );
      recsInOrder.rows.forEach((r) => updatedReceivers.add(r.id));
    }

    if (results.length === 0) {
      await client.query("ROLLBACK");
      return res.status(400).json({
        success: false,
        message: "No valid assignments could be processed",
        skipped,
      });
    }

    for (const ordId of updatedOrders) {
      const orderTotal = results
        .filter((r) => r.orderId === ordId)
        .reduce((sum, r) => sum + r.assignedQty, 0);

      if (orderTotal > 0) {
        await client.query(
          `
          UPDATE orders
          SET total_assigned_qty = total_assigned_qty + $1,
              updated_at = NOW()
          WHERE id = $2
          `,
          [orderTotal, ordId],
        );
      }
    }

    await client.query("COMMIT");

    res.json({
      success: true,
      message: `Successfully processed ${results.length} assignments`,
      updatedReceivers: updatedReceivers.size,
      updatedOrders: updatedOrders.size,
      assigned: results,
      skipped: skipped.length > 0 ? skipped : undefined,
    });
  } catch (err) {
    if (client) await client.query("ROLLBACK");
    res.status(500).json({
      success: false,
      message: "Server error during batch assignment",
      details: err.message,
    });
  } finally {
    if (client) client.release();
  }
}

export async function assignContainersToOrders(req, res) {
  let client;
  try {
    client = await pool.connect();
    await client.query("BEGIN");

    const { assignments } = req.body;
    const currentUserEmail = req.user?.email || "system-fallback";

    const parsed = parseAssignments(assignments);
    if (parsed.error) return res.status(400).json({ error: parsed.error });
    const { orderIds } = parsed;

    const trackingData = [];
    const readyRow = await getStatusRow(client, "order", "Ready for Loading");
    const readyEta =
      (await calculateETA(client, "Ready for Loading"))?.eta ?? null;

    for (const orderId of orderIds) {
      const orderAssign = assignments[orderId];
      let orderAssignedQty = 0;

      await client.query(
        `SELECT id, sender_email, sender_name FROM senders WHERE order_id = $1 LIMIT 1`,
        [orderId],
      );

      for (const recIdStr in orderAssign) {
        const recId = Number(recIdStr);
        const recAssign = orderAssign[recIdStr];

        const receiverRes = await client.query(
          `
          SELECT id, qty_delivered, containers, total_number, receiver_name, receiver_email
            FROM receivers
            WHERE id = $1 AND order_id = $2
          FOR UPDATE
        `,
          [recId, orderId],
        );

        if (!receiverRes.rowCount) {
          console.warn(`Receiver ${recId} not found in order ${orderId}`);
          continue;
        }

        const receiver = receiverRes.rows[0];
        let receiverContainers = safeParseJsonArray(receiver.containers);

        let receiverAssignedQty = 0;
        let receiverAssignedKg = 0;
        const newContainers = new Set();

        const trackingEntries = [];

        for (const idxStr in recAssign) {
          const assign = recAssign[idxStr];
          const itemId = Number(assign.orderItemId);
          const qty = Number(assign.qty || 0);
          const userWeight = parseFloat(assign.totalAssignedWeight || 0);
          const itemLoadingDate = assign.loadingDate || null;

          if (!itemId || qty <= 0) continue;
          parseFloat(assign.totalAssignedWeight || 0);
          const itemRes = await client.query(
            `
              SELECT
                id,
                item_ref,
                assigned_boxes,
                assigned_weight_kg,
                container_details,
                total_number
              FROM order_items
              WHERE id = $1
              AND receiver_id = $2
              FOR UPDATE
            `,
            [itemId, recId],
          );

          if (!itemRes.rowCount) continue;
          const item = itemRes.rows[0];

          let containerDetails = safeParseJsonArray(item.container_details);
          const currentBoxes = Number(item.assigned_boxes || 0);
          const currentKg = Number(item.assigned_weight_kg || 0);

          if (qty > item.total_number - currentBoxes) {
            throw new Error(
              `Cannot assign more than remaining on item ${itemId}`,
            );
          }

          const cids = (assign.containers || []).map(Number).filter(Boolean);
          if (!cids.length) continue;

          let assignedThisItemQty = 0;
          let assignedThisItemKg = 0;

          const qtyPer = Math.floor(qty / cids.length);
          const weightPer = Number((userWeight / cids.length).toFixed(2));

          let lastCid = null;
          const assignedCids = [];

          for (let i = 0; i < cids.length; i++) {
            const cid = cids[i];
            const isLast = i === cids.length - 1;

            const thisQty = isLast ? qty - assignedThisItemQty : qtyPer;
            const thisWeight = isLast
              ? userWeight - assignedThisItemKg
              : weightPer;

            if (thisQty <= 0) continue;

            let entry = containerDetails.find((e) => e?.container?.cid === cid);
            if (!entry) {
              const contRes = await client.query(
                `SELECT container_number FROM container_master WHERE cid = $1`,
                [cid],
              );
              const contNumber = contRes.rows[0]?.container_number || "UNKNOWN";

              entry = {
                status: "Ready for Loading",
                container: { cid, container_number: contNumber },
                total_number: String(item.total_number || 0),
                assign_weight: "0",
                remaining_items: String(item.total_number || 0),
                assign_total_box: "0",
              };
              containerDetails.push(entry);
            }

            entry.assign_total_box = String(
              Number(entry.assign_total_box || 0) + thisQty,
            );
            entry.assign_weight = (
              Number(entry.assign_weight || 0) + thisWeight
            ).toFixed(2);

            const newTotalAssigned =
              currentBoxes + assignedThisItemQty + thisQty;

            entry.remaining_items = String(
              item.total_number - newTotalAssigned,
            );

            assignedThisItemQty += thisQty;
            assignedThisItemKg += thisWeight;

            await client.query(
              `
                INSERT INTO container_assignment_history (
                  cid, container_number, order_id, receiver_id, detail_id,
                  assigned_qty, assigned_weight_kg, status, previous_status,
                  action_type, created_by, updated_by, changed_by, notes,
                  created_at, loaded_at
                ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,NOW(),$15)
              `,
              [
                cid,
                entry.container.container_number,
                orderId,
                recId,
                item.id,
                thisQty,
                thisWeight,
                entry.status,
                "Created",
                "ASSIGN",
                currentUserEmail,
                currentUserEmail,
                currentUserEmail,
                `Assigned ${thisQty} boxes (${thisWeight.toFixed(2)} kg) - user total ${userWeight} kg`,
                itemLoadingDate ? new Date(itemLoadingDate) : null,
              ],
            );

            await client.query(
              `UPDATE container_master SET status = 'Ready for Loading' WHERE cid = $1`,
              [cid],
            );

            newContainers.add(entry.container.container_number);
            assignedCids.push(cid);
            lastCid = cid;
          }

          trackingEntries.push({
            cid: lastCid,
            itemRef: item.item_ref,
          });

          const newBoxes = currentBoxes + assignedThisItemQty;
          const newKg = currentKg + assignedThisItemKg;

          await client.query(
            `UPDATE order_items
                SET assigned_boxes = $1, assigned_weight_kg = $2,
                    container_details = $3::jsonb,
                    assigned_at = NOW(), updated_at = NOW()
              WHERE id = $4`,
            [newBoxes, newKg, JSON.stringify(containerDetails), item.id],
          );
          await applyItemStatus(client, {
            itemIds: [item.id],
            containerIds: assignedCids,
            statusRow: readyRow,
            eta: readyEta,
            createdBy: currentUserEmail,
            moduleId: 5,
            protectDelivered: false,
          });

          receiverAssignedQty += assignedThisItemQty;
          receiverAssignedKg += assignedThisItemKg;
        }

        if (receiverAssignedQty > 0) {
          const updatedContainers = [
            ...new Set([...receiverContainers, ...newContainers]),
          ];

          await client.query(
            `
            UPDATE receivers
            SET
              qty_delivered = qty_delivered + $1,
              containers    = $2::jsonb,
              updated_at    = NOW()
            WHERE id = $3
            `,
            [receiverAssignedQty, JSON.stringify(updatedContainers), recId],
          );

          trackingData.push({
            receiverId: recId,
            assignedQty: receiverAssignedQty,
            assignedWeightKg: receiverAssignedKg.toFixed(2),
            containers: [...newContainers],
          });

          orderAssignedQty += receiverAssignedQty;
        }
      }

      if (orderAssignedQty > 0) {
        await client.query(
          `
          UPDATE orders
          SET total_assigned_qty = total_assigned_qty + $1,
              updated_at = NOW()
          WHERE id = $2
        `,
          [orderAssignedQty, orderId],
        );
      }
    }

    await client.query("COMMIT");

    res.json({
      success: true,
      message: "Containers assigned successfully",
      tracking: trackingData,
    });
  } catch (err) {
    if (client) await client.query("ROLLBACK");
    console.error("Assign containers error:", err.stack || err);
    res.status(400).json({
      error: "Failed to assign containers",
      details: err.message,
    });
  } finally {
    if (client) client.release();
  }
}

export async function removeContainerAssignments(req, res) {
  let client;
  try {
    client = await pool.connect();
    await client.query("BEGIN");

    const { assignments } = req.body;
    const created_by = req.user?.email || "system";

    const parsed = parseAssignments(assignments);
    if (parsed.error) return res.status(400).json({ error: parsed.error });
    const { orderIds } = parsed;

    const trackingData = [];

    for (const orderId of orderIds) {
      const orderRemove = assignments[orderId];
      let orderRemovedQty = 0;

      for (const recIdStr in orderRemove) {
        const recId = Number(recIdStr);
        const recRemove = orderRemove[recIdStr];

        const receiverRes = await client.query(
          `
          SELECT id, qty_delivered, containers, total_number
          FROM receivers
          WHERE id = $1 AND order_id = $2
          FOR UPDATE
        `,
          [recId, orderId],
        );

        if (!receiverRes.rowCount) continue;

        const receiver = receiverRes.rows[0];
        let receiverContainers = safeParseJsonArray(receiver.containers);

        let receiverRemovedQty = 0;
        let receiverRemovedKg = 0;
        const removedContainers = new Set();

        const isFullRemoval = !!recRemove.full;

        if (isFullRemoval) {
          const itemsRes = await client.query(
            `
            SELECT id, assigned_boxes, assigned_weight_kg, container_details
            FROM order_items
            WHERE receiver_id = $1 AND order_id = $2
            FOR UPDATE
          `,
            [recId, orderId],
          );

          for (const item of itemsRes.rows) {
            const assignedBoxes = Number(item.assigned_boxes || 0);
            const assignedKg = Number(item.assigned_weight_kg || 0);

            if (assignedBoxes <= 0) continue;

            receiverRemovedQty += assignedBoxes;
            receiverRemovedKg += assignedKg;

            const oldDetails = safeParseJsonArray(item.container_details);
            for (const cd of oldDetails) {
              const cid = Number(cd?.container?.cid);
              if (!cid) continue;

              const contRes = await client.query(
                `SELECT container_number FROM container_master WHERE cid = $1`,
                [cid],
              );
              const containerNumber =
                contRes.rows[0]?.container_number || "UNKNOWN";

              await client.query(
                `
                INSERT INTO container_assignment_history (
                  cid, container_number, order_id, receiver_id, detail_id,
                  assigned_qty, assigned_weight_kg, status, previous_status,
                  action_type, changed_by, notes, created_at
                ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, NOW())
              `,
                [
                  cid,
                  containerNumber,
                  orderId,
                  recId,
                  item.id,
                  -Number(cd.assign_total_box || 0),
                  -Number(cd.assign_weight || 0),
                  "Unassigned",
                  "Ready for Loading",
                  "UNASSIGN",
                  created_by,
                  `Bulk removal: ${cd.assign_total_box || 0} boxes, ${cd.assign_weight || 0} kg removed`,
                ],
              );

              removedContainers.add(containerNumber);
            }

            await client.query(
              `
              UPDATE order_items
              SET
                assigned_boxes = 0,
                assigned_weight_kg = 0,
                container_details = '[]'::jsonb,
                assigned_at = NULL,
                updated_at = NOW()
              WHERE id = $1 AND order_id = $2
              `,
              [item.id, orderId],
            );

            await client.query(
              `
              UPDATE receivers r
              SET
                containers = '[]'::jsonb,
                qty_delivered = 0,
                status = 'Created',
                updated_at = NOW()
              WHERE r.id = (
                SELECT receiver_id FROM order_items WHERE id = $1 AND order_id = $2
              )
              `,
              [item.id, orderId],
            );

            const itemRefRes = await client.query(
              `SELECT item_ref FROM order_items WHERE id = $1`,
              [item.id],
            );
            const removedItemRef = itemRefRes.rows[0]?.item_ref || null;

            const { eta: revertEta } = await calculateETA(client, "Created");

            await createOrderTracking(client, {
              orderId,
              receiverId: recId,
              containerId: null,
              status: "Created",
              createdBy: created_by,
              itemRef: removedItemRef,
              eta: revertEta,
              etd: revertEta,
              moduleId: 5,
            });

            orderRemovedQty += receiverRemovedQty;
          }
        } else {
          for (const itemIdStr in recRemove) {
            const removeInfo = recRemove[itemIdStr];
            const itemId = Number(removeInfo.orderItemId || itemIdStr);
            const removeQty = Number(removeInfo.qty || 0);
            let removeWeight = parseFloat(removeInfo.totalAssignedWeight || 0);

            if (!itemId || removeQty <= 0) continue;

            const itemRes = await client.query(
              `
              SELECT *
              FROM order_items
              WHERE id = $1 AND receiver_id = $2
              FOR UPDATE
            `,
              [itemId, recId],
            );

            if (!itemRes.rowCount) continue;
            const item = itemRes.rows[0];

            const currentBoxes = Number(item.assigned_boxes || 0);
            const currentKg = Number(item.assigned_weight_kg || 0);
            if (isNaN(removeWeight) || removeWeight <= 0) {
              removeWeight = currentKg;
            }

            if (removeQty > currentBoxes || removeWeight > currentKg + 0.01) {
              throw new Error(
                `Cannot remove more than assigned: ${removeQty} > ${currentBoxes} boxes or ${removeWeight} > ${currentKg} kg`,
              );
            }

            let containerDetails = safeParseJsonArray(item.container_details);

            const sanitizedDetails = containerDetails
              .map((entry) => {
                if (!entry || typeof entry !== "object") return null;
                return {
                  status: String(entry.status || "Created"),
                  container:
                    entry.container && entry.container.cid
                      ? {
                          cid: Number(entry.container.cid),
                          container_number: String(
                            entry.container.container_number || "",
                          ),
                        }
                      : null,
                  total_number: Number(
                    entry.total_number ?? entry.totalNumber ?? 0,
                  ),
                  assign_weight: Number(
                    entry.assign_weight ?? entry.assignWeight ?? 0,
                  ).toFixed(2),
                  remaining_items: String(Number(entry.remaining_items ?? 0)),
                  assign_total_box: String(
                    Number(entry.assign_total_box ?? entry.assignTotalBox ?? 0),
                  ),
                };
              })
              .filter(Boolean);

            let removedThisItemQty = 0;
            let removedThisItemKg = 0;

            const cidsToRemove = (removeInfo.containers || [])
              .map(Number)
              .filter(Boolean);

            for (const cid of cidsToRemove) {
              const entryIdx = sanitizedDetails.findIndex(
                (e) => e?.container?.cid === cid,
              );
              if (entryIdx === -1) continue;

              const entry = sanitizedDetails[entryIdx];
              const availBox = Number(entry.assign_total_box || 0);
              const availKg = Number(entry.assign_weight || 0);

              if (availBox <= 0) continue;

              const takeBox = availBox;
              const takeKg = availKg;

              removedThisItemQty += takeBox;
              removedThisItemKg += takeKg;

              const contRes = await client.query(
                `SELECT container_number FROM container_master WHERE cid = $1`,
                [cid],
              );
              const containerNumber =
                contRes.rows[0]?.container_number || "UNKNOWN";

              await client.query(
                `
                INSERT INTO container_assignment_history (
                  cid, container_number, order_id, receiver_id, detail_id,
                  assigned_qty, assigned_weight_kg, status, previous_status,
                  action_type, changed_by, notes, created_at
                ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, NOW())
              `,
                [
                  cid,
                  containerNumber,
                  orderId,
                  recId,
                  item.id,
                  -takeBox,
                  -takeKg,
                  "Unassigned",
                  "Ready for Loading",
                  "UNASSIGN",
                  created_by,
                  `Removed container ${containerNumber}: ${takeBox} boxes, ${takeKg.toFixed(2)} kg`,
                ],
              );

              removedContainers.add(containerNumber);

              sanitizedDetails.splice(entryIdx, 1);
            }

            const newBoxes = Math.max(0, currentBoxes - removedThisItemQty);
            const newKg = Math.max(0, currentKg - removedThisItemKg);

            sanitizedDetails.forEach((cd) => {
              cd.remaining_items = String(item.total_number - newBoxes);
            });

            const finalJson = JSON.stringify(
              sanitizedDetails.length ? sanitizedDetails : [],
            );

            console.debug(
              `[REMOVE] Updating item ${item.id}: new boxes=${newBoxes}, kg=${newKg}, container_details=`,
              finalJson,
            );

            await client.query(
              `
                UPDATE order_items
                SET
                  assigned_boxes     = $1,
                  assigned_weight_kg = $2,
                  container_details  = $3::jsonb,
                  assigned_at        = CASE WHEN $1 > 0 THEN assigned_at ELSE NULL END,
                  updated_at         = NOW()
                WHERE id = $4
              `,
              [newBoxes, newKg, finalJson, item.id],
            );

            const revertedItemStatus =
              newBoxes <= 0 ? "Created" : "Partially Assigned";
            const { eta: itemRevertEta } = await calculateETA(
              client,
              revertedItemStatus,
            );

            await createOrderTracking(client, {
              orderId,
              receiverId: recId,
              containerId: null,
              status: revertedItemStatus,
              createdBy: created_by,
              itemRef: item.item_ref,
              eta: itemRevertEta,
              etd: itemRevertEta,
              moduleId: 5,
            });

            receiverRemovedQty += removedThisItemQty;
            receiverRemovedKg += removedThisItemKg;
          }
        }

        if (receiverRemovedQty > 0 || receiverRemovedKg > 0) {
          receiverContainers = receiverContainers.filter(
            (c) => !removedContainers.has(c),
          );

          const newDelivered = Math.max(
            0,
            Number(receiver.qty_delivered || 0) - receiverRemovedQty,
          );

          await client.query(
            `
            UPDATE receivers
            SET
              qty_delivered = $1,
              containers    = $2::jsonb,
              status        = CASE 
                WHEN $1 <= 0 THEN 'Created'
                WHEN $1 < total_number THEN 'Partially Assigned'
                ELSE status 
              END,
              updated_at    = NOW()
            WHERE id = $3
          `,
            [newDelivered, JSON.stringify(receiverContainers), recId],
          );

          trackingData.push({
            receiverId: recId,
            removedQty: receiverRemovedQty,
            removedWeightKg: receiverRemovedKg.toFixed(2),
            removedContainers: [...removedContainers],
            isBulk: isFullRemoval,
          });

          orderRemovedQty += receiverRemovedQty;
        }
      }

      if (orderRemovedQty > 0) {
        await client.query(
          `
          UPDATE orders
          SET total_assigned_qty = GREATEST(0, total_assigned_qty - $1),
              updated_at = NOW()
          WHERE id = $2
        `,
          [orderRemovedQty, orderId],
        );
      }
    }

    await client.query("COMMIT");

    res.json({
      success: true,
      message: "Assignments removed successfully",
      tracking: trackingData,
    });
  } catch (err) {
    if (client) await client.query("ROLLBACK");
    console.error("Remove assignment error:", err.stack || err);
    res.status(400).json({
      error: "Failed to remove container assignments",
      details: err.message,
    });
  } finally {
    if (client) client.release();
  }
}
