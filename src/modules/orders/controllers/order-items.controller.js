import {
  applyItemStatus,
  getStatusRow,
  isStatusEmailEnabledForOrder,
  queueStatusEmails,
} from "../../../services/orders/statusSync.js";
import { calculateETA } from "../../../services/orders/calculateEta.js";
import logger from "../../../lib/logger.js";
import pool from "../../../db/pool.js";

export async function removeOrderItem(req, res) {
  let client;

  try {
    client = await pool.connect();
    await client.query("BEGIN");

    const { orderId, itemId } = req.params;

    const itemRes = await client.query(
      `
      SELECT
        oi.id,
        oi.order_id,
        oi.receiver_id,
        COALESCE(oi.assigned_boxes, 0) AS assigned_boxes,
        COALESCE(oi.assigned_weight_kg, 0) AS assigned_weight_kg,
        COALESCE(oi.container_details, '[]'::jsonb) AS container_details,
        r.containers,
        COALESCE(r.qty_delivered, 0) AS qty_delivered
      FROM order_items oi
      JOIN receivers r ON r.id = oi.receiver_id
      WHERE oi.id = $1 AND oi.order_id = $2
      FOR UPDATE
      `,
      [itemId, orderId],
    );

    if (itemRes.rowCount === 0) {
      await client.query("ROLLBACK");
      return res.status(404).json({
        success: false,
        error: "Order item not found for this order",
      });
    }

    const item = itemRes.rows[0];

    const safeArray = (val) => {
      if (!val) return [];
      if (Array.isArray(val)) return val;
      try {
        const parsed = JSON.parse(val);
        return Array.isArray(parsed) ? parsed : [];
      } catch {
        return [];
      }
    };

    const containerDetails = safeArray(item.container_details);
    let receiverContainers = safeArray(item.containers);

    const removedQty = Number(item.assigned_boxes || 0);
    const removedWeight = Number(item.assigned_weight_kg || 0);

    const removedContainerNumbers = containerDetails
      .map((cd) => cd?.container?.container_number)
      .filter(Boolean);

    const removedContainerIds = containerDetails
      .map((cd) => Number(cd?.container?.cid))
      .filter(Boolean);

    for (const cd of containerDetails) {
      const cid = Number(cd?.container?.cid || 0);
      const containerNumber = cd?.container?.container_number || "";

      if (!cid) continue;

      await client.query(
        `
        INSERT INTO container_assignment_history (
          cid,
          container_number,
          order_id,
          receiver_id,
          detail_id,
          assigned_qty,
          assigned_weight_kg,
          status,
          previous_status,
          action_type,
          changed_by,
          notes,
          created_at
        )
        VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,NOW())
        `,
        [
          cid,
          containerNumber,
          Number(orderId),
          item.receiver_id,
          Number(itemId),
          -Number(cd.assign_total_box || 0),
          -Number(cd.assign_weight || 0),
          "Unassigned",
          "Ready for Loading",
          "UNASSIGN",
          req.user?.id || req.user?.email || "system",
          `Removed shipping item ${itemId}; container assignment cleared`,
        ],
      );
    }

    receiverContainers = receiverContainers.filter((c) => {
      const num =
        typeof c === "string"
          ? c
          : c?.container_number || c?.container?.container_number || "";

      const cid =
        typeof c === "object" ? Number(c?.cid || c?.container?.cid || 0) : 0;

      return (
        !removedContainerNumbers.includes(num) &&
        !removedContainerIds.includes(cid)
      );
    });

    const newQtyDelivered = Math.max(
      0,
      Number(item.qty_delivered || 0) - removedQty,
    );

    await client.query(
      `
      UPDATE receivers
      SET
        qty_delivered = $1,
        containers = $2::jsonb,
        status = CASE
          WHEN $1 <= 0 THEN 'Created'
          ELSE status
        END,
        updated_at = NOW()
      WHERE id = $3
      `,
      [newQtyDelivered, JSON.stringify(receiverContainers), item.receiver_id],
    );

    await client.query(
      `
      UPDATE orders
      SET
        total_assigned_qty = GREATEST(0, COALESCE(total_assigned_qty, 0) - $1),
        updated_at = NOW()
      WHERE id = $2
      `,
      [removedQty, orderId],
    );

    await client.query(
      `DELETE FROM order_items WHERE id = $1 AND order_id = $2`,
      [itemId, orderId],
    );

    await client.query("COMMIT");

    return res.status(200).json({
      success: true,
      message:
        "Order item, assigned boxes, and container summary removed successfully",
      itemId: Number(itemId),
      removedQty,
      removedWeight,
      removedContainers: removedContainerNumbers,
    });
  } catch (error) {
    if (client) await client.query("ROLLBACK");

    console.error("[removeOrderItem] Error:", error);

    return res.status(500).json({
      success: false,
      error: "Failed to remove order item",
      message: error.message,
    });
  } finally {
    if (client) client.release();
  }
}

export async function removeReceiver(req, res) {
  let client;
  try {
    client = await pool.connect();
    await client.query("BEGIN");

    const { orderId, receiverId } = req.params;

    const receiverCheck = await client.query(
      `SELECT id FROM receivers WHERE id = $1 AND order_id = $2`,
      [receiverId, orderId],
    );

    if (receiverCheck.rowCount === 0) {
      await client.query("ROLLBACK");
      return res
        .status(404)
        .json({ error: "Receiver not found for this order" });
    }

    await client.query(
      `DELETE FROM order_items WHERE receiver_id = $1 RETURNING id`,
      [receiverId],
    );

    await client.query(
      `DELETE FROM drop_off_details WHERE receiver_id = $1 RETURNING id`,
      [receiverId],
    );

    await client.query(`DELETE FROM receivers WHERE id = $1`, [receiverId]);

    await client.query(`UPDATE orders SET updated_at = NOW() WHERE id = $1`, [
      orderId,
    ]);

    await client.query("COMMIT");

    const updatedReceivers = await client.query(
      `SELECT *, receiver_marks_and_number AS "marksAndNumber"
       FROM receivers WHERE order_id = $1 ORDER BY id`,
      [orderId],
    );

    return res.status(200).json({
      message: "Receiver removed successfully",
      receivers: updatedReceivers.rows.map((r) => ({
        ...r,
        eta: r.eta ? String(r.eta).split("T")[0] : "",
        etd: r.etd ? String(r.etd).split("T")[0] : "",
      })),
    });
  } catch (error) {
    console.error("[removeReceiver] Error:", error);
    if (client) await client.query("ROLLBACK");
    return res.status(500).json({
      error: "Failed to remove receiver",
      message: error.message,
      code: error.code || null,
      detail: error.detail || null,
    });
  } finally {
    if (client) client.release();
  }
}

const httpError = (status, message) =>
  Object.assign(new Error(message), { status });

async function resolveItemContainer(client, orderId, itemRef, cid) {
  const { rows } = await client.query(
    `SELECT DISTINCT x.cid FROM (
       SELECT DISTINCT ON (h.cid, h.consignment_id) h.cid, h.action_type
       FROM container_assignment_history h
       JOIN order_items oi ON oi.id = h.detail_id
       WHERE oi.order_id = $1 AND oi.item_ref = $2
       ORDER BY h.cid, h.consignment_id, h.id DESC
     ) x
     WHERE x.action_type = 'ASSIGN'`,
    [orderId, itemRef],
  );
  const cids = rows.map((r) => Number(r.cid));
  const wanted = cid ? Number(cid) : null;

  if (wanted) {
    if (cids.length && !cids.includes(wanted)) {
      throw httpError(
        400,
        `Item ${itemRef} is not assigned to container ${wanted}`,
      );
    }
    return wanted;
  }
  if (cids.length === 1) return cids[0];
  if (cids.length > 1) {
    throw httpError(
      400,
      `Item ${itemRef} is in multiple containers, cid is required`,
    );
  }
  return null;
}

export const updateItemEta = async (req, res) => {
  const { orderId, itemRef } = req.params;
  const { eta, cid } = req.body || {};

  if (!eta || !/^\d{4}-\d{2}-\d{2}$/.test(eta)) {
    return res.status(400).json({
      success: false,
      message: "eta is required in YYYY-MM-DD format",
    });
  }

  let client;
  try {
    client = await pool.connect();
    await client.query("BEGIN");

    const containerId = await resolveItemContainer(
      client,
      Number(orderId),
      itemRef,
      cid,
    );

    const cur = await client.query(
      `SELECT id, container_id,
              GREATEST(eta::date, CURRENT_DATE)::text AS min_eta,
              (GREATEST(eta::date, CURRENT_DATE) + 30)::text AS max_eta
         FROM order_tracking
        WHERE order_id = $1 AND item_ref = $2
          AND ($3::int IS NULL OR container_id = $3::int OR container_id IS NULL)
        ORDER BY (container_id IS NOT NULL) DESC, created_time DESC, id DESC
        LIMIT 1`,
      [Number(orderId), itemRef, containerId],
    );
    if (cur.rowCount === 0) {
      await client.query("ROLLBACK");
      return res.status(404).json({
        success: false,
        message: "No tracking record found for this item",
      });
    }
    const row = cur.rows[0];
    if (eta < row.min_eta || eta > row.max_eta) {
      await client.query("ROLLBACK");
      return res.status(400).json({
        success: false,
        code: "ETA_OUT_OF_RANGE",
        message: `ETA must be between ${row.min_eta} and ${row.max_eta}. It can only move forward, up to 30 days.`,
      });
    }

    let result;
    if (containerId && row.container_id == null) {
      result = await client.query(
        `INSERT INTO order_tracking
         SELECT (jsonb_populate_record(
           null::order_tracking,
           to_jsonb(t) || jsonb_build_object(
             'id', nextval(pg_get_serial_sequence('order_tracking','id')),
             'container_id', $2::int,
             'eta', $3::text,
             'created_time', now()
           )
         )).*
         FROM order_tracking t WHERE t.id = $1
         RETURNING id, eta`,
        [row.id, containerId, eta],
      );
    } else {
      result = await client.query(
        `UPDATE order_tracking SET eta = $2::date WHERE id = $1 RETURNING id, eta`,
        [row.id, eta],
      );
    }

    await client.query("COMMIT");
    return res.status(200).json({
      success: true,
      message: "ETA updated successfully",
      eta: result.rows[0].eta,
    });
  } catch (err) {
    if (client) await client.query("ROLLBACK");
    logger.error("updateItemEta error:", err);
    return res.status(err.status || 500).json({
      success: false,
      message: err.status ? err.message : "Failed to update ETA",
      details: err.message,
    });
  } finally {
    if (client) client.release();
  }
};

export async function updateSpecificItemsStatus(req, res) {
  const { orderId } = req.params;
  const {
    itemRefs,
    receiverId,
    status,
    cid,
    forceRecalcEta = false,
  } = req.body || {};

  if (!Array.isArray(itemRefs) || itemRefs.length === 0) {
    return res.status(400).json({
      success: false,
      message: "itemRefs must be a non-empty array",
      error: "itemRefs must be a non-empty array",
    });
  }
  if (itemRefs.length > 20) {
    return res.status(400).json({
      success: false,
      message: "Maximum 20 items per request",
      error: "Maximum 20 items per request",
    });
  }

  let client;
  try {
    client = await pool.connect();
    await client.query("BEGIN");

    const statusRow = await getStatusRow(client, "order", status);
    if (!statusRow) {
      await client.query("ROLLBACK");
      return res.status(400).json({
        success: false,
        message: `Invalid status: "${status}"`,
        error: `Invalid status: "${status}"`,
      });
    }

    const params = [Number(orderId), itemRefs];
    let extraWhere = "";
    if (receiverId) {
      extraWhere = " AND receiver_id = $3";
      params.push(Number(receiverId));
    }
    const found = await client.query(
      `SELECT id, item_ref FROM order_items WHERE order_id = $1 AND item_ref = ANY($2::text[])${extraWhere}`,
      params,
    );
    if (found.rowCount === 0) {
      await client.query("ROLLBACK");
      return res.status(404).json({
        success: false,
        message: "No matching items found",
        error: "No matching items found",
        hint: receiverId
          ? "Item(s) may not belong to this receiver"
          : "Check item references",
      });
    }

    const eta =
      (await calculateETA(client, statusRow.order_status))?.eta ?? null;

    const bodyCid = itemRefs.length === 1 ? cid : null;
    const updated = [];
    for (const row of found.rows) {
      const containerId = await resolveItemContainer(
        client,
        Number(orderId),
        row.item_ref,
        bodyCid,
      );
      const u = await applyItemStatus(client, {
        itemIds: [row.id],
        containerId,
        statusRow,
        eta,
        receiverEta: forceRecalcEta ? eta : null,
        createdBy: req.user?.email || req.user?.username || "system",
        moduleId: 5,
        protectDelivered: false,
        onBackward: "throw",
      });
      updated.push(...u);
    }

    await client.query("COMMIT");
    return res.status(200).json({
      success: true,
      updatedCount: updated.length,
      eta,
      etd: eta,
      message: updated.length
        ? `Updated ${updated.length} item(s) to "${statusRow.order_status}"`
        : `Item(s) already at "${statusRow.order_status}"`,
    });
  } catch (err) {
    if (client) await client.query("ROLLBACK");
    logger.error("updateSpecificItemsStatus error:", err);
    return res.status(err.status || 500).json({
      success: false,
      code: err.code,
      message: err.status ? err.message : "Failed to update items",
      error: err.status ? err.message : "Failed to update items",
      details: err.message,
    });
  } finally {
    if (client) client.release();
  }
}

export async function notifySpecificItemsStatus(req, res) {
  const { orderId } = req.params;
  const {
    itemRefs,
    status,
    notifyClient = true,
    notifyParties = true,
  } = req.body || {};

  if (!Array.isArray(itemRefs) || itemRefs.length === 0) {
    return res
      .status(400)
      .json({ error: "itemRefs must be a non-empty array" });
  }

  try {
    const trimmedStatus = (status || "").trim();
    if (!trimmedStatus) {
      return res
        .status(400)
        .json({ error: "Status is required for notifications" });
    }

    const statusResult = await pool.query(
      `SELECT order_status, send_email FROM statuses WHERE status = true AND order_status ILIKE $1 LIMIT 1`,
      [trimmedStatus],
    );

    if (statusResult.rowCount === 0) {
      return res
        .status(400)
        .json({ error: `Invalid status: "${trimmedStatus}"` });
    }

    const globalSendEmail = statusResult.rows[0].send_email === true;
    const canonicalStatus = statusResult.rows[0].order_status;
    const statusSendEmail = await isStatusEmailEnabledForOrder(pool, {
      orderId: Number(orderId),
      orderStatus: canonicalStatus,
      globalEnabled: globalSendEmail,
    });

    if (!statusSendEmail || (!notifyClient && !notifyParties)) {
      return res.status(200).json({
        message: "Conditions not met to send emails for this status.",
        queuedCount: 0,
      });
    }

    const itemsRes = await pool.query(
      `SELECT id FROM order_items WHERE order_id = $1 AND item_ref = ANY($2::text[])`,
      [Number(orderId), itemRefs],
    );
    if (itemsRes.rowCount === 0) {
      return res
        .status(404)
        .json({ error: "No matching items found for notifications" });
    }

    const queued = await queueStatusEmails(pool, {
      itemIds: itemsRes.rows.map((r) => r.id),
      orderStatus: canonicalStatus,
      globalEnabled: globalSendEmail,
    });

    return res.status(200).json({
      success: true,
      message: queued
        ? `Successfully queued ${queued} notification email(s).`
        : "No valid email addresses found to notify.",
      queuedCount: queued,
    });
  } catch (err) {
    console.error("notifySpecificItemsStatus error:", err);
    return res
      .status(500)
      .json({ error: "Failed to queue notifications", details: err.message });
  }
}
