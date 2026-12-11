import {
  applyItemStatus,
  getStatusRow,
} from "../../../services/orders/statusSync.js";
import { calculateETA } from "../../../services/orders/calculateEta.js";
import {
  checkSplitPicks,
  containerIdFor,
  isSplit,
  loadItemContainers,
} from "../../../services/orders/collectionContainers.js";
import { getUnreleasedReceivers } from "../../zoho-invoices/zoho-bill.controller.js";
import pool from "../../../db/pool.js";
import { withUserAudit } from "../../../middleware/dbAudit.js";
import { DELIVERED_STATUS } from "./order.shared.js";
import { normalizeDate } from "./order-write.controller.js";

const COLLECTABLE_STATUSES = ["Ready for Delivery", DELIVERED_STATUS];

const isCollectableStatus = (status) =>
  COLLECTABLE_STATUSES.some(
    (s) =>
      s.toLowerCase() ===
      String(status ?? "")
        .trim()
        .toLowerCase(),
  );

async function markPickedDelivered(client, req, picks) {
  const plain = [];
  for (const [itemId, cids] of picks) {
    if (cids?.size) {
      await markItemsShipmentDelivered(client, req, [itemId], [...cids]);
    } else {
      plain.push(itemId);
    }
  }
  if (plain.length) await markItemsShipmentDelivered(client, req, plain);
}

const notCollectableMessage = (items) =>
  `Only items that are Ready for Delivery or Shipment Delivered can be collected. Not eligible: ${items
    .map((i) => `${i.item_ref} (${i.status || "Created"})`)
    .join(", ")}`;

async function markItemsShipmentDelivered(
  client,
  req,
  itemIds,
  containerIds = null,
) {
  const ids = [...new Set((itemIds || []).map(Number).filter(Boolean))];
  if (!ids.length) return [];
  const statusRow = await getStatusRow(client, "order", DELIVERED_STATUS);
  if (!statusRow) {
    throw new Error(`Status "${DELIVERED_STATUS}" is not configured`);
  }
  const eta = (await calculateETA(client, statusRow.order_status))?.eta ?? null;
  return applyItemStatus(client, {
    itemIds: ids,
    containerIds,
    statusRow,
    eta,
    createdBy: req.user?.email || req.user?.username || "system",
    moduleId: 5,
  });
}

export async function createOrderCollections(req, res) {
  let client;
  try {
    client = await pool.connect();
    await client.query("BEGIN");

    const { orderId } = req.params;
    const files = req.files || [];
    let collections = [];
    try {
      collections = JSON.parse(req.body.collections || "[]");
    } catch {
      await client.query("ROLLBACK");
      return res.status(400).json({ error: "Invalid collections payload" });
    }

    if (!collections.length) {
      await client.query("ROLLBACK");
      return res.status(400).json({ error: "No collections provided" });
    }

    const orderRes = await client.query("SELECT id FROM orders WHERE id = $1", [
      orderId,
    ]);
    if (orderRes.rowCount === 0) {
      await client.query("ROLLBACK");
      return res.status(404).json({ error: "Order not found" });
    }

    const receiverIds = [
      ...new Set(collections.map((c) => c.receiverId).filter(Boolean)),
    ];
    const blocked = await getUnreleasedReceivers(orderId, receiverIds);
    if (blocked === null) {
      await client.query("ROLLBACK");
      return res.status(404).json({ error: "Order not found" });
    }
    if (blocked.length) {
      await client.query("ROLLBACK");
      return res.status(403).json({
        error:
          "Payment is not completed and no approval is on file for the selected receiver",
        receiverIds: blocked,
      });
    }

    const pickedItemIds = [
      ...new Set(
        collections.flatMap((c) =>
          (c.items || []).map((it) => Number(it.orderItemId)).filter(Boolean),
        ),
      ),
    ];
    let containersByItem = new Map();
    if (pickedItemIds.length) {
      const { rows: pickedRows } = await client.query(
        `SELECT id, item_ref, status,
                GREATEST(0, COALESCE(remaining_qty, total_number, 0))::int AS remaining
           FROM order_items
          WHERE id = ANY($1::int[]) AND order_id = $2
          FOR UPDATE`,
        [pickedItemIds, orderId],
      );
      if (pickedRows.length !== pickedItemIds.length) {
        await client.query("ROLLBACK");
        return res
          .status(404)
          .json({ error: "One or more items do not belong to this order" });
      }
      containersByItem = await loadItemContainers(client, pickedItemIds);
      const notReady = pickedRows.filter(
        (r) =>
          !isSplit(containersByItem.get(r.id)) &&
          !isCollectableStatus(r.status),
      );
      if (notReady.length) {
        await client.query("ROLLBACK");
        return res.status(400).json({ error: notCollectableMessage(notReady) });
      }
      const splitError = checkSplitPicks(
        collections.flatMap((c) =>
          (c.items || []).map((it) => ({
            orderItemId: Number(it.orderItemId),
            itemRef: it.itemRef,
            containerId: it.containerId,
            qty: parseInt(it.qtyDelivered) || 0,
          })),
        ),
        containersByItem,
        new Map(pickedRows.map((r) => [r.id, r.remaining])),
      );
      if (splitError) {
        await client.query("ROLLBACK");
        return res.status(400).json({ error: splitError });
      }
    }

    const deliveredPicks = new Map();

    const filesByReceiver = {};
    for (const f of files) {
      const match = f.fieldname.match(/^gatepass_(.+)$/);
      if (!match) continue;
      const rid = match[1];
      (filesByReceiver[rid] = filesByReceiver[rid] || []).push(f);
    }

    const insertedCollections = [];

    for (let i = 0; i < collections.length; i++) {
      const c = collections[i];

      if (!c.receiverId) {
        await client.query("ROLLBACK");
        return res
          .status(400)
          .json({ error: `Collection #${i + 1} is missing a receiver` });
      }
      if (!Array.isArray(c.items) || c.items.length === 0) {
        await client.query("ROLLBACK");
        return res
          .status(400)
          .json({ error: `Collection #${i + 1} has no items selected` });
      }

      for (const it of c.items) {
        if (!it.orderItemId) {
          await client.query("ROLLBACK");
          return res.status(400).json({
            error: `Collection #${i + 1} has an item missing orderItemId (itemRef: ${it.itemRef})`,
          });
        }
        if (!it.qtyDelivered || Number(it.qtyDelivered) <= 0) {
          await client.query("ROLLBACK");
          return res.status(400).json({
            error: `Collection #${i + 1} has item ${it.itemRef} with invalid qtyDelivered`,
          });
        }
      }

      const headerRes = await withUserAudit(
        req,
        client,
        `INSERT INTO order_collections (
          order_id, receiver_id, collection_method, collection_scope,
          client_receiver_id, client_receiver_mobile, plate_no, delivery_date,
          status, created_by, remarks
        ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)
        RETURNING *`,
        [
          orderId,
          c.receiverId,
          c.collectionMethod || null,
          c.collectionScope || null,
          c.clientReceiverId || null,
          c.clientReceiverMobile || null,
          c.plateNo || null,
          c.deliveryDate ? normalizeDate(c.deliveryDate) : null,
          !!c.status,
          req.user?.email ?? null,
          String(c.remarks || "")
            .trim()
            .slice(0, 500) || null,
        ],
      );

      const collectionId = headerRes.rows[0].id;

      const createdGatepasses = [];
      if (Array.isArray(c.gatepasses) && c.gatepasses.length) {
        for (const g of c.gatepasses) {
          if (!g.driverName || !g.plateNo) continue;
          const gpNumber = `GP-${collectionId}-${Date.now().toString().slice(-6)}-${Math.floor(Math.random() * 90 + 10)}`;
          const gpRes = await client.query(
            `INSERT INTO gatepass_records
            (collection_id, gp_number, driver_name, driver_id, driver_contact,
            plate_no, pickup_location, qty, weight, commodity,
            marks_and_number, customer_name, customer_contact, gate_date)
          VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)
          RETURNING *`,
            [
              collectionId,
              gpNumber,
              g.driverName,
              g.driverId || null,
              g.driverContact || null,
              g.plateNo,
              g.pickupLocation || null,
              g.qty ? parseInt(g.qty, 10) : null,
              g.weight ? parseFloat(g.weight) : null,
              g.commodity || null,
              g.marksAndNumber || null,
              g.customerName || null,
              g.customerContact || null,
              g.gateDate || null,
            ],
          );
          createdGatepasses.push(gpRes.rows[0]);
        }
      }

      const itemValues = [];
      const itemPlaceholders = c.items
        .map((it, idx) => {
          const base = idx * 5;
          const containers = containersByItem.get(Number(it.orderItemId));
          const containerId = containerIdFor(containers, it.containerId);
          if (isSplit(containers)) {
            const set = deliveredPicks.get(Number(it.orderItemId)) || new Set();
            set.add(containerId);
            deliveredPicks.set(Number(it.orderItemId), set);
          } else if (!deliveredPicks.has(Number(it.orderItemId))) {
            deliveredPicks.set(Number(it.orderItemId), null);
          }
          itemValues.push(
            collectionId,
            it.orderItemId,
            it.itemRef,
            parseInt(it.qtyDelivered),
            containerId,
          );
          return `($${base + 1}, $${base + 2}, $${base + 3}, $${base + 4}, $${base + 5})`;
        })
        .join(", ");

      await client.query(
        `INSERT INTO order_collection_items (collection_id, order_item_id, item_ref, qty_delivered, container_id)
         VALUES ${itemPlaceholders}`,
        itemValues,
      );

      const gpFiles = filesByReceiver[String(c.receiverId)] || [];
      if (gpFiles.length) {
        const gpValues = [];
        const gpPlaceholders = gpFiles
          .map((f, idx) => {
            const base = idx * 6;
            gpValues.push(
              collectionId,
              f.path || f.secure_url || f.url,
              f.filename || f.public_id,
              f.originalname,
              f.mimetype,
              f.size,
            );
            return `($${base + 1}, $${base + 2}, $${base + 3}, $${base + 4}, $${base + 5}, $${base + 6})`;
          })
          .join(", ");

        await client.query(
          `INSERT INTO order_collection_gatepass (collection_id, url, public_id, originalname, mimetype, size)
           VALUES ${gpPlaceholders}`,
          gpValues,
        );
      }

      for (const it of c.items) {
        const qty = parseInt(it.qtyDelivered);

        const updateRes = await client.query(
          `UPDATE order_items
              SET delivered_qty = COALESCE(delivered_qty, 0) + $1,
                  remaining_qty = GREATEST(0, COALESCE(remaining_qty, total_number, 0) - $1)
            WHERE id = $2
            RETURNING id, item_ref, delivered_qty, remaining_qty`,
          [qty, it.orderItemId],
        );

        if (updateRes.rowCount === 0) {
          await client.query("ROLLBACK");
          return res.status(404).json({
            error: `Order item not found: orderItemId=${it.orderItemId} (itemRef: ${it.itemRef})`,
          });
        }
      }

      if (c.driverId && c.plateNo?.trim()) {
        await client.query(
          `UPDATE driver_tracks
        SET total_deliveries = total_deliveries + 1
      WHERE driver_id = $1
        AND lower(btrim(plate_no)) = lower(btrim($2))`,
          [c.driverId, c.plateNo],
        );
      }

      insertedCollections.push({ id: collectionId, ...c });
    }

    await markPickedDelivered(client, req, deliveredPicks);

    await client.query(
      `UPDATE orders o
          SET qty_delivered = COALESCE((
            SELECT SUM(COALESCE(oi.delivered_qty, 0))
              FROM order_items oi
              JOIN receivers r ON r.id = oi.receiver_id
             WHERE r.order_id = o.id
          ), 0)
        WHERE o.id = $1`,
      [orderId],
    );

    await client.query("COMMIT");
    res.status(201).json({ success: true, collections: insertedCollections });
  } catch (error) {
    console.error("Error creating order collections:", error);
    if (client) await client.query("ROLLBACK");
    return res
      .status(500)
      .json({ error: "Internal server error", details: error.message });
  } finally {
    if (client) client.release();
  }
}

export async function updateCollectionStatus(req, res) {
  let client;
  try {
    const { collectionId } = req.params;
    const { status } = req.body;

    client = await pool.connect();
    const result = await withUserAudit(
      req,
      client,
      `UPDATE order_collections SET status = $1, updated_at = now() WHERE id = $2 RETURNING *`,
      [!!status, collectionId],
    );

    if (result.rowCount === 0) {
      return res.status(404).json({ error: "Collection not found" });
    }

    return res.json({ success: true, collection: result.rows[0] });
  } catch (error) {
    console.error("Error updating collection status:", error);
    return res
      .status(500)
      .json({ error: "Internal server error", details: error.message });
  } finally {
    if (client) client.release();
  }
}

export const createGatepass = async (req, res) => {
  let client;
  try {
    const { collectionId } = req.params;
    const {
      driverName,
      driverId,
      driverContact,
      plateNo,
      pickupLocation,
      qty,
      weight,
      commodity,
      marksAndNumber,
      customerName,
      customerContact,
      gateDate,
    } = req.body;

    if (!driverName || !plateNo) {
      return res
        .status(400)
        .json({ error: "Driver name and truck number are required" });
    }

    client = await pool.connect();

    const collectionRes = await client.query(
      "SELECT id, order_id, receiver_id FROM order_collections WHERE id = $1",
      [collectionId],
    );
    if (collectionRes.rowCount === 0) {
      return res.status(404).json({ error: "Collection not found" });
    }

    const { order_id, receiver_id } = collectionRes.rows[0];
    const blocked = await getUnreleasedReceivers(order_id, [receiver_id]);
    if (blocked === null) {
      return res.status(404).json({ error: "Order not found" });
    }
    if (blocked.length) {
      return res.status(403).json({
        error:
          "Payment is not completed and no approval is on file for this receiver",
      });
    }

    const gpNumber = `GP-${collectionId}-${Date.now().toString().slice(-6)}`;

    const result = await withUserAudit(
      req,
      client,
      `INSERT INTO gatepass_records
        (collection_id, gp_number, driver_name, driver_id, driver_contact,
         plate_no, pickup_location, qty, weight, commodity,
         marks_and_number, customer_name, customer_contact, gate_date)
       VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)
       RETURNING *`,
      [
        collectionId,
        gpNumber,
        driverName,
        driverId || null,
        driverContact || null,
        plateNo,
        pickupLocation || null,
        qty ? parseInt(qty, 10) : null,
        weight ? parseFloat(weight) : null,
        commodity || null,
        marksAndNumber || null,
        customerName || null,
        customerContact || null,
        gateDate || null,
      ],
    );

    return res.status(201).json({ success: true, gatepass: result.rows[0] });
  } catch (error) {
    console.error("Error creating gatepass:", error);
    return res
      .status(500)
      .json({ error: "Internal server error", details: error.message });
  } finally {
    if (client) client.release();
  }
};

export const getGatepassesForCollection = async (req, res) => {
  let client;
  try {
    const { collectionId } = req.params;
    client = await pool.connect();
    const result = await client.query(
      "SELECT * FROM gatepass_records WHERE collection_id = $1 ORDER BY id DESC",
      [collectionId],
    );
    return res.json({ gatepasses: result.rows });
  } catch (error) {
    console.error("Error fetching gatepasses:", error);
    return res.status(500).json({ error: "Internal server error" });
  } finally {
    if (client) client.release();
  }
};

export async function syncOrderTrackingIds(req, res) {
  const input = Array.isArray(req.body?.rows) ? req.body.rows : [];
  if (!input.length) {
    return res
      .status(400)
      .json({ success: false, message: "rows[] is required" });
  }

  const groups = new Map();
  for (const r of input) {
    const refId = String(r?.refId ?? "")
      .trim()
      .toUpperCase();
    const orderNo = String(r?.orderNo ?? "")
      .trim()
      .toUpperCase();
    if (!refId || !orderNo) continue;
    const m = /^(\d+)([A-Z])?$/.exec(orderNo);
    const base = m ? m[1] : orderNo;
    const suffix = m?.[2] || "";
    if (!groups.has(base)) groups.set(base, []);
    groups.get(base).push({ refId, orderNo, suffix });
  }

  const result = {
    updated: 0,
    unchanged: 0,
    mapInserted: 0,
    mapUpdated: 0,
    unmatched: [],
    conflicts: [],
  };

  const client = await pool.connect();
  try {
    await client.query("BEGIN");

    const bases = [...groups.keys()];
    const allOrderNos = [...groups.values()].flat().map((p) => p.orderNo);

    const { rows: orderRows } = await client.query(
      `SELECT id, TRIM(rgl_booking_number) AS form, tracking_id
         FROM orders
        WHERE TRIM(rgl_booking_number) = ANY($1::text[])`,
      [bases],
    );
    const ordersByForm = new Map();
    for (const o of orderRows) {
      if (!ordersByForm.has(o.form)) ordersByForm.set(o.form, []);
      ordersByForm.get(o.form).push(o);
    }

    const { rows: mapRows } = await client.query(
      `SELECT id, UPPER(TRIM(form_number)) AS form, tracking_id
         FROM order_tracking_map
        WHERE UPPER(TRIM(form_number)) = ANY($1::text[])`,
      [allOrderNos],
    );
    const mapByForm = new Map();
    for (const m of mapRows)
      if (!mapByForm.has(m.form)) mapByForm.set(m.form, m);

    const plans = [];
    for (const [base, parts] of groups) {
      const matches = ordersByForm.get(base) || [];
      if (matches.length === 0) {
        result.unmatched.push(base);
        continue;
      }
      if (matches.length > 1) {
        result.conflicts.push({
          orderNo: base,
          reason: `${matches.length} orders share this form number`,
        });
        continue;
      }
      const order = matches[0];
      const primary = [...parts].sort((a, b) =>
        a.suffix.localeCompare(b.suffix),
      )[0];

      const mapInserts = [];
      const mapUpdates = [];
      for (const p of parts.filter((x) => x.suffix)) {
        const ex = mapByForm.get(p.orderNo);
        if (!ex) mapInserts.push(p);
        else if (String(ex.tracking_id).trim().toUpperCase() !== p.refId)
          mapUpdates.push({ id: ex.id, refId: p.refId });
      }

      const current = (order.tracking_id || "").trim().toUpperCase();
      plans.push({
        order,
        primary,
        mapInserts,
        mapUpdates,
        needsUpdate: current !== primary.refId,
      });
    }

    const newRefByOrder = new Map(
      plans
        .filter((p) => p.needsUpdate)
        .map((p) => [p.order.id, p.primary.refId]),
    );
    const refsToAssign = [...new Set(newRefByOrder.values())];
    const clashByRef = new Map();
    if (refsToAssign.length) {
      const { rows: clashRows } = await client.query(
        `SELECT id, rgl_booking_number, UPPER(TRIM(tracking_id)) AS t
           FROM orders
          WHERE UPPER(TRIM(tracking_id)) = ANY($1::text[])`,
        [refsToAssign],
      );
      for (const c of clashRows) {
        const moving =
          newRefByOrder.has(c.id) && newRefByOrder.get(c.id) !== c.t;
        if (!moving) clashByRef.set(c.t, c);
      }
    }

    const orderIds = [];
    const orderRefs = [];
    const insForms = [];
    const insRefs = [];
    const updIds = [];
    const updRefs = [];

    for (const p of plans) {
      const clash = clashByRef.get(p.primary.refId);
      if (p.needsUpdate && clash && clash.id !== p.order.id) {
        result.conflicts.push({
          orderNo: p.primary.orderNo,
          reason: `${p.primary.refId} is already used by order ${clash.rgl_booking_number}`,
        });
        continue;
      }
      p.mapInserts.forEach((x) => {
        insForms.push(x.orderNo);
        insRefs.push(x.refId);
      });
      p.mapUpdates.forEach((x) => {
        updIds.push(x.id);
        updRefs.push(x.refId);
      });
      if (p.needsUpdate) {
        orderIds.push(p.order.id);
        orderRefs.push(p.primary.refId);
      } else {
        result.unchanged++;
      }
    }

    if (orderIds.length) {
      await client.query(
        `UPDATE orders o SET tracking_id = v.t
           FROM unnest($1::int[], $2::text[]) AS v(id, t)
          WHERE o.id = v.id`,
        [orderIds, orderRefs],
      );
      result.updated = orderIds.length;
    }
    if (insForms.length) {
      await client.query(
        `INSERT INTO order_tracking_map (form_number, tracking_id)
         SELECT * FROM unnest($1::text[], $2::text[])`,
        [insForms, insRefs],
      );
      result.mapInserted = insForms.length;
    }
    if (updIds.length) {
      await client.query(
        `UPDATE order_tracking_map m SET tracking_id = v.t
           FROM unnest($1::int[], $2::text[]) AS v(id, t)
          WHERE m.id = v.id`,
        [updIds, updRefs],
      );
      result.mapUpdated = updIds.length;
    }

    await client.query("COMMIT");
    return res.json({ success: true, ...result });
  } catch (err) {
    await client.query("ROLLBACK").catch(() => {});
    console.error("syncOrderTrackingIds error:", err);
    return res.status(500).json({
      success: false,
      message: "Failed to sync tracking IDs",
      details: err.message,
    });
  } finally {
    client.release();
  }
}

export async function markOrderCollected(req, res) {
  let client;
  try {
    client = await pool.connect();
    await client.query("BEGIN");

    const { orderId } = req.params;
    const remarks =
      String(req.body?.remarks || "")
        .trim()
        .slice(0, 500) || null;
    const wanted = Array.isArray(req.body?.receiverIds)
      ? req.body.receiverIds.map(Number).filter(Boolean)
      : [];

    const orderRes = await client.query("SELECT id FROM orders WHERE id = $1", [
      orderId,
    ]);
    if (orderRes.rowCount === 0) {
      await client.query("ROLLBACK");
      return res.status(404).json({ error: "Order not found" });
    }

    const { rows } = await client.query(
      `SELECT oi.id, oi.item_ref, oi.status, oi.receiver_id,
              GREATEST(0, COALESCE(oi.remaining_qty, oi.total_number, 0)) AS remaining
         FROM order_items oi
         JOIN receivers r ON r.id = oi.receiver_id
        WHERE r.order_id = $1
          AND ($2::int[] IS NULL OR r.id = ANY($2::int[]))
        FOR UPDATE OF oi`,
      [orderId, wanted.length ? wanted : null],
    );

    const open = rows.filter((r) => Number(r.remaining) > 0);
    if (open.length === 0) {
      await client.query("ROLLBACK");
      return res.status(400).json({ error: "Nothing left to collect" });
    }

    const byReceiver = {};
    for (const it of open) (byReceiver[it.receiver_id] ||= []).push(it);
    const receiverIds = Object.keys(byReceiver).map(Number);

    const blocked = await getUnreleasedReceivers(orderId, receiverIds);
    if (blocked === null) {
      await client.query("ROLLBACK");
      return res.status(404).json({ error: "Order not found" });
    }
    if (blocked.length) {
      await client.query("ROLLBACK");
      return res.status(403).json({
        error: "Payment is not completed for the selected receiver",
        receiverIds: blocked,
      });
    }

    const containersByItem = await loadItemContainers(
      client,
      open.map((i) => i.id),
    );
    const notReady = open.filter(
      (i) =>
        !isSplit(containersByItem.get(i.id)) && !isCollectableStatus(i.status),
    );
    if (notReady.length) {
      await client.query("ROLLBACK");
      return res.status(400).json({ error: notCollectableMessage(notReady) });
    }

    const picksByItem = new Map();
    const deliveredPicks = new Map();
    for (const it of open) {
      const containers = containersByItem.get(it.id) || [];
      if (!isSplit(containers)) {
        picksByItem.set(it.id, [
          { cid: containers[0]?.cid ?? null, qty: Number(it.remaining) },
        ]);
        deliveredPicks.set(it.id, null);
        continue;
      }
      let left = Number(it.remaining);
      const picks = [];
      for (const c of containers) {
        if (!c.ready || c.remaining <= 0 || left <= 0) continue;
        const qty = Math.min(c.remaining, left);
        picks.push({ cid: c.cid, qty });
        left -= qty;
      }
      if (!picks.length) {
        await client.query("ROLLBACK");
        return res.status(400).json({
          error: `${it.item_ref} is split across containers and none of them is Ready for Delivery yet`,
        });
      }
      picksByItem.set(it.id, picks);
      deliveredPicks.set(it.id, new Set(picks.map((p) => p.cid)));
    }

    const created = [];
    for (const rid of receiverIds) {
      const items = byReceiver[rid];
      const headerRes = await withUserAudit(
        req,
        client,
        `INSERT INTO order_collections (
           order_id, receiver_id, collection_method, collection_scope,
           delivery_date, status, created_by, remarks
         ) VALUES ($1,$2,'Marked as Collected','Full',CURRENT_DATE,true,$3,$4)
         RETURNING id`,
        [orderId, rid, req.user?.email ?? null, remarks],
      );
      const collectionId = headerRes.rows[0].id;

      const rowsToInsert = items.flatMap((it) =>
        picksByItem.get(it.id).map((p) => ({ it, ...p })),
      );
      const vals = [];
      const ph = rowsToInsert
        .map((row, idx) => {
          const b = idx * 5;
          vals.push(collectionId, row.it.id, row.it.item_ref, row.qty, row.cid);
          return `($${b + 1},$${b + 2},$${b + 3},$${b + 4},$${b + 5})`;
        })
        .join(", ");
      await client.query(
        `INSERT INTO order_collection_items (collection_id, order_item_id, item_ref, qty_delivered, container_id)
         VALUES ${ph}`,
        vals,
      );

      for (const row of rowsToInsert) {
        await client.query(
          `UPDATE order_items
              SET delivered_qty = COALESCE(delivered_qty, 0) + $1,
                  remaining_qty = GREATEST(0, COALESCE(remaining_qty, total_number, 0) - $1)
            WHERE id = $2`,
          [row.qty, row.it.id],
        );
      }
      created.push(collectionId);
    }

    await markPickedDelivered(client, req, deliveredPicks);

    await client.query(
      `UPDATE orders o
          SET qty_delivered = COALESCE((
            SELECT SUM(COALESCE(oi.delivered_qty, 0))
              FROM order_items oi
              JOIN receivers r ON r.id = oi.receiver_id
             WHERE r.order_id = o.id
          ), 0)
        WHERE o.id = $1`,
      [orderId],
    );

    await client.query("COMMIT");
    res.status(201).json({ success: true, collectionIds: created });
  } catch (error) {
    console.error("Error marking order collected:", error);
    if (client) await client.query("ROLLBACK");
    res
      .status(500)
      .json({ error: "Internal server error", details: error.message });
  } finally {
    if (client) client.release();
  }
}
