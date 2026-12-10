import pool from "../../db/pool.js";
import { withUserAudit } from "../../middleware/dbAudit.js";
import logger from "../../services/logger.js";
import {
  calculateETA,
  computeDaysUntilEta,
} from "../../services/calculateEta.js";
import { moveReceiverToNextStatus } from "../../services/moveReceiverToNextStatus.js";
import { createOrderTracking } from "../../services/createOrderTracking.js";
import {
  getStatusRow,
  applyItemStatus,
  queueStatusEmails,
  isStatusEmailEnabledForOrder,
} from "../../services/statusSync.js";
import { withTransaction } from "../../services/transaction.js";
import {
  getReceiverPayments,
  getUnreleasedReceivers,
} from "../zoho-invoices/zoho-bill.controller.js";
import crypto from "crypto";
import {
  ASSIGNED_ROWS_SQL as assignedRows,
  assignedRowsSql,
  resolvedConsignmentSql,
} from "../../services/assignedRows.js";
import {
  checkSplitPicks,
  containerIdFor,
  isSplit,
  loadItemContainers,
} from "../../services/collectionContainers.js";

const ORDER_TRACKING_PREFIX = "RGSL-ORD-";
const ITEM_TRACKING_PREFIX = "RGSL-ITM-";
const RECEIVER_TRACKING_PREFIX = "RGSL-RCV-";
const TRACKING_CHARS = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789";

const randomTrackingSuffix = () =>
  Array.from(
    crypto.randomBytes(6),
    (b) => TRACKING_CHARS[b % TRACKING_CHARS.length],
  ).join("");

const generateTrackingId = async (client, used) => {
  for (let i = 0; i < 10; i++) {
    const id = `${ORDER_TRACKING_PREFIX}${randomTrackingSuffix()}`;
    if (used.has(id)) continue;
    const { rowCount } = await client.query(
      `SELECT 1 FROM orders WHERE tracking_id = $1`,
      [id],
    );
    if (rowCount === 0) {
      used.add(id);
      return id;
    }
  }
  throw new Error("Failed to generate unique tracking id");
};

const generateItemTrackingId = async (client, used) => {
  for (let i = 0; i < 10; i++) {
    const id = `${ITEM_TRACKING_PREFIX}${randomTrackingSuffix()}`;
    if (used.has(id)) continue;
    const { rowCount } = await client.query(
      `SELECT 1 FROM order_items WHERE tracking_id = $1`,
      [id],
    );
    if (rowCount === 0) {
      used.add(id);
      return id;
    }
  }
  throw new Error("Failed to generate unique tracking id");
};

const generateReceiverTrackingId = async (client, used) => {
  for (let i = 0; i < 10; i++) {
    const id = `${RECEIVER_TRACKING_PREFIX}${randomTrackingSuffix()}`;
    if (used.has(id)) continue;
    const { rowCount } = await client.query(
      `SELECT 1 FROM receivers WHERE tracking_id = $1`,
      [id],
    );
    if (rowCount === 0) {
      used.add(id);
      return id;
    }
  }
  throw new Error("Failed to generate unique tracking id");
};

function normalizeDate(dateStr) {
  if (!dateStr) return null;
  const date = new Date(dateStr);
  return isNaN(date.getTime()) ? null : date.toISOString().split("T")[0];
}

export async function createOrder(req, res) {
  let client;
  try {
    client = await pool.connect();
    await client.query("BEGIN");

    const b = req.body || {};
    const files = req.files || {};
    const isSender = (b.sender_type || "sender") === "sender";
    const emailTargets = [];
    const usedTrackingIds = new Set();

    let shippingParties = [];
    try {
      shippingParties = JSON.parse(isSender ? b.receivers : b.senders) || [];
    } catch {}

    if (!shippingParties.length) {
      await client.query("ROLLBACK");
      return res.status(400).json({
        error: "Invalid create fields",
        details: `Shipping parties (${isSender ? "receivers" : "senders"}) is required`,
      });
    }

    let flatOrderItems = [];
    try {
      flatOrderItems = JSON.parse(b.order_items || "[]");
    } catch {}

    const itemsByParty = flatOrderItems.reduce((acc, item) => {
      const parts = (item.item_ref || item.itemRef || "").split("-");
      const idx = parts.length >= 6 ? parseInt(parts[3]) - 1 : 0;
      (acc[idx] = acc[idx] || []).push(item);
      return acc;
    }, {});

    let dropOffByParty = {};
    try {
      JSON.parse(b.drop_off_details || "[]").forEach((d) => {
        const idx = parseInt(d.receiver_index);
        if (!isNaN(idx))
          (dropOffByParty[idx] = dropOffByParty[idx] || []).push(d);
      });
    } catch {}

    if (!b.rgl_booking_number?.trim() || !b.sender_type?.trim()) {
      await client.query("ROLLBACK");
      return res.status(400).json({
        error: "Invalid create fields",
        details: "rglBookingNumber is required; senderType is required",
      });
    }

    const buildFileList = (existingKey, uploadKey) => {
      let list = [];
      try {
        list = JSON.parse(b[existingKey] || "[]");
        if (!Array.isArray(list)) list = [];
      } catch {}
      const uploaded = (files[uploadKey] || []).flatMap((f) => {
        const url = f.path || f.secure_url || f.url;
        return url
          ? [
              {
                url,
                public_id: f.filename || f.public_id,
                originalname: f.originalname,
                mimetype: f.mimetype,
                size: f.size,
                uploadedAt: new Date().toISOString(),
              },
            ]
          : [];
      });
      return [...list, ...uploaded];
    };

    const newAttachments = buildFileList("attachments_existing", "attachments");
    const newGatepass = buildFileList("gatepass_existing", "gatepass");

    const ownerPrefix = isSender ? "sender" : "receiver";
    const partyPrefix = isSender ? "receiver" : "sender";

    const owner = {
      name: b[`${ownerPrefix}_name`] || "",
      contact: b[`${ownerPrefix}_contact`] || "",
      address: b[`${ownerPrefix}_address`] || "",
      email: b[`${ownerPrefix}_email`] || "",
      ref: b[`${ownerPrefix}_ref`] || "",
      remarks: b[`${ownerPrefix}_remarks`] || "",
    };

    const duplicateCheck = await client.query(
      `
      SELECT
        EXISTS(
          SELECT 1
          FROM orders
          WHERE booking_ref = $1
        ) AS booking_ref_exists,

        EXISTS(
          SELECT 1
          FROM orders
          WHERE rgl_booking_number = $2
        ) AS rgl_booking_exists
      `,
      [b.booking_ref, b.rgl_booking_number],
    );

    const { booking_ref_exists, rgl_booking_exists } = duplicateCheck.rows[0];

    if (booking_ref_exists || rgl_booking_exists) {
      await client.query("ROLLBACK");

      return res.status(409).json({
        success: false,
        error: [
          booking_ref_exists && "Booking Ref already exists",
          rgl_booking_exists && "RGL Booking Number already exists",
        ]
          .filter(Boolean)
          .join("; "),
      });
    }

    const bookingFormId = parseInt(b.booking_confirmation_id, 10) || null;
    if (bookingFormId) {
      const {
        rows: [form],
      } = await client.query(
        `SELECT bc.imported_order_id,
                EXISTS (SELECT 1 FROM booking_confirmation_senders s
                          LEFT JOIN booking_party_approvals a
                            ON a.party_type = 'sender' AND a.party_id = s.id
                         WHERE s.booking_form_id = bc.id
                           AND CASE WHEN a.signing_party_id IS NULL
                                    THEN s.booking_submitted_at IS NOT NULL
                                    ELSE COALESCE(a.approved, false) END) AS sender_done
           FROM booking_confirmations bc
          WHERE bc.id = $1
          FOR UPDATE OF bc`,
        [bookingFormId],
      );

      if (!form) {
        await client.query("ROLLBACK");
        return res
          .status(404)
          .json({ success: false, error: "Booking form not found" });
      }
      if (form.imported_order_id) {
        await client.query("ROLLBACK");
        return res.status(409).json({
          success: false,
          error: "This booking form has already been imported into an order",
        });
      }
      if (!form.sender_done) {
        await client.query("ROLLBACK");
        return res.status(400).json({
          success: false,
          error:
            "The sender must submit the form (and have it approved, if sent for signature) before importing",
        });
      }
    }

    const statusEmailRes = await client.query(
      `SELECT order_status, send_email, status FROM statuses`,
    );
    const sendEmailMap = {};
    statusEmailRes.rows.forEach((r) => {
      sendEmailMap[r.order_status] = r.send_email === true;
    });

    // Per-order email config chosen on the Add Order page:
    // [{ order_status, send_email }]. Unknown/inactive statuses are ignored.
    // It overrides the global statuses.send_email toggle for this order only,
    // so we also apply it to sendEmailMap (used for the "order created" email).
    let rawStatusEmailConfig = [];
    try {
      const parsed = JSON.parse(b.status_email_config || "[]");
      if (Array.isArray(parsed)) rawStatusEmailConfig = parsed;
    } catch {}

    const knownStatusNames = new Map(
      statusEmailRes.rows
        .filter((r) => r.order_status && r.status !== false)
        .map((r) => [r.order_status.toLowerCase(), r.order_status]),
    );
    const orderStatusEmailConfig = new Map();
    for (const entry of rawStatusEmailConfig) {
      const canonical = knownStatusNames.get(
        String(entry?.order_status ?? "")
          .trim()
          .toLowerCase(),
      );
      if (!canonical) continue;
      orderStatusEmailConfig.set(
        canonical,
        entry.send_email === true || entry.send_email === "true",
      );
    }
    orderStatusEmailConfig.forEach((enabled, name) => {
      sendEmailMap[name] = enabled;
    });

    const orderTrackingId = await generateTrackingId(client, usedTrackingIds);

    const ordersResult = await withUserAudit(
      req,
      client,
      `INSERT INTO orders (
        booking_ref, status, rgl_booking_number, place_of_loading, point_of_origin,
        final_destination, place_of_delivery, order_remarks, attachments, tracking_id
      ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)
      RETURNING id, booking_ref, tracking_id, status, created_at, created_by, updated_by`,
      [
        b.booking_ref,
        b.status || "Created",
        b.rgl_booking_number,
        b.place_of_loading,
        b.point_of_origin,
        b.final_destination,
        b.place_of_delivery,
        b.order_remarks || "",
        JSON.stringify(newAttachments),
        orderTrackingId,
      ],
    );

    const { id: orderId } = ordersResult.rows[0];
    const newOrder = ordersResult.rows[0];

    if (orderStatusEmailConfig.size) {
      await client.query(
        `INSERT INTO order_status_email_config (order_id, order_status, send_email)
         SELECT $1, u.order_status, u.send_email
           FROM unnest($2::text[], $3::boolean[]) AS u(order_status, send_email)`,
        [
          orderId,
          [...orderStatusEmailConfig.keys()],
          [...orderStatusEmailConfig.values()],
        ],
      );
    }

    if (bookingFormId) {
      await client.query(
        `UPDATE booking_confirmations
            SET imported_order_id = $1, imported_at = NOW()
          WHERE id = $2`,
        [orderId, bookingFormId],
      );
    }

    const senderResult = await client.query(
      `INSERT INTO senders (
        order_id, sender_name, sender_contact, sender_address, sender_email,
        sender_ref, sender_remarks, sender_type, selected_sender_owner
      ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
      RETURNING id`,
      [
        orderId,
        owner.name,
        owner.contact,
        owner.address,
        owner.email,
        owner.ref,
        owner.remarks,
        b.sender_type || "sender",
        b.selected_sender_owner || "",
      ],
    );
    const senderId = senderResult.rows[0].id;
    const trackingData = [];
    const trackingRows = [];

    const ownerStatus = b.status || "Created";
    const ownerRequestedEmail =
      b.send_email_notification === true ||
      b.send_email_notification === "true";

    await client.query(`UPDATE senders SET email_opt_in = $1 WHERE id = $2`, [
      ownerRequestedEmail,
      senderId,
    ]);

    const ownerWantsEmail =
      ownerRequestedEmail && sendEmailMap[ownerStatus] === true;

    if (ownerRequestedEmail && !ownerWantsEmail) {
      console.warn(
        `[createOrder] Owner (sender ${senderId}) requested email but status "${ownerStatus}" has send_email=false; skipping`,
      );
    }

    const itemTrackingByRef = {};
    const receiverEmailPlans = [];
    for (let i = 0; i < shippingParties.length; i++) {
      const p = shippingParties[i];
      const items = itemsByParty[i] || [];

      const totalNumber = items.reduce(
        (s, it) => s + (parseInt(it.total_number || it.totalNumber) || 0),
        0,
      );
      const totalWeight = items.reduce(
        (s, it) => s + (parseFloat(it.weight) || 0),
        0,
      );

      const etaCalc = p.eta
        ? normalizeDate(p.eta)
        : await calculateETA(client, p.status || "Created");
      const normEta =
        typeof etaCalc === "string" ? etaCalc : etaCalc?.eta || null;
      const normEtd = p.etd ? normalizeDate(p.etd) : null;
      const receiverItemRefs = items
        .map((it) => it.item_ref || it.itemRef || "")
        .filter(Boolean)
        .join(",");

      const receiverTrackingId = await generateReceiverTrackingId(
        client,
        usedTrackingIds,
      );

      const recResult = await withUserAudit(
        req,
        client,
        `INSERT INTO receivers (
          order_id, receiver_name, receiver_contact, receiver_address, receiver_email,
          receiver_marks_and_number, eta, etd, shipping_line,
          consignment_vessel, consignment_number, consignment_marks, consignment_voyage,
          total_number, total_weight, remarks, containers, status, full_partial, qty_delivered, item_ref, receiver_ref, tracking_id
        ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22, $23)
        RETURNING id`,
        [
          orderId,
          p[`${partyPrefix}_name`] || p.receiver_name || p.sender_name || "",
          p[`${partyPrefix}_contact`] ||
            p.receiver_contact ||
            p.sender_contact ||
            "",
          p[`${partyPrefix}_address`] ||
            p.receiver_address ||
            p.sender_address ||
            "",
          p[`${partyPrefix}_email`] || p.receiver_email || p.sender_email || "",
          p.receiver_marks_and_number || p.sender_marks_and_number || "",
          normEta,
          normEtd,
          "",
          "",
          "",
          "",
          "",
          totalNumber || null,
          totalWeight || null,
          p.remarks || "",
          JSON.stringify(p.containers || p.containerDetails || []),
          p.status || "Created",
          p.full_partial || "Full",
          p.qty_delivered ? parseInt(p.qty_delivered) : null,
          receiverItemRefs,
          p[`${partyPrefix}_ref`] || p.receiver_ref || p.sender_ref || "",
          receiverTrackingId,
        ],
      );

      const receiverId = recResult.rows[0].id;
      const receiverRef =
        p[`${partyPrefix}_ref`] || p.receiver_ref || p.sender_ref || "";

      const partyStatus = p.status || b.status || "Created";
      const partyRequestedEmail =
        p.send_email_notification === true ||
        p.send_email_notification === "true" ||
        p.sendEmailNotification === true ||
        p.sendEmailNotification === "true";

      await client.query(
        `UPDATE receivers SET email_opt_in = $1 WHERE id = $2`,
        [partyRequestedEmail, receiverId],
      );

      const wantsEmail =
        partyRequestedEmail && sendEmailMap[partyStatus] === true;

      if (partyRequestedEmail && !wantsEmail) {
        console.warn(
          `[createOrder] Receiver ${receiverId} requested email but status "${partyStatus}" has send_email=false; skipping`,
        );
      }

      const partyEmail = (
        p[`${partyPrefix}_email`] ||
        p[`${partyPrefix}Email`] ||
        p.receiver_email ||
        p.receiverEmail ||
        p.sender_email ||
        p.senderEmail ||
        ""
      ).trim();

      const partyName =
        p[`${partyPrefix}_name`] ||
        p[`${partyPrefix}Name`] ||
        p.receiver_name ||
        p.receiverName ||
        p.sender_name ||
        p.senderName ||
        "";

      receiverEmailPlans.push({
        id: receiverId,
        email: partyEmail,
        name: partyName,
        wants: wantsEmail,
        status: partyStatus,
        trackingId: receiverTrackingId,
        itemRefs: items
          .map((it) => it.item_ref || it.itemRef || "")
          .filter(Boolean),
      });

      for (const item of items) {
        const itemRef = item.item_ref || item.itemRef || "";
        const itemTrackingId = await generateItemTrackingId(
          client,
          usedTrackingIds,
        );
        itemTrackingByRef[itemRef] = itemTrackingId;
        await withUserAudit(
          req,
          client,
          `INSERT INTO order_items (
            order_id, sender_id, receiver_id, item_ref, pickup_location, delivery_address,
            category, subcategory, type, total_number, weight, container_details, status, tracking_id
          ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)`,
          [
            orderId,
            senderId,
            receiverId,
            itemRef,
            item.pickup_location || item.pickupLocation || "",
            item.delivery_address || item.deliveryAddress || "",
            item.category || "",
            item.subcategory || "",
            item.type || "",
            parseInt(item.total_number || item.totalNumber) || 0,
            parseFloat(item.weight) || 0,
            JSON.stringify(
              item.containerDetails || item.container_details || [],
            ),
            item.status || "Created",
            itemTrackingId,
          ],
        );

        trackingRows.push([
          orderId,
          senderId,
          owner.ref || null,
          receiverId,
          receiverRef || null,
          item.status || "Created",
          normEta,
          normEtd || normEta,
          req.user?.username || req.user?.email || req.user?.id || "system",
          itemRef,
          5,
        ]);
      }

      for (const row of trackingRows) {
        await client.query(
          `
            INSERT INTO order_tracking (
              order_id,
              sender_id,
              sender_ref,
              receiver_id,
              receiver_ref,
              status,
              eta,
              etd,
              created_by,
              item_ref,
              created_time,
              module_id
            )
            VALUES (
              $1, $2, $3, $4, $5,
              $6, $7, $8, $9, $10,
              NOW(),
              $11
            )
          `,
          row,
        );
      }
      trackingRows.length = 0;

      for (const d of dropOffByParty[i] || []) {
        await withUserAudit(
          req,
          client,
          `INSERT INTO drop_off_details (
            order_id, receiver_id, drop_method, dropoff_name, drop_off_cnic, drop_off_mobile, plate_no, drop_date
          ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8)`,
          [
            orderId,
            receiverId,
            d.drop_method || null,
            d.dropoff_name || null,
            d.drop_off_cnic || null,
            d.drop_off_mobile || null,
            d.plate_no || null,
            d.drop_date ? normalizeDate(d.drop_date) : null,
          ],
        );
      }

      trackingData.push({
        receiverId,
        status: p.status || b.status,
        totalShippingDetails: items.length,
        totalDropOffDetails: (dropOffByParty[i] || []).length,
      });
    }

    const ownerEmail = (owner.email || "").trim();
    if (ownerWantsEmail && ownerEmail) {
      emailTargets.push({
        id: senderId,
        type: "sender",
        email: ownerEmail,
        name: owner.name,
        trackingId: orderTrackingId,
      });
    }

    const multiReceiver = shippingParties.length > 1;
    for (const plan of receiverEmailPlans) {
      if (plan.wants && !plan.email) {
        console.warn(
          `[createOrder] Receiver ${plan.id} wants email but has no email address; skipping`,
        );
      }
      if (!plan.wants || !plan.email) continue;
      emailTargets.push({
        id: plan.id,
        type: "receiver",
        email: plan.email,
        name: plan.name,
        trackingId: multiReceiver ? plan.trackingId : orderTrackingId,
      });
    }

    await withUserAudit(
      req,
      client,
      `INSERT INTO transport_details (
        order_id, transport_type, drop_method, dropoff_name, drop_off_cnic, drop_off_mobile,
        plate_no, drop_date, collection_method, collection_scope, qty_delivered,
        client_receiver_name, client_receiver_id, client_receiver_mobile, delivery_date, gatepass,
        third_party_transport, driver_name, driver_contact, driver_nic, driver_pickup_location, truck_number
      ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22)
      RETURNING id`,
      [
        orderId,
        b.transport_type,
        b.drop_method || null,
        b.dropoff_name || null,
        b.drop_off_cnic || null,
        b.drop_off_mobile || null,
        b.plate_no || null,
        b.drop_date ? normalizeDate(b.drop_date) : null,
        b.collection_method || null,
        b.collection_scope || null,
        b.qty_delivered ? parseInt(b.qty_delivered) : null,
        b.client_receiver_name || null,
        b.client_receiver_id || null,
        b.client_receiver_mobile || null,
        b.delivery_date ? normalizeDate(b.delivery_date) : null,
        JSON.stringify(newGatepass),
        b.third_party_transport || null,
        b.driver_name || null,
        b.driver_contact || null,
        b.driver_nic || null,
        b.driver_pickup_location || null,
        b.truck_number || null,
      ],
    );

    await client.query("COMMIT");

    if (emailTargets.length) {
      try {
        const values = [];
        const placeholders = emailTargets
          .map((t, idx) => {
            const base = idx * 7;
            values.push(
              orderId,
              t.id,
              t.type,
              t.email,
              t.name || null,
              "order_created",
              t.trackingId || null,
            );
            return `($${base + 1},$${base + 2},$${base + 3},$${base + 4},$${base + 5},$${base + 6},$${base + 7})`;
          })
          .join(", ");
        await pool.query(
          `INSERT INTO email_queue (order_id, recipient_id, recipient_type, recipient_email, recipient_name, email_type, tracking_id)
           VALUES ${placeholders}`,
          values,
        );
      } catch (queueErr) {
        console.error(
          "[createOrder] Failed to enqueue receiver emails:",
          queueErr.message,
        );
      }
    }

    res.status(201).json({
      success: true,
      order: newOrder,
      tracking: trackingData,
      attachments: newAttachments,
      gatepass: newGatepass,
    });
  } catch (error) {
    console.error("Error processing order:", error);
    if (client) await client.query("ROLLBACK");
    return res.status(500).json({
      error: "Internal server error",
      details: error.message,
      stack: process.env.NODE_ENV === "development" ? error.stack : undefined,
    });
  } finally {
    if (client) client.release();
  }
}

export async function updateOrder(req, res) {
  let client;
  try {
    client = await pool.connect();
    await client.query("BEGIN");

    const { id } = req.params;
    const updates = req.body || {};
    const files = req.files || {};
    const usedTrackingIds = new Set();

    let hasAnyChange = false;
    let hasAttachmentChange = false;
    let hasGatepassChange = false;

    const currentOrderRes = await client.query(
      "SELECT * FROM orders WHERE id = $1",
      [id],
    );
    if (currentOrderRes.rowCount === 0) {
      await client.query("ROLLBACK");
      return res.status(404).json({ error: "Order not found" });
    }
    const currentOrder = currentOrderRes.rows[0];

    const currentSenderRes = await client.query(
      "SELECT * FROM senders WHERE order_id = $1",
      [id],
    );
    const currentSender = currentSenderRes.rows[0] || {};

    const currentTransportRes = await client.query(
      "SELECT * FROM transport_details WHERE order_id = $1",
      [id],
    );
    const currentTransport = currentTransportRes.rows[0] || {};

    let incomingReceivers = [];
    const panel2Key =
      updates.sender_type === "sender" ? "receivers" : "senders";
    if (updates[panel2Key]) {
      try {
        incomingReceivers = JSON.parse(updates[panel2Key]);
      } catch (e) {
        console.warn("[updateOrder] Failed to parse receivers/senders:", e);
      }
    }

    let incomingOrderItems = [];
    if (updates.order_items) {
      try {
        incomingOrderItems = JSON.parse(updates.order_items);
      } catch (e) {
        console.warn("[updateOrder] Failed to parse order_items:", e);
      }
    }

    let incomingDropOffs = [];
    if (updates.drop_off_details) {
      try {
        incomingDropOffs = JSON.parse(updates.drop_off_details);
      } catch (e) {
        console.warn("[updateOrder] Failed to parse drop_off_details:", e);
      }
    }

    let currentAttachments = currentOrder.attachments || [];
    if (typeof currentAttachments === "string") {
      currentAttachments = JSON.parse(currentAttachments) || [];
    }

    let newAttachments = currentAttachments;

    if (updates.attachments_existing) {
      newAttachments = JSON.parse(updates.attachments_existing) || [];
      hasAttachmentChange = true;
    }

    if (files.attachments?.length > 0) {
      const uploaded = files.attachments.map((file) => ({
        url: file.path || file.secure_url || file.location || "",
        public_id: file.filename || file.public_id || "",
        originalname: file.originalname || "",
        mimetype: file.mimetype || "",
        size: file.size || 0,
        uploadedAt: new Date().toISOString(),
      }));
      newAttachments = [...newAttachments, ...uploaded];
      hasAttachmentChange = true;
    }

    const attachmentsJson = JSON.stringify(newAttachments);
    if (hasAttachmentChange) hasAnyChange = true;

    let currentGatepass = currentTransport.gatepass || [];
    if (typeof currentGatepass === "string") {
      currentGatepass = JSON.parse(currentGatepass) || [];
    }

    let newGatepass = currentGatepass;

    if (updates.gatepass_existing) {
      newGatepass = JSON.parse(updates.gatepass_existing) || [];
      hasGatepassChange = true;
    }

    if (files.gatepass?.length > 0) {
      const uploaded = files.gatepass.map((file) => ({
        url: file.path || file.secure_url || file.location || "",
        public_id: file.filename || file.public_id || "",
        originalname: file.originalname || "",
        mimetype: file.mimetype || "",
        size: file.size || 0,
        uploadedAt: new Date().toISOString(),
      }));
      newGatepass = [...newGatepass, ...uploaded];
      hasGatepassChange = true;
    }

    const gatepassJson = JSON.stringify(newGatepass);
    if (hasGatepassChange) hasAnyChange = true;

    const receiverIdMap = {};

    const existingReceiversRes = await client.query(
      `SELECT id, eta::text AS eta, etd::text AS etd
     FROM receivers WHERE order_id = $1 ORDER BY id`,
      [id],
    );
    const existingReceiverIds = existingReceiversRes.rows.map((r) => r.id);
    const prevReceiverDates = {};
    existingReceiversRes.rows.forEach((r) => {
      prevReceiverDates[r.id] = {
        eta: String(r.eta || "").slice(0, 10),
        etd: String(r.etd || "").slice(0, 10),
      };
    });

    for (let i = 0; i < incomingReceivers.length; i++) {
      const rec = incomingReceivers[i];

      const name = rec.receiver_name || rec.sender_name || "";
      const contact = rec.receiver_contact || rec.sender_contact || "";
      const address = rec.receiver_address || rec.sender_address || "";
      const email = rec.receiver_email || rec.sender_email || "";
      const marks = rec.receiver_marks_and_number || rec.marks_and_number || "";
      const eta = rec.eta ? normalizeDate(rec.eta) : null;
      const etd = rec.etd ? normalizeDate(rec.etd) : null;
      const status = rec.status || "Created";
      const remarks = rec.remarks || "";
      const fullPartial = rec.full_partial || "Full";
      const qtyDelivered = rec.qty_delivered || null;
      const shippingLine = rec.shipping_line || "";

      const receiverRef = rec.receiver_ref || rec.sender_ref || "";

      let containersJson = "[]";
      if (rec.containers) containersJson = JSON.stringify(rec.containers);

      const existingId = rec.id || null;
      let receiverId;

      if (existingId) {
        await client.query(
          `UPDATE receivers SET 
          receiver_name = $2, receiver_contact = $3, receiver_address = $4,
          receiver_email = $5, receiver_marks_and_number = $6,
          eta = $7, etd = $8, status = $9, remarks = $10,
          full_partial = $11, qty_delivered = $12, shipping_line = $13,
          containers = $14,
          receiver_ref = COALESCE(NULLIF($15, ''), receiver_ref),
          updated_at = NOW()
        WHERE id = $1`,
          [
            existingId,
            name,
            contact,
            address,
            email,
            marks,
            eta,
            etd,
            status,
            remarks,
            fullPartial,
            qtyDelivered,
            shippingLine,
            containersJson,
            receiverRef,
          ],
        );

        if (receiverRef) {
          await client.query(
            `UPDATE order_tracking
          SET receiver_ref = $1
        WHERE receiver_id = $2 AND receiver_ref IS DISTINCT FROM $1`,
            [receiverRef, existingId],
          );
        }
        receiverId = existingId;
      } else {
        const receiverTrackingId = await generateReceiverTrackingId(
          client,
          usedTrackingIds,
        );
        const insertRes = await client.query(
          `INSERT INTO receivers (order_id, receiver_name, receiver_contact, receiver_address, 
      receiver_email, receiver_marks_and_number, eta, etd, status, remarks, 
      full_partial, qty_delivered, shipping_line, containers, tracking_id, receiver_ref, created_at, updated_at)
     VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,NOW(),NOW()) RETURNING id`,
          [
            id,
            name,
            contact,
            address,
            email,
            marks,
            eta,
            etd,
            status,
            remarks,
            fullPartial,
            qtyDelivered,
            shippingLine,
            containersJson,
            receiverTrackingId,
            receiverRef,
          ],
        );
        receiverId = insertRes.rows[0].id;
      }

      receiverIdMap[String(i)] = receiverId;

      const itemsForThisReceiver = incomingOrderItems.filter(
        (item) =>
          String(item.receiver_index ?? item.receiverIndex) === String(i),
      );

      const prevDates = prevReceiverDates[receiverId] || { eta: "", etd: "" };
      const etaChanged = !!eta && String(eta).slice(0, 10) !== prevDates.eta;
      const etdChanged = !!etd && String(etd).slice(0, 10) !== prevDates.etd;

      for (const item of itemsForThisReceiver) {
        const containerDetailsJson = item.container_details
          ? JSON.stringify(item.container_details)
          : "[]";

        const existingItemId = item.existing_id || null;
        let itemRef =
          item.item_ref ||
          `ITEM-${Date.now()}-${Math.random().toString(36).slice(2, 8)}`;
        let handled = false;

        if (existingItemId) {
          const upd = await client.query(
            `UPDATE order_items SET
         receiver_id      = $3,
         total_number     = COALESCE($4, total_number),
         weight           = COALESCE($5, weight),
         total_weight     = COALESCE($6, total_weight),
         category         = COALESCE($7, category),
         subcategory      = COALESCE($8, subcategory),
         type             = COALESCE($9, type),
         pickup_location  = COALESCE($10, pickup_location),
         delivery_address = COALESCE($11, delivery_address),
         shipping_line    = COALESCE($12, shipping_line),
         updated_at       = NOW()
       WHERE id = $1 AND order_id = $2
       RETURNING item_ref`,
            [
              existingItemId,
              id,
              receiverId,
              item.total_number || null,
              item.weight || null,
              item.total_weight || null,
              item.category || null,
              item.subcategory || null,
              item.type || null,
              item.pickup_location || null,
              item.delivery_address || null,
              item.shipping_line || null,
            ],
          );
          if (upd.rowCount > 0) {
            itemRef = upd.rows[0].item_ref || itemRef;
            handled = true;
          }
        }

        if (!handled) {
          await client.query(
            `INSERT INTO order_items (order_id, receiver_id, total_number, weight, total_weight,
        container_details, category, subcategory, type, pickup_location, 
        delivery_address, shipping_line, item_ref, created_at, updated_at)
       VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,NOW(),NOW())`,
            [
              id,
              receiverId,
              item.total_number || null,
              item.weight || null,
              item.total_weight || null,
              containerDetailsJson,
              item.category || null,
              item.subcategory || null,
              item.type || null,
              item.pickup_location || null,
              item.delivery_address || null,
              item.shipping_line || null,
              itemRef,
            ],
          );
        }

        if (handled && (etaChanged || etdChanged)) {
          await client.query(
            `UPDATE order_tracking
          SET eta = CASE WHEN $3::boolean THEN $4::date ELSE eta END,
              etd = CASE WHEN $5::boolean THEN $6::date ELSE etd END
        WHERE id = (
          SELECT id FROM order_tracking
           WHERE order_id = $1 AND item_ref = $2
           ORDER BY created_time DESC
           LIMIT 1
        )`,
            [id, itemRef, etaChanged, eta, etdChanged, etd],
          );
        }
      }
    }

    {
      const senderName =
        updates.sender_name ?? currentSender.sender_name ?? null;
      const senderContact =
        updates.sender_contact ?? currentSender.sender_contact ?? null;
      const senderAddress =
        updates.sender_address ?? currentSender.sender_address ?? null;
      const senderEmail =
        updates.sender_email ?? currentSender.sender_email ?? null;
      const senderRef = updates.sender_ref ?? currentSender.sender_ref ?? null;
      const senderRemarks =
        updates.sender_remarks ?? currentSender.sender_remarks ?? null;
      const selectedSenderOwner =
        updates.selected_sender_owner ??
        currentSender.selected_sender_owner ??
        "individual";
      const senderType =
        updates.sender_type_owner ?? currentSender.sender_type ?? "individual";

      const senderFieldsPresent = [
        "sender_name",
        "sender_contact",
        "sender_address",
        "sender_email",
        "sender_ref",
        "sender_remarks",
        "selected_sender_owner",
      ].some((k) => updates[k] !== undefined);

      if (senderFieldsPresent || currentSenderRes.rowCount > 0) {
        if (currentSenderRes.rowCount > 0) {
          await client.query(
            `UPDATE senders SET
               sender_name = $2, sender_contact = $3, sender_address = $4,
               sender_email = $5, sender_ref = $6, sender_remarks = $7,
               selected_sender_owner = $8
             WHERE id = $1`,
            [
              currentSender.id,
              senderName,
              senderContact,
              senderAddress,
              senderEmail,
              senderRef,
              senderRemarks,
              selectedSenderOwner,
            ],
          );
        } else {
          await client.query(
            `INSERT INTO senders (
               order_id, sender_name, sender_contact, sender_address,
               sender_email, sender_ref, sender_remarks, selected_sender_owner
             ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8)`,
            [
              id,
              senderName,
              senderContact,
              senderAddress,
              senderEmail,
              senderRef,
              senderRemarks,
              selectedSenderOwner,
            ],
          );
        }
        hasAnyChange = true;
      }
    }

    if (incomingDropOffs.length > 0) {
      hasAnyChange = true;

      await client.query(`DELETE FROM drop_off_details WHERE order_id = $1`, [
        id,
      ]);

      for (const drop of incomingDropOffs) {
        const idx = String(drop.receiver_index ?? drop.receiverIndex);
        const realReceiverId = receiverIdMap[idx];

        if (!realReceiverId) {
          console.warn(`[DropOff] Skipping - no receiver for index ${idx}`);
          continue;
        }

        const dropDate =
          drop.drop_date || drop.dropDate
            ? normalizeDate(drop.drop_date || drop.dropDate)
            : null;

        await client.query(
          `INSERT INTO drop_off_details (
            order_id, receiver_id, drop_method, dropoff_name,
            drop_off_cnic, drop_off_mobile, plate_no, drop_date,
            created_at, updated_at
          ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,NOW(),NOW())`,
          [
            id,
            realReceiverId,
            drop.drop_method || null,
            drop.dropoff_name || null,
            drop.drop_off_cnic || null,
            drop.drop_off_mobile || null,
            drop.plate_no || null,
            dropDate,
          ],
        );
      }
    }

    const transportUpdateQuery = `
      INSERT INTO transport_details (order_id, transport_type, collection_scope, 
        collection_method, third_party_transport, driver_name, driver_contact, 
        driver_nic, driver_pickup_location, truck_number, client_receiver_name, 
        client_receiver_id, client_receiver_mobile, delivery_date, gatepass,
        created_at, updated_at)
      VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, NOW(), NOW())
      ON CONFLICT (order_id) DO UPDATE SET
        transport_type = EXCLUDED.transport_type,
        collection_scope = EXCLUDED.collection_scope,
        collection_method = EXCLUDED.collection_method,
        third_party_transport = EXCLUDED.third_party_transport,
        driver_name = EXCLUDED.driver_name,
        driver_contact = EXCLUDED.driver_contact,
        driver_nic = EXCLUDED.driver_nic,
        driver_pickup_location = EXCLUDED.driver_pickup_location,
        truck_number = EXCLUDED.truck_number,
        client_receiver_name = EXCLUDED.client_receiver_name,
        client_receiver_id = EXCLUDED.client_receiver_id,
        client_receiver_mobile = EXCLUDED.client_receiver_mobile,
        delivery_date = EXCLUDED.delivery_date,
        gatepass = EXCLUDED.gatepass,
        updated_at = NOW()
    `;

    await client.query(transportUpdateQuery, [
      id,
      updates.transport_type || currentTransport.transport_type || null,
      updates.collection_scope ||
        currentTransport.collection_scope ||
        "Partial",
      updates.collection_method || currentTransport.collection_method || null,
      updates.third_party_transport ||
        currentTransport.third_party_transport ||
        null,
      updates.driver_name || currentTransport.driver_name || null,
      updates.driver_contact || currentTransport.driver_contact || null,
      updates.driver_nic || currentTransport.driver_nic || null,
      updates.driver_pickup_location ||
        currentTransport.driver_pickup_location ||
        null,
      updates.truck_number || currentTransport.truck_number || null,
      updates.client_receiver_name ||
        currentTransport.client_receiver_name ||
        null,
      updates.client_receiver_id || currentTransport.client_receiver_id || null,
      updates.client_receiver_mobile ||
        currentTransport.client_receiver_mobile ||
        null,
      updates.delivery_date
        ? normalizeDate(updates.delivery_date)
        : currentTransport.delivery_date,
      gatepassJson,
    ]);

    hasAnyChange = true;

    const updatedFields = {
      booking_ref: updates.booking_ref ?? currentOrder.booking_ref,
      status: updates.status ?? currentOrder.status,
      rgl_booking_number:
        updates.rgl_booking_number ?? currentOrder.rgl_booking_number,
      place_of_loading:
        updates.place_of_loading ?? currentOrder.place_of_loading,
      point_of_origin: updates.point_of_origin ?? currentOrder.point_of_origin,
      final_destination:
        updates.final_destination ?? currentOrder.final_destination,
      place_of_delivery:
        updates.place_of_delivery ?? currentOrder.place_of_delivery,
      order_remarks: updates.order_remarks ?? currentOrder.order_remarks,
      eta: updates.eta ? normalizeDate(updates.eta) : currentOrder.eta,
      etd: updates.etd ? normalizeDate(updates.etd) : currentOrder.etd,
      attachments: attachmentsJson,
    };

    const ordersSet = [];
    const ordersValues = [];
    let paramIndex = 1;

    Object.entries(updatedFields).forEach(([key, val]) => {
      if (val !== undefined && val !== null) {
        ordersSet.push(`${key} = $${paramIndex}`);
        ordersValues.push(val);
        paramIndex++;
      }
    });

    if (ordersSet.length > 0 || hasAnyChange) {
      ordersSet.push("updated_at = NOW()");
      ordersValues.push(id);

      await client.query(
        `UPDATE orders SET ${ordersSet.join(", ")} WHERE id = $${paramIndex} RETURNING *`,
        ordersValues,
      );
    }

    await client.query("COMMIT");

    const updatedOrder = await client.query(
      "SELECT * FROM orders WHERE id = $1",
      [id],
    );
    const updatedSender = await client.query(
      "SELECT * FROM senders WHERE order_id = $1",
      [id],
    );
    const updatedReceivers = await client.query(
      `SELECT *, receiver_marks_and_number AS "marksAndNumber"
       FROM receivers WHERE order_id = $1 ORDER BY id`,
      [id],
    );

    res.status(200).json({
      message: "Order updated successfully",
      order: updatedOrder.rows[0],
      sender: updatedSender.rows[0] || null,
      receivers: updatedReceivers.rows.map((r) => ({
        ...r,
        eta: r.eta ? String(r.eta).split("T")[0] : "",
        etd: r.etd ? String(r.etd).split("T")[0] : "",
      })),
    });
  } catch (error) {
    console.error("Error updating order:", error);
    if (client) await client.query("ROLLBACK");
    return res.status(500).json({
      error: "Failed to update order",
      message: error.message,
      detail: error.detail || null,
    });
  } finally {
    if (client) client.release();
  }
}

// Shared by the orders list and the export, so an export always matches
// exactly what the table shows for the same filters.
const isTrue = (v) => v === true || v === "true";

function buildOrdersWhere(filters = {}) {
  const { search, status, partial, noTracking, multipleContainers } = filters;

  const params = [];
  const where = [];

  if (typeof search === "string" && search.trim()) {
    params.push(`%${search.trim()}%`);

    where.push(`
        (
          o.booking_ref ILIKE $${params.length}
          OR o.tracking_id ILIKE $${params.length}
          OR o.rgl_booking_number ILIKE $${params.length}
          OR s.sender_name ILIKE $${params.length}
          OR EXISTS (
            SELECT 1
            FROM receivers r
            WHERE r.order_id = o.id
            AND r.receiver_name ILIKE $${params.length}
          )
        )
      `);
  }

  if (typeof status === "string" && status.trim()) {
    params.push(status.trim());

    where.push(`
        (
          SELECT oi.status
          FROM order_items oi
          JOIN receivers r ON r.id = oi.receiver_id
          LEFT JOIN statuses st
            ON st.order_status = oi.status AND st.status = true
          WHERE r.order_id = o.id
          ORDER BY COALESCE(st.sorting_number, -1) ASC, r.id DESC, oi.id DESC
          LIMIT 1
        ) = $${params.length}
      `);
  }

  if (isTrue(partial)) {
    where.push(`
        EXISTS (
          SELECT 1
          FROM receivers rp
          JOIN order_items oip ON oip.receiver_id = rp.id
          WHERE rp.order_id = o.id
          HAVING COALESCE(SUM(oip.delivered_qty), 0) > 0
             AND COALESCE(SUM(oip.delivered_qty), 0) < COALESCE(SUM(oip.total_number), 0)
        )
      `);
  }

  if (isTrue(noTracking)) {
    where.push(`(o.tracking_id IS NULL OR TRIM(o.tracking_id) = '')`);
  }

  if (isTrue(multipleContainers)) {
    // active assignments only (latest history row per item/container/consignment)
    where.push(`
        EXISTS (
          SELECT 1
          FROM (
            SELECT DISTINCT ON (h.detail_id, h.cid)
                   h.cid, h.action_type
              FROM container_assignment_history h
             WHERE h.order_id = o.id
             ORDER BY h.detail_id, h.cid, h.id DESC
          ) a
          WHERE a.action_type = 'ASSIGN'
          HAVING COUNT(DISTINCT a.cid) > 1
        )
      `);
  }

  const whereClause = where.length > 0 ? `WHERE ${where.join(" AND ")}` : "";
  return { params, whereClause };
}

export const getOrders = async (req, res) => {
  const client = await pool.connect();

  try {
    const page = Math.max(1, Number(req.query.page) || 1);
    const limit = Math.min(100, Math.max(1, Number(req.query.limit) || 10));
    const offset = (page - 1) * limit;

    const { params, whereClause } = buildOrdersWhere(req.query);

    const query = `
      SELECT
        o.id,
        o.tracking_id,
        o.booking_ref,
        o.rgl_booking_number,
        o.status,
        o.place_of_loading,
        o.place_of_delivery,
        o.created_at,
        o.qty_delivered AS order_qty_delivered,
        COALESCE(cc.container_count, 0) AS container_count,

        s.sender_name,

        COALESCE(receiver_data.receivers, '[]'::jsonb) AS receivers,

        COALESCE(order_totals.total_items, 0) AS total_items,
        COALESCE(order_totals.total_weight, 0) AS total_weight

      FROM orders o

      LEFT JOIN senders s
        ON s.order_id = o.id

      LEFT JOIN LATERAL (
        SELECT
          jsonb_agg(
            jsonb_build_object(
              'id', r.id,
              'receiverName', r.receiver_name,
              'status', r.status,
              'eta', TO_CHAR(r.eta, 'YYYY-MM-DD'),

              'shippingdetails',
              COALESCE(
                (
                  SELECT jsonb_agg(
                    jsonb_build_object(
                      'id', oi.id,
                      'category', oi.category,
                      'subcategory', oi.subcategory,
                      'type', oi.type,
                      'weight', COALESCE(oi.weight,0),
                      'totalNumber', COALESCE(oi.total_number,0),
                      'itemRef', oi.item_ref,
                      'status', oi.status,

                      'deliveredQty', COALESCE(oi.delivered_qty, 0)::int,
                      'remainingQty', COALESCE(oi.remaining_qty, oi.total_number, 0)::int,

                      'trackingEta', COALESCE(TO_CHAR(ct.eta, 'YYYY-MM-DD'), TO_CHAR(ot.eta, 'YYYY-MM-DD')),
                      'trackingStatus', COALESCE(ct.status, ot.status),
                      'isDelayed', COALESCE(em.is_delayed, false),

                      'containerDetails',
                      COALESCE(
                        (
                          SELECT jsonb_agg(
                            jsonb_build_object(
                              'container',
                              jsonb_build_object(
                                'cid', cm.cid,
                                'container_number', cm.container_number
                              ),

                              'status', cah.status,
                              'eta',
                              (
                                SELECT TO_CHAR(t.eta, 'YYYY-MM-DD')
                                FROM order_tracking t
                                WHERE t.order_id = o.id
                                  AND t.item_ref = oi.item_ref
                                  AND (t.container_id = cm.cid OR t.container_id IS NULL)
                                  AND t.eta IS NOT NULL
                                ORDER BY (t.container_id IS NOT NULL) DESC,
                                         t.created_time DESC, t.id DESC
                                LIMIT 1
                              ),
                              'item_status',
                              (
                                SELECT t.status
                                FROM order_tracking t
                                WHERE t.order_id = o.id
                                  AND t.item_ref = oi.item_ref
                                  AND (t.container_id = cm.cid OR t.container_id IS NULL)
                                ORDER BY (t.container_id IS NOT NULL) DESC,
                                         t.created_time DESC, t.id DESC
                                LIMIT 1
                              ),
                              'assign_total_box',
                              COALESCE(asg.assigned_qty, 0)::text,

                              'assign_weight',
                              COALESCE(asg.assigned_weight_kg, 0)::text,

                              'remaining_items',
                              COALESCE((COALESCE(oi.total_number,0) - COALESCE(oi.assigned_boxes,0))::text, '0'),

                              'total_number',
                              COALESCE(oi.total_number::int, 0)
                            )
                          )
                          FROM receivers r2
                          CROSS JOIN LATERAL jsonb_array_elements_text(
                            COALESCE(r2.containers, '[]'::jsonb)
                          ) AS container_num

                          JOIN container_master cm
                            ON cm.container_number = container_num

                          LEFT JOIN LATERAL (
                          SELECT cah.status
                            FROM container_assignment_history cah
                            WHERE cah.order_id = o.id
                              AND cah.cid = cm.cid
                              AND cah.detail_id = oi.id
                            ORDER BY cah.created_at DESC, cah.id DESC
                            LIMIT 1
                          ) cah ON true
                          LEFT JOIN LATERAL (
                            SELECT
                              COALESCE(SUM(x.assigned_qty), 0) AS assigned_qty,
                              COALESCE(SUM(x.assigned_weight_kg), 0) AS assigned_weight_kg
                            FROM (
                              SELECT DISTINCT ON (h.cid)
                                h.assigned_qty, h.assigned_weight_kg, h.action_type
                              FROM container_assignment_history h
                              WHERE h.order_id = o.id
                                AND h.cid = cm.cid
                                AND h.detail_id = oi.id
                              ORDER BY h.cid, h.id DESC
                            ) x
                            WHERE x.action_type = 'ASSIGN'
                          ) asg ON true
                          WHERE r2.id = oi.receiver_id
                          AND COALESCE(asg.assigned_qty, 0) > 0
                        ),
                        '[]'::jsonb
                      )
                    )
                    ORDER BY oi.id
                  )
                  FROM order_items oi
                  LEFT JOIN eta_monitor em ON em.order_item_id = oi.id
                  LEFT JOIN LATERAL (
                  SELECT ot.eta, ot.status
                  FROM (
                    SELECT
                      ot_inner.*,
                      ROW_NUMBER() OVER (
                        PARTITION BY ot_inner.receiver_id, ot_inner.item_ref
                        ORDER BY ot_inner.id DESC
                      ) AS rn
                    FROM order_tracking ot_inner
                    WHERE ot_inner.receiver_id = r.id
                      AND ot_inner.item_ref = oi.item_ref
                  ) ot
                  WHERE ot.rn = (
                    SELECT COUNT(*)
                    FROM order_items oi2
                    WHERE oi2.receiver_id = oi.receiver_id
                      AND oi2.item_ref = oi.item_ref
                      AND oi2.id <= oi.id
                  )
                ) ot ON true
                  -- Partial shipments: the ETA/status shown for the item must come
                  -- from the SAME container slot that owns the item's displayed
                  -- (least advanced) status, not from whichever container was
                  -- updated last.
                  LEFT JOIN LATERAL (
                    SELECT x.eta, x.status
                      FROM (
                        SELECT DISTINCT ON (t.container_id)
                               t.container_id, t.eta, t.status
                          FROM order_tracking t
                         WHERE t.receiver_id = r.id
                           AND t.item_ref = oi.item_ref
                           AND t.container_id IS NOT NULL
                           AND EXISTS (
                             SELECT 1
                               FROM (
                                 SELECT DISTINCT ON (h.cid)
                                        h.cid, h.action_type
                                   FROM container_assignment_history h
                                  WHERE h.detail_id = oi.id
                                  ORDER BY h.cid, h.id DESC
                               ) a
                              WHERE a.cid = t.container_id
                                AND a.action_type = 'ASSIGN'
                           )
                         ORDER BY t.container_id, t.id DESC
                      ) x
                      LEFT JOIN statuses st
                        ON st.order_status = x.status AND st.status = true
                     ORDER BY (x.status IS NOT DISTINCT FROM oi.status) DESC,
                              st.sorting_number ASC NULLS LAST,
                              x.eta ASC NULLS LAST
                     LIMIT 1
                  ) ct ON true
                  WHERE oi.receiver_id = r.id
                ),
                '[]'::jsonb
              ),

              'collections',
                COALESCE(
                  (
                    SELECT json_agg(
                      json_build_object(
                        'id', oc.id,
                        'collectionMethod', oc.collection_method,
                        'collectionScope', oc.collection_scope,
                        'deliveryDate', oc.delivery_date,
                        'items', COALESCE(
                          (SELECT json_agg(json_build_object(
                            'orderItemId', oci.order_item_id,
                            'itemRef', oci.item_ref,
                            'qtyDelivered', oci.qty_delivered
                          ))
                          FROM order_collection_items oci WHERE oci.collection_id = oc.id),
                          '[]'::json
                        )
                      ) ORDER BY oc.id DESC
                    )
                    FROM order_collections oc
                    WHERE oc.receiver_id = r.id
                  ),
                  '[]'::json
                )
            )
            ORDER BY r.id
          ) AS receivers

        FROM receivers r

        WHERE r.order_id = o.id

      ) receiver_data ON true

      LEFT JOIN LATERAL (
        SELECT
          COALESCE(SUM(oi.total_number),0) AS total_items,
          COALESCE(SUM(oi.weight),0) AS total_weight
        FROM receivers r
        JOIN order_items oi ON oi.receiver_id = r.id
        WHERE r.order_id = o.id
      ) order_totals ON true

      LEFT JOIN LATERAL (
        SELECT COUNT(DISTINCT a.cid)::int AS container_count
        FROM (
          SELECT DISTINCT ON (h.detail_id, h.cid)
                 h.cid, h.action_type
            FROM container_assignment_history h
           WHERE h.order_id = o.id
           ORDER BY h.detail_id, h.cid, h.id DESC
        ) a
        WHERE a.action_type = 'ASSIGN'
      ) cc ON true

      ${whereClause}

      ORDER BY o.created_at DESC

      LIMIT $${params.length + 1}
      OFFSET $${params.length + 2}
    `;

    const countQuery = `
      SELECT COUNT(*) AS total
      FROM orders o
      LEFT JOIN senders s
        ON s.order_id = o.id
      ${whereClause}
    `;

    const [orders, count] = await Promise.all([
      client.query(query, [...params, limit, offset]),
      client.query(countQuery, params),
    ]);

    const total = Number(count.rows[0].total);

    return res.status(200).json({
      success: true,
      data: orders.rows,
      pagination: {
        page,
        limit,
        total,
        totalPages: Math.ceil(total / limit),
      },
    });
  } catch (err) {
    console.error(err);
    return res.status(500).json({
      success: false,
      message: "Failed to fetch orders",
    });
  } finally {
    client.release();
  }
};

const EXPORT_MAX_ORDERS = 20000;

const KYC_JOIN = (refCol, alias) => `
  LEFT JOIN LATERAL (
    SELECT kf.status, kf.name, kf.email, kf.phone, kf.address
    FROM kyc_form kf
    WHERE kf.customer_ref = ${refCol} AND kf.status = 'approved'
    ORDER BY kf.created_at DESC
    LIMIT 1
  ) ${alias} ON TRUE`;

const partyField = (kycApproved, kycVal, custVal, rawVal) =>
  kycApproved ? kycVal || "" : custVal || rawVal || "";

export async function exportOrders(req, res) {
  try {
    const body = req.body || {};

    let orderIds;
    const requested = Array.isArray(body.ids)
      ? [...new Set(body.ids.map(Number))].filter(
          (n) => Number.isInteger(n) && n > 0,
        )
      : [];

    if (requested.length > 0) {
      const { rows } = await pool.query(
        `SELECT o.id FROM orders o
          WHERE o.id = ANY($1::int[])
          ORDER BY o.created_at ASC, o.id ASC`,
        [requested],
      );
      orderIds = rows.map((r) => r.id);
    } else {
      const { params, whereClause } = buildOrdersWhere(body.filters || {});
      const { rows } = await pool.query(
        `SELECT DISTINCT o.id, o.created_at
           FROM orders o
           LEFT JOIN senders s ON s.order_id = o.id
           ${whereClause}
          ORDER BY o.created_at ASC, o.id ASC`,
        params,
      );
      orderIds = rows.map((r) => r.id);
    }

    if (orderIds.length === 0) {
      return res.json({
        success: true,
        total: 0,
        orders: [],
        items: [],
        assignments: [],
      });
    }
    if (orderIds.length > EXPORT_MAX_ORDERS) {
      return res.status(400).json({
        success: false,
        message: `Too many orders to export at once (${orderIds.length}). Narrow the filters (max ${EXPORT_MAX_ORDERS}).`,
      });
    }

    const [ordersQ, itemsQ, receiversQ, assignQ] = await Promise.all([
      pool.query(
        `
        SELECT
          o.id, o.tracking_id, o.booking_ref, o.rgl_booking_number, o.status, o.created_at,
          o.created_by, o.place_of_loading, o.place_of_delivery, o.final_destination,
          s.sender_name, s.sender_type, s.sender_contact, s.sender_email,
          s.sender_address, s.sender_ref,
          kyc.status  AS kyc_status,  kyc.name  AS kyc_name,
          kyc.email   AS kyc_email,   kyc.phone AS kyc_phone,
          kyc.address AS kyc_address,
          cust.contact_name  AS cust_name,  cust.email   AS cust_email,
          cust.phone_number  AS cust_phone, cust.address AS cust_address,
          t.transport_type, t.truck_number, t.driver_name, t.driver_contact,
          dro.plate_no AS dro_plate_no, dro.dropoff_name AS dro_name,
          dro.drop_off_mobile AS dro_mobile
        FROM orders o
        LEFT JOIN senders s ON s.order_id = o.id
        LEFT JOIN transport_details t ON t.order_id = o.id
        ${KYC_JOIN("s.sender_ref", "kyc")}
        LEFT JOIN customers cust ON cust.zoho_id = s.sender_ref
        LEFT JOIN LATERAL (
          SELECT d.plate_no, d.dropoff_name, d.drop_off_mobile
          FROM drop_off_details d
          WHERE d.order_id = o.id
          ORDER BY d.receiver_id, d.id
          LIMIT 1
        ) dro ON TRUE
        WHERE o.id = ANY($1::int[])
        `,
        [orderIds],
      ),

      pool.query(
        `
        SELECT
          oi.id AS item_id, oi.order_id, oi.receiver_id, oi.item_ref,
          oi.tracking_id AS item_tracking_id, r.tracking_id AS receiver_tracking_id,
          oi.category, oi.subcategory, oi.type,
          COALESCE(oi.total_number, 0)::int      AS total_number,
          COALESCE(oi.weight, 0)::numeric        AS weight,
          COALESCE(oi.total_weight, 0)::numeric  AS total_weight,
          COALESCE(NULLIF(oi.status, ''), oi.consignment_status, '') AS status,
          TO_CHAR(ot.eta, 'YYYY-MM-DD') AS eta,
          TO_CHAR(ot.etd, 'YYYY-MM-DD') AS etd,
          COALESCE(oi.shipping_line, '')         AS shipping_line,
          COALESCE(oi.delivered_qty, 0)::int     AS delivered_qty,
          COALESCE(oi.remaining_qty, oi.total_number, 0)::int AS remaining_qty,
          r.receiver_name, r.receiver_contact, r.receiver_email, r.receiver_address,
          r.status AS receiver_status,
          TO_CHAR(r.eta, 'YYYY-MM-DD') AS receiver_eta,
          rkyc.status AS rkyc_status, rkyc.name AS rkyc_name,
          rkyc.email AS rkyc_email, rkyc.phone AS rkyc_phone,
          rkyc.address AS rkyc_address,
          rcust.contact_name AS rcust_name, rcust.email AS rcust_email,
          rcust.phone_number AS rcust_phone, rcust.address AS rcust_address
        FROM order_items oi
        JOIN receivers r ON r.id = oi.receiver_id
        ${KYC_JOIN("r.receiver_ref", "rkyc")}
        LEFT JOIN customers rcust ON rcust.zoho_id = r.receiver_ref
        LEFT JOIN LATERAL (
          SELECT t.eta, t.etd
          FROM order_tracking t
          WHERE t.receiver_id = r.id AND t.item_ref = oi.item_ref
          ORDER BY t.created_time DESC
          LIMIT 1
        ) ot ON TRUE
        WHERE oi.order_id = ANY($1::int[])
        ORDER BY oi.order_id, r.id, oi.id
        `,
        [orderIds],
      ),

      pool.query(
        `SELECT order_id, COUNT(*)::int AS cnt
           FROM receivers
          WHERE order_id = ANY($1::int[])
          GROUP BY order_id`,
        [orderIds],
      ),

      pool.query(
        `
        SELECT
          a.order_id, a.detail_id, a.assigned_qty, a.assigned_weight_kg,
          a.status, a.created_at,
          COALESCE(cm.container_number, a.container_number, '') AS container_number,
          c.consignment_number, v.name AS vessel, c.voyage,
          COALESCE(NULLIF(TRIM(c.shipping_line_name), ''), sl.name,
                   NULLIF(TRIM(c.shipping_line::text), '')) AS shipping_line_name,
          c.seal_no, c.customs_crn, c.gross_weight
        FROM (
          SELECT DISTINCT ON (h.detail_id, h.cid) h.*,
            ${resolvedConsignmentSql("h")} AS resolved_consignment_id
          FROM container_assignment_history h
          WHERE h.order_id = ANY($1::int[])
          ORDER BY h.detail_id, h.cid, h.id DESC
        ) a
        LEFT JOIN container_master cm ON cm.cid = a.cid
        LEFT JOIN consignments c ON c.id = a.resolved_consignment_id
        LEFT JOIN vessels v ON v.id = c.vessel
        LEFT JOIN shipping_lines sl
          ON sl.id::text = COALESCE(NULLIF(TRIM(c.shipping_line_id::text), ''),
                                    NULLIF(TRIM(c.shipping_line::text), ''))
        WHERE a.action_type = 'ASSIGN'
        ORDER BY a.order_id, a.detail_id, a.id
        `,
        [orderIds],
      ),
    ]);

    const num = (v) => Number(v) || 0;

    const orderById = new Map();
    ordersQ.rows.forEach((r) => {
      if (!orderById.has(r.id)) orderById.set(r.id, r);
    });
    const receiverCount = new Map(
      receiversQ.rows.map((r) => [r.order_id, r.cnt]),
    );

    const assignByItem = new Map();
    assignQ.rows.forEach((a) => {
      if (!assignByItem.has(a.detail_id)) assignByItem.set(a.detail_id, []);
      assignByItem.get(a.detail_id).push(a);
    });

    const itemsByOrder = new Map();
    itemsQ.rows.forEach((it) => {
      if (!itemsByOrder.has(it.order_id)) itemsByOrder.set(it.order_id, []);
      itemsByOrder.get(it.order_id).push(it);
    });

    const ordersOut = [];
    const itemsOut = [];
    const assignmentsOut = [];

    for (const orderId of orderIds) {
      const o = orderById.get(orderId);
      if (!o) continue;

      const senderKyc = o.kyc_status === "approved";
      const orderItems = itemsByOrder.get(orderId) || [];

      const orderConsignments = new Set();
      const receiverIds = new Set();
      const etasWithContainers = [];
      let totalQty = 0;
      let totalWeight = 0;

      for (const it of orderItems) {
        receiverIds.add(it.receiver_id);
        const itemAssign = assignByItem.get(it.item_id) || [];
        const itemConsignments = new Set();

        const rKyc = it.rkyc_status === "approved";
        const recName = partyField(
          rKyc,
          it.rkyc_name,
          it.rcust_name,
          it.receiver_name,
        );

        itemAssign.forEach((a) => {
          if (a.consignment_number) {
            itemConsignments.add(a.consignment_number);
            orderConsignments.add(a.consignment_number);
          }
          assignmentsOut.push({
            "Order ID": orderId,
            "Order Tracking ID": o.tracking_id || "",
            "Booking Ref": o.booking_ref || "",
            "Form No": o.rgl_booking_number || "",
            "Receiver ID": it.receiver_id,
            "Receiver Tracking ID": it.receiver_tracking_id || "",
            "Receiver Name": recName,
            "Item ID": it.item_id,
            "Item Tracking ID": it.item_tracking_id || "",
            "Item Ref": it.item_ref || "",
            Category: it.category || "",
            Subcategory: it.subcategory || "",
            "Container No": a.container_number || "",
            "Container Status": a.status || "",
            "Assigned Qty": num(a.assigned_qty),
            "Assigned Weight (kg)": num(a.assigned_weight_kg),
            "Assigned At": a.created_at || null,
            "Consignment No": a.consignment_number || "",
            Vessel: a.vessel || "",
            Voyage: a.voyage || "",
            "Shipping Line": a.shipping_line_name || "",
            "Seal No": a.seal_no || "",
            "Customs CRN": a.customs_crn || "",
            "Consignment Gross Weight": a.gross_weight ?? "",
          });
        });

        const assignedQty = itemAssign.reduce(
          (sum, a) => sum + num(a.assigned_qty),
          0,
        );
        const qty = num(it.total_number);
        const weight =
          num(it.total_weight) > 0 ? num(it.total_weight) : num(it.weight);

        totalQty += qty;
        totalWeight += weight;
        if (itemAssign.length > 0 && it.receiver_eta) {
          etasWithContainers.push(it.receiver_eta);
        }

        itemsOut.push({
          "Order ID": orderId,
          "Order Tracking ID": o.tracking_id || "",
          "Booking Ref": o.booking_ref || "",
          "Form No": o.rgl_booking_number || "",
          "Receiver ID": it.receiver_id,
          "Receiver Tracking ID": it.receiver_tracking_id || "",
          "Receiver Name": recName,
          "Receiver Contact": partyField(
            rKyc,
            it.rkyc_phone,
            it.rcust_phone,
            it.receiver_contact,
          ),
          "Receiver Email": partyField(
            rKyc,
            it.rkyc_email,
            it.rcust_email,
            it.receiver_email,
          ),
          "Receiver Address": partyField(
            rKyc,
            it.rkyc_address,
            it.rcust_address,
            it.receiver_address,
          ),
          "Receiver Status": it.receiver_status || "",
          "Item ID": it.item_id,
          "Item Tracking ID": it.item_tracking_id || "",
          "Item Ref": it.item_ref || "",
          Category: it.category || "",
          Subcategory: it.subcategory || "",
          Type: it.type || "",
          "Total Qty": qty,
          "Weight (kg)": num(it.weight),
          "Total Weight (kg)": weight,
          "Item Status": it.status || "",
          ETA: it.eta || "",
          ETD: it.etd || "",
          "Shipping Line": it.shipping_line || "",
          "Delivered Qty": num(it.delivered_qty),
          "Remaining Qty": num(it.remaining_qty),
          "Unassigned Qty": Math.max(0, qty - assignedQty),
          "Containers Count": itemAssign.length,
          Consignments: [...itemConsignments].join(", "),
        });
      }

      etasWithContainers.sort();

      ordersOut.push({
        "Order ID": orderId,
        "Tracking ID": o.tracking_id || "",
        "Booking Ref": o.booking_ref || "",
        "Form No": o.rgl_booking_number || "",
        Status: o.status || "",
        "Created At": o.created_at || null,
        "Created By": o.created_by || "",
        "Place of Loading": o.place_of_loading ?? "",
        "Place of Delivery": o.place_of_delivery ?? "",
        "Final Destination": o.final_destination ?? "",
        "Sender Name": partyField(
          senderKyc,
          o.kyc_name,
          o.cust_name,
          o.sender_name,
        ),
        "Sender Type": o.sender_type || "",
        "Sender Contact": partyField(
          senderKyc,
          o.kyc_phone,
          o.cust_phone,
          o.sender_contact,
        ),
        "Sender Email": partyField(
          senderKyc,
          o.kyc_email,
          o.cust_email,
          o.sender_email,
        ),
        "Sender Address": partyField(
          senderKyc,
          o.kyc_address,
          o.cust_address,
          o.sender_address,
        ),
        "Sender Ref": o.sender_ref || "",
        "Sender KYC Approved": senderKyc ? "Yes" : "No",
        "Transport Type": o.transport_type || "",
        "Truck No": o.truck_number || o.dro_plate_no || "",
        "Driver Name": o.driver_name || o.dro_name || "",
        "Driver Contact": o.driver_contact || o.dro_mobile || "",
        ETA: etasWithContainers[0] || "",
        "Consignment No(s)": [...orderConsignments].join(", "),
        Receivers: receiverCount.get(orderId) || receiverIds.size,
        "Total Items": orderItems.length,
        "Total Qty": totalQty,
        "Total Weight (kg)": totalWeight,
      });
    }

    return res.json({
      success: true,
      total: ordersOut.length,
      orders: ordersOut,
      items: itemsOut,
      assignments: assignmentsOut,
    });
  } catch (err) {
    console.error("Error in exportOrders:", err);
    return res.status(500).json({
      success: false,
      message: "Failed to export orders",
      details: err.message,
    });
  }
}

export async function getOrdersConsignments(req, res) {
  if (!req.user) {
    return res
      .status(401)
      .json({ success: false, message: "Authentication required" });
  }

  const client = await pool.connect();

  try {
    const safePage = Math.max(1, parseInt(req.query.page || "1", 10));
    const safeLimit = Math.max(
      1,
      Math.min(100, parseInt(req.query.limit || "10", 10)),
    );
    const safeOffset = (safePage - 1) * safeLimit;

    const { status, booking_ref, container_id, consignment_id, pol, pod } =
      req.query;

    let whereClause = "WHERE 1=1";
    let params = [];

    if (booking_ref) {
      params.push(`%${booking_ref}%`);
      whereClause += ` AND o.booking_ref ILIKE $${params.length}`;
    }

    let validIds = [];
    if (container_id) {
      validIds = container_id
        .split(",")
        .map((id) => parseInt(id.trim()))
        .filter((id) => !isNaN(id));

      if (validIds.length === 0) {
        return res.json({
          success: true,
          data: [],
          pagination: {
            page: safePage,
            limit: safeLimit,
            total: 0,
            totalPages: 0,
          },
        });
      }

      params.push(validIds);
      const chContainerParam = params.length;

      if (consignment_id) {
        params.push(parseInt(consignment_id, 10));
        const cidParam = params.length;

        whereClause += ` AND EXISTS (
          SELECT 1 FROM order_items oi
          WHERE oi.order_id = o.id
            AND EXISTS (
              SELECT 1 FROM (
                SELECT DISTINCT ON (h.cid) h.cid, ${resolvedConsignmentSql("h")} AS consignment_id, h.action_type
                FROM container_assignment_history h
                WHERE h.detail_id = oi.id
                ORDER BY h.cid, h.id DESC
              ) x
              WHERE x.action_type = 'ASSIGN'
                AND x.cid = ANY($${chContainerParam}::int[])
                AND x.consignment_id = $${cidParam}
            )
        )`;
      } else {
        whereClause += ` AND EXISTS (
          SELECT 1 FROM order_items oi
          JOIN container_assignment_history cah ON cah.detail_id = oi.id
          WHERE oi.order_id = o.id
            AND cah.cid = ANY($${chContainerParam}::int[])
            AND cah.consignment_id IS NULL
        )`;

        if (pol) {
          params.push(String(pol.trim()));
          whereClause += ` AND o.place_of_loading = $${params.length}`;
        }
        if (pod) {
          params.push(String(pod.trim()));
          whereClause += ` AND o.place_of_delivery = $${params.length}`;
        }
      }
    }

    if (consignment_id && !container_id) {
      if (pol) {
        params.push(pol.trim());
        whereClause += ` AND LOWER(TRIM(o.place_of_loading)) = LOWER(TRIM($${params.length}))`;
      }
      if (pod) {
        params.push(pod.trim());
        whereClause += ` AND LOWER(TRIM(o.place_of_delivery)) = LOWER(TRIM($${params.length}))`;
      }

      params.push(parseInt(consignment_id, 10));
      const cidParam2 = params.length;

      whereClause += ` AND EXISTS (
        SELECT 1 FROM order_items oi
        WHERE oi.order_id = o.id
          AND EXISTS (
            SELECT 1 FROM (
              SELECT DISTINCT ON (h.cid) h.cid, ${resolvedConsignmentSql("h")} AS consignment_id, h.action_type
              FROM container_assignment_history h
              WHERE h.detail_id = oi.id
              ORDER BY h.cid, h.id DESC
            ) x
            WHERE x.action_type = 'ASSIGN'
              AND x.consignment_id = $${cidParam2}
          )
      )`;
    }

    const consignmentIdInt = consignment_id
      ? parseInt(consignment_id, 10)
      : null;
    const assignedRowsForDetails = assignedRowsSql(consignmentIdInt);

    const containerDetailsSub = `
      COALESCE((
        SELECT json_agg(json_build_object(
          'status', COALESCE(cs.derived_status, 'Created'),
          'container', json_build_object(
            'cid', ar.cid,
            'container_number', COALESCE(cm2.container_number, 'Unknown'),
            'size', cm2.container_size,
            'containerType', cm2.container_type
          ),
          'assign_weight', COALESCE(ar.assigned_weight_kg, 0)::text,
          'assign_total_box', COALESCE(ar.assigned_qty, 0)::text,
          'consignment_id', ar.consignment_id
        ) ORDER BY COALESCE(cm2.container_number, ''))
        FROM (${assignedRowsForDetails}) ar
        LEFT JOIN container_master cm2 ON cm2.cid = ar.cid
        LEFT JOIN LATERAL (
          SELECT availability AS derived_status
          FROM container_status
          WHERE cid = ar.cid
          ORDER BY sid DESC NULLS LAST LIMIT 1
        ) cs ON true
      ), '[]'::json)
    `;

    const remainingItemsSub = `
      COALESCE(oi.total_number, 0) - COALESCE((
        SELECT SUM(ar.assigned_qty) FROM (${assignedRows}) ar
      ), 0)
    `;

    const consignmentSlotPick = (cid) => `
      SELECT x.status, x.eta
        FROM (
          SELECT DISTINCT ON (a.cid) a.cid, t.status,
                 TO_CHAR(t.eta, 'YYYY-MM-DD') AS eta
            FROM (
              SELECT DISTINCT ON (h.cid)
                     h.cid, ${resolvedConsignmentSql("h")} AS consignment_id, h.action_type
                FROM container_assignment_history h
               WHERE h.detail_id = oi.id
               ORDER BY h.cid, h.id DESC
            ) a
            JOIN LATERAL (
              SELECT t2.status, t2.eta
                FROM order_tracking t2
               WHERE t2.order_id = oi.order_id
                 AND t2.item_ref = oi.item_ref
                 AND (t2.container_id = a.cid OR t2.container_id IS NULL)
               ORDER BY (t2.container_id IS NOT NULL) DESC,
                        t2.created_time DESC, t2.id DESC
               LIMIT 1
            ) t ON true
           WHERE a.action_type = 'ASSIGN'
             AND a.consignment_id = ${cid}
           ORDER BY a.cid
        ) x
        LEFT JOIN statuses st
          ON st.order_status = x.status AND st.status = true
       ORDER BY st.sorting_number ASC NULLS LAST
       LIMIT 1
    `;

    const shippingDetailsSub = consignment_id
      ? `
      (SELECT COALESCE(json_agg(json_build_object(
        'id', oi.id,
        'category', COALESCE(oi.category, ''),
        'subcategory', COALESCE(oi.subcategory, ''),
        'type', COALESCE(oi.type, ''),
        'itemRef', COALESCE(oi.item_ref, ''),
        'status', COALESCE(cst.status, oi.status, 'Created'),
        'eta', COALESCE(cst.eta, (
          SELECT TO_CHAR(t.eta, 'YYYY-MM-DD')
          FROM order_tracking t
          WHERE t.receiver_id = oi.receiver_id AND t.item_ref = oi.item_ref
          ORDER BY t.created_time DESC, t.id DESC
          LIMIT 1
        )),
        'totalNumber', COALESCE(oi.total_number, 0),
        'weight', COALESCE(oi.weight, 0),
        'containerDetails',${containerDetailsSub},
        'remainingItems',  ${remainingItemsSub}
      ) ORDER BY oi.id), '[]'::json)
      FROM order_items oi
      LEFT JOIN LATERAL (${consignmentSlotPick(parseInt(consignment_id, 10))}) cst ON true
      WHERE oi.receiver_id = r.id
        AND EXISTS (
          SELECT 1 FROM (
            SELECT DISTINCT ON (h.cid) h.action_type, ${resolvedConsignmentSql("h")} AS consignment_id
            FROM container_assignment_history h
            WHERE h.detail_id = oi.id
            ORDER BY h.cid, h.id DESC
          ) x
          WHERE x.action_type = 'ASSIGN'
            AND x.consignment_id = ${parseInt(consignment_id, 10)}
        ))
    `
      : `
      (SELECT COALESCE(json_agg(json_build_object(
        'id', oi.id,
        'category', COALESCE(oi.category, ''),
        'subcategory', COALESCE(oi.subcategory, ''),
        'type', COALESCE(oi.type, ''),
        'itemRef', COALESCE(oi.item_ref, ''),
        'status', COALESCE(oi.status, 'Created'),
        'eta', (
          SELECT TO_CHAR(t.eta, 'YYYY-MM-DD')
          FROM order_tracking t
          WHERE t.receiver_id = oi.receiver_id AND t.item_ref = oi.item_ref
          ORDER BY t.created_time DESC, t.id DESC
          LIMIT 1
        ),
        'totalNumber', COALESCE(oi.total_number, 0),
        'weight', COALESCE(oi.weight, 0),
        'containerDetails',${containerDetailsSub},
        'remainingItems',  ${remainingItemsSub}
      ) ORDER BY oi.id), '[]'::json)
      FROM order_items oi
      WHERE oi.receiver_id = r.id)
    `;

    const receiversSub = `
      (SELECT COALESCE(json_agg(rf ORDER BY rf.id), '[]'::json) FROM (
        SELECT
        r.id,
        r.receiver_name  AS receivername,
        r.containers,
        r.receiver_marks_and_number,
        r.receiver_marks_and_number AS marksAndNumber,
        ${shippingDetailsSub} AS shippingdetails,
          COALESCE((
            SELECT json_agg(json_build_object(
              'drop_method', dod.drop_method,
              'dropoff_name', dod.dropoff_name,
              'drop_off_mobile', dod.drop_off_mobile,
              'plate_no', dod.plate_no,
              'drop_date', TO_CHAR(dod.drop_date, 'YYYY-MM-DD')
            ) ORDER BY dod.id)
            FROM drop_off_details dod WHERE dod.receiver_id = r.id
          ), '[]'::json) AS drop_off_details
        FROM receivers r WHERE r.order_id = o.id AND r.id IS NOT NULL
      ) rf) AS receivers
    `;

    const joins = `
      LEFT JOIN senders s ON o.id = s.order_id
      LEFT JOIN LATERAL (
        SELECT ot2.container_id FROM order_tracking ot2
        WHERE ot2.order_id = o.id ORDER BY ot2.created_time DESC LIMIT 1
      ) ot ON true
      LEFT JOIN container_master cm ON ot.container_id = cm.cid
            LEFT JOIN LATERAL (
        SELECT
          CASE WHEN COUNT(*) > 0 AND COUNT(*) = COUNT(x.rfd) THEN MAX(x.rfd) END AS rfd_date
        FROM (
          SELECT
            (
              SELECT MAX(t.created_time)
              FROM order_tracking t
              WHERE t.order_id = oi.order_id
                AND t.item_ref = oi.item_ref
                AND t.status = 'Ready for Delivery'
            ) AS rfd
          FROM order_items oi
          WHERE oi.order_id = o.id
        ) x
      ) rfd ON true
    `;

    const dataQuery = `
      SELECT
        o.id,
        o.booking_ref,
        o.rgl_booking_number,
        o.place_of_loading,
        o.place_of_delivery,
        s.sender_name,
        rfd.rfd_date,
        ${receiversSub}
      FROM orders o
      ${joins}
      ${whereClause}
      ORDER BY
        NULLIF(regexp_replace(o.rgl_booking_number::text, '\D', '', 'g'), '')::text ASC NULLS LAST,
        o.rgl_booking_number ASC,
        o.id ASC
      LIMIT $${params.length + 1} OFFSET $${params.length + 2}
    `;

    const countQuery = `
      SELECT COUNT(DISTINCT o.id) AS total
      FROM orders o
      ${joins}
      ${whereClause}
    `;

    params.push(safeLimit, safeOffset);

    const [result, countResult] = await Promise.all([
      client.query(dataQuery, params),
      client.query(countQuery, params.slice(0, -2)),
    ]);

    const total = parseInt(countResult.rows[0]?.total || 0);

    const data = result.rows.map((row) => {
      let receivers = row.receivers || [];
      if (typeof receivers === "string") {
        try {
          receivers = JSON.parse(receivers);
        } catch {
          receivers = [];
        }
      }
      return {
        id: row.id,
        booking_ref: row.booking_ref,
        rgl_booking_number: row.rgl_booking_number,
        place_of_loading: row.place_of_loading,
        place_of_delivery: row.place_of_delivery,
        sender_name: row.sender_name || null,
        rfd_date: row.rfd_date || null,
        receivers,
      };
    });

    return res.status(200).json({
      success: true,
      data,
      pagination: {
        page: safePage,
        limit: safeLimit,
        total,
        totalPages: total === 0 ? 0 : Math.ceil(total / safeLimit),
      },
    });
  } catch (err) {
    console.error("Error in getOrdersConsignments:", err);
    return res
      .status(500)
      .json({ success: false, message: "Something went wrong!" });
  } finally {
    client.release();
  }
}

export async function getOrderById(req, res) {
  let client;
  try {
    const { id } = req.params;

    const numericId = parseInt(id, 10);
    if (isNaN(numericId) || numericId <= 0) {
      return res.status(400).json({
        error: "Invalid order ID",
        details: "Order ID must be a positive integer",
        received: id,
      });
    }

    client = await pool.connect();

    const selectFields = [
      "o.*, o.qty_delivered AS order_qty_delivered",
      "s.sender_name, s.sender_contact, s.sender_address, s.sender_email, s.sender_ref, s.sender_remarks, s.sender_type, s.selected_sender_owner",
      "t.transport_type, t.third_party_transport, t.driver_name, t.driver_contact, t.driver_nic",
      "t.driver_pickup_location, t.truck_number, t.drop_method, t.dropoff_name, t.drop_off_cnic",
      "t.drop_off_mobile, t.plate_no, t.drop_date, t.collection_method, t.collection_scope, t.qty_delivered",
      "t.client_receiver_name, t.client_receiver_id, t.client_receiver_mobile, TO_CHAR(t.delivery_date, 'YYYY-MM-DD') AS delivery_date",
      "t.gatepass",
    ].join(", ");

    const orderResult = await client.query(
      `
      SELECT ${selectFields}
      FROM orders o
      LEFT JOIN senders s ON o.id = s.order_id
      LEFT JOIN transport_details t ON o.id = t.order_id
      WHERE o.id = $1
    `,
      [numericId],
    );

    if (orderResult.rowCount === 0) {
      return res.status(404).json({ error: "Order not found" });
    }

    const orderRow = orderResult.rows[0];

    const containerDetailsSub = `
      COALESCE((
        SELECT json_agg(
          jsonb_build_object(
            'status',          COALESCE(cs.derived_status, 'Created'),
            'container',       jsonb_build_object(
              'cid',           ar.cid,
              'container_number', COALESCE(cm2.container_number, ''),
              'size',          cm2.container_size,
              'containerType', cm2.container_type
            ),
            'total_number',    COALESCE(oi.total_number, 0)::int,
            'assign_weight',   COALESCE(ar.assigned_weight_kg, 0)::text,
            'remaining_items', GREATEST(0, COALESCE(oi.total_number, 0)::int - COALESCE((
              SELECT SUM(a2.assigned_qty) FROM (${assignedRows}) a2
            ), 0))::int,
            'assign_total_box', COALESCE(ar.assigned_qty, 0)::text,
            'delivered_qty',   COALESCE(cdel.qty, 0)::int,
            'remaining_qty',   LEAST(
              GREATEST(0, COALESCE(ar.assigned_qty, 0) - COALESCE(cdel.qty, 0)),
              GREATEST(0, COALESCE(oi.remaining_qty, oi.total_number, 0))
            )::int,
            'consignment_id',  ar.consignment_id,
            'consignment_number', cons.consignment_number,
            'item_status',     COALESCE(ct.status, 'Created'),
            'eta',             TO_CHAR(ct.eta, 'YYYY-MM-DD'),
            'etd',             TO_CHAR(ct.etd, 'YYYY-MM-DD')
          ) ORDER BY cm2.container_number
        )
        FROM (${assignedRows}) ar
        LEFT JOIN container_master cm2 ON cm2.cid = ar.cid
        LEFT JOIN consignments cons ON cons.id = ar.consignment_id
        LEFT JOIN LATERAL (
          SELECT COALESCE(SUM(oci.qty_delivered), 0)::int AS qty
          FROM order_collection_items oci
          WHERE oci.order_item_id = oi.id AND oci.container_id = ar.cid
        ) cdel ON true
        LEFT JOIN LATERAL (
          SELECT availability AS derived_status
          FROM container_status
          WHERE cid = ar.cid
          ORDER BY sid DESC NULLS LAST LIMIT 1
        ) cs ON true
        LEFT JOIN LATERAL (
          SELECT t.status, t.eta, t.etd
          FROM order_tracking t
          WHERE t.order_id = oi.order_id
            AND t.item_ref = oi.item_ref
            AND (t.container_id = ar.cid OR t.container_id IS NULL)
          ORDER BY (t.container_id IS NOT NULL) DESC, t.created_time DESC, t.id DESC
          LIMIT 1
        ) ct ON true
      ), '[]'::json)
    `;

    const receiversQuery = `
      SELECT
        r.id, r.order_id,
        r.receiver_name, r.receiver_contact, r.receiver_address, r.receiver_email,
        r.receiver_marks_and_number AS "marksAndNumber",
        COALESCE(r.total_number, 0)::int    AS total_number,
        COALESCE(r.total_weight, 0)::numeric AS total_weight,
        r.receiver_ref, r.remarks, r.containers, r.tracking_id,
        r.status,
        TO_CHAR(r.eta, 'YYYY-MM-DD') AS eta,
        TO_CHAR(r.etd, 'YYYY-MM-DD') AS etd,
        r.shipping_line,
        r.consignment_vessel, r.consignment_number,
        r.consignment_marks, r.consignment_voyage,
        r.full_partial,
        COALESCE(r.qty_delivered, 0)::int AS qty_delivered,
        sd_full.shippingdetails
      FROM receivers r
      LEFT JOIN LATERAL (
      SELECT json_agg(
        json_build_object(
          'id',                oi.id,
          'order_id',          oi.order_id,
          'category',          COALESCE(oi.category, ''),
          'subcategory',       COALESCE(oi.subcategory, ''),
          'type',              COALESCE(oi.type, ''),
          'pickupLocation',    COALESCE(oi.pickup_location, ''),
          'deliveryAddress',   COALESCE(oi.delivery_address, ''),
          'totalNumber',       COALESCE(oi.total_number, 0)::int,
          'weight',            COALESCE(oi.weight, 0)::numeric,
          'totalWeight',       COALESCE(oi.total_weight, 0)::numeric,
          'itemRef',           COALESCE(oi.item_ref, ''),
          'trackingId',        oi.tracking_id,

          -- Get latest values from order_tracking
          'status',            COALESCE(NULLIF(oi.status, ''), oi.consignment_status, ''),
          'eta',               TO_CHAR(ot.eta, 'YYYY-MM-DD'),
          'etd',               TO_CHAR(ot.etd, 'YYYY-MM-DD'),

          'shippingLine',      COALESCE(oi.shipping_line, ''),
          'containerDetails',  ${containerDetailsSub},
          'remainingItems',    GREATEST(
            0,
            COALESCE(oi.total_number, 0)::int -
            COALESCE((
              SELECT SUM(ar.assigned_qty) FROM (${assignedRows}) ar
            ), 0)
          )::int,
          'remainingQty',       COALESCE(oi.remaining_qty, oi.total_number, 0)::int,
          'deliveredQty',       COALESCE(oi.delivered_qty, 0)::int,
          'rfdDate',            rfd.created_time,
          'rfdBy',              COALESCE(rfd.created_by_name, rfd.created_by),
          'rfdByEmail',         rfd.created_by
        )
        ORDER BY oi.id
      ) AS shippingdetails
      FROM order_items oi

      LEFT JOIN LATERAL (
        SELECT status, eta, etd
        FROM order_tracking t
        WHERE t.receiver_id = r.id
          AND t.item_ref = oi.item_ref
        ORDER BY t.created_time DESC
        LIMIT 1
      ) ot ON TRUE
      
      LEFT JOIN LATERAL (
        SELECT
          t.created_time,
          t.created_by,
          u.name AS created_by_name
        FROM order_tracking t
        LEFT JOIN users u ON LOWER(u.email) = LOWER(t.created_by)
        WHERE t.order_id = oi.order_id
          AND t.item_ref = oi.item_ref
          AND t.status = 'Ready for Delivery'
        ORDER BY t.created_time DESC, t.id DESC
        LIMIT 1
      ) rfd ON TRUE

      WHERE oi.receiver_id = r.id
      ) sd_full ON TRUE
      WHERE r.order_id = $1
      ORDER BY r.id
    `;

    const receiversResult = await client.query(receiversQuery, [numericId]);

    let receivers = receiversResult.rows.map((row) => {
      return {
        ...row,
        marksAndNumber: row.marksAndNumber || "",
        receiverMarksNumber: row.marksAndNumber || "",
        shippingDetails: row.shippingdetails || [],
        containers: (() => {
          try {
            return typeof row.containers === "string"
              ? JSON.parse(row.containers)
              : row.containers || [];
          } catch (e) {
            return [];
          }
        })(),
        eta: row.eta || "",
        etd: row.etd || "",
      };
    });

    const usedContainersRes = await client.query(
      `
      SELECT DISTINCT cm.cid, cm.container_number
      FROM order_items oi
      CROSS JOIN jsonb_array_elements(COALESCE(oi.container_details, '[]'::jsonb)) elem
      JOIN container_master cm ON cm.cid = (elem->'container'->>'cid')::int
      WHERE oi.order_id = $1
    `,
      [numericId],
    );

    const containersMap = new Map(
      usedContainersRes.rows.map((c) => [c.cid, c.container_number]),
    );

    receivers.forEach((receiver) => {
      receiver.shippingDetails?.forEach((sd) => {
        if (Array.isArray(sd.containerDetails)) {
          sd.containerDetails.forEach((cd) => {
            const cid = cd.container?.cid;
            if (typeof cid === "number" && containersMap.has(cid)) {
              cd.container = {
                cid,
                container_number: containersMap.get(cid) || "",
              };
            }
          });
        }
      });
    });

    const dropOffResult = await client.query(
      `
      SELECT
        receiver_id,
        json_agg(
          json_build_object(
            'drop_method',     drop_method,
            'dropoff_name',    dropoff_name,
            'drop_off_cnic',   drop_off_cnic,
            'drop_off_mobile', drop_off_mobile,
            'plate_no',        plate_no,
            'drop_date',       TO_CHAR(drop_date, 'YYYY-MM-DD')
          ) ORDER BY id
        ) AS drop_off_details
      FROM drop_off_details
      WHERE order_id = $1
      GROUP BY receiver_id
    `,
      [numericId],
    );

    const dropOffMap = new Map(
      dropOffResult.rows.map((r) => [r.receiver_id, r.drop_off_details || []]),
    );

    const collectionsResult = await client.query(
      `
        SELECT 
          oc.receiver_id,
          json_agg(
            json_build_object(
              'id',                   oc.id,
              'collectionMethod',     oc.collection_method,
              'collectionScope',      oc.collection_scope,
              'clientReceiverId',     oc.client_receiver_id,
              'clientReceiverMobile', oc.client_receiver_mobile,
              'plateNo',              oc.plate_no,
              'deliveryDate',         TO_CHAR(oc.delivery_date, 'YYYY-MM-DD'),
              'createdAt',            oc.created_at,
              'createdBy',            COALESCE(to_jsonb(oc)->>'created_by', to_jsonb(oc)->>'created_by_email'),
              'createdByName',        cb.name,
              'remarks',              oc.remarks,
              'status',                COALESCE(oc.status, false),
              'items', COALESCE(items.items, '[]'::json),
              'gatepass', COALESCE(gp.gatepass, '[]'::json),
              'generatedGatepasses', COALESCE(ggp.gatepasses, '[]'::json)
            ) ORDER BY oc.id DESC
          ) AS collections
        FROM order_collections oc
        LEFT JOIN LATERAL (
          SELECT json_agg(
            json_build_object(
              'id', oci.id,
              'orderItemId', oci.order_item_id,
              'itemRef', oci.item_ref,
              'qtyDelivered', oci.qty_delivered
            )
          ) AS items
          FROM order_collection_items oci
          WHERE oci.collection_id = oc.id
        ) items ON true
        LEFT JOIN LATERAL (
          SELECT json_agg(
            json_build_object(
              'id', ocg.id,
              'url', ocg.url,
              'originalname', ocg.originalname,
              'mimetype', ocg.mimetype,
              'size', ocg.size,
              'uploadedAt', COALESCE(to_jsonb(ocg)->>'uploaded_at', to_jsonb(ocg)->>'created_at', oc.created_at::text),
              'uploadedBy', COALESCE(
                NULLIF(BTRIM(COALESCE(to_jsonb(ocg)->>'uploaded_by', to_jsonb(ocg)->>'created_by')), ''),
                NULLIF(BTRIM(to_jsonb(oc)->>'created_by'), ''))
            )
          ) AS gatepass
          FROM order_collection_gatepass ocg
          WHERE ocg.collection_id = oc.id
        ) gp ON true
        LEFT JOIN LATERAL (
          SELECT json_agg(
            json_build_object(
              'id', g.id,
              'gpNumber', g.gp_number,
              'driverName', g.driver_name,
              'driverId', g.driver_id,
              'driverContact', g.driver_contact,
              'plateNo', g.plate_no,
              'pickupLocation', g.pickup_location,
              'qty', g.qty,
              'weight', g.weight,
              'commodity', g.commodity,
              'marksAndNumber', g.marks_and_number,
              'customerName', g.customer_name,
              'customerContact', g.customer_contact,
              'gateDate', TO_CHAR(g.gate_date, 'YYYY-MM-DD'),
              'createdAt', g.created_at
            ) ORDER BY g.id DESC
          ) AS gatepasses
          FROM gatepass_records g
          WHERE g.collection_id = oc.id
        ) ggp ON true
        LEFT JOIN LATERAL (
          SELECT u.name
          FROM users u
          WHERE LOWER(TRIM(u.email)) = LOWER(TRIM(COALESCE(to_jsonb(oc)->>'created_by', to_jsonb(oc)->>'created_by_email')))
             OR u.id::text = to_jsonb(oc)->>'created_by'
          LIMIT 1
        ) cb ON true
        WHERE oc.order_id = $1
        GROUP BY oc.receiver_id
       `,
      [numericId],
    );

    const collectionsMap = new Map(
      collectionsResult.rows.map((r) => [r.receiver_id, r.collections || []]),
    );

    receivers = receivers.map((r) => ({
      ...r,
      drop_off_details: dropOffMap.get(r.id) || [],
      collections: collectionsMap.get(r.id) || [],
    }));

    const historyResult = await client.query(
      `
      SELECT h.*, cm.container_number
      FROM container_assignment_history h
      LEFT JOIN container_master cm ON h.cid = cm.cid
      WHERE h.order_id = $1
      ORDER BY h.id DESC
    `,
      [numericId],
    );

    const shippingLineRes = await client.query(
      `
      SELECT DISTINCT COALESCE(
              NULLIF(TRIM(c.shipping_line_name), ''),
              sl.name,
              NULLIF(TRIM(c.shipping_line::text), '')
            ) AS name
      FROM consignments c
      LEFT JOIN shipping_lines sl
        ON sl.id::text = COALESCE(NULLIF(TRIM(c.shipping_line_id::text), ''), NULLIF(TRIM(c.shipping_line::text), ''))
      WHERE c.id IN (
        SELECT a.consignment_id
        FROM (
          SELECT DISTINCT ON (h.detail_id, h.cid) h.consignment_id, h.action_type
          FROM container_assignment_history h
          WHERE h.order_id = $1
          ORDER BY h.detail_id, h.cid, h.id DESC
        ) a
        WHERE a.action_type = 'ASSIGN' AND a.consignment_id IS NOT NULL
        UNION
        SELECT t.consignment_id
        FROM order_tracking t
        WHERE t.order_id = $1 AND t.consignment_id IS NOT NULL
      )
      AND COALESCE(NULLIF(TRIM(c.shipping_line_name), ''), sl.name, NULLIF(TRIM(c.shipping_line::text), '')) IS NOT NULL
      `,
      [numericId],
    );

    const consignmentShippingLine = shippingLineRes.rows
      .map((r) => r.name)
      .join(", ");

    const trackingResult = await client.query(
      `
      SELECT
        ot.*,
        cm.container_number,
        con.consignment_number,
        m.name AS module,
        u.name AS created_by_name
      FROM order_tracking ot
      LEFT JOIN container_master cm ON cm.cid = ot.container_id
      LEFT JOIN consignments con ON con.id = ot.consignment_id
      LEFT JOIN modules m ON m.id = ot.module_id
      LEFT JOIN users u ON LOWER(TRIM(u.email)) = LOWER(TRIM(ot.created_by))
      WHERE ot.order_id = $1
      ORDER BY ot.created_time DESC, ot.id DESC
    `,
      [numericId],
    );

    let parsedAttachments = [];
    try {
      parsedAttachments =
        typeof orderRow.attachments === "string"
          ? JSON.parse(orderRow.attachments)
          : orderRow.attachments || [];
    } catch (e) {}

    let parsedGatepass = [];
    try {
      parsedGatepass =
        typeof orderRow.gatepass === "string"
          ? JSON.parse(orderRow.gatepass)
          : orderRow.gatepass || [];
    } catch (e) {}

    const SYSTEM_UPLOADER = "support2@royalgulfshipping.com";
    const uploaderOf = (v) => {
      const x = String(v ?? "").trim();
      return !x || x.toLowerCase() === "system" ? SYSTEM_UPLOADER : x;
    };
    parsedAttachments = (parsedAttachments || []).map((f) => ({
      ...f,
      uploadedBy: uploaderOf(f.uploadedBy || orderRow.created_by),
      uploadedAt: orderRow.created_at || f.uploadedAt || null,
    }));
    parsedGatepass = (parsedGatepass || []).map((f) => ({
      ...f,
      uploadedBy: uploaderOf(f.uploadedBy || orderRow.created_by),
      uploadedAt: f.uploadedAt || orderRow.created_at || null,
    }));
    receivers.forEach((r) =>
      (r.collections || []).forEach((c) => {
        c.gatepass = (c.gatepass || []).map((f) => ({
          ...f,
          uploadedBy: uploaderOf(f.uploadedBy),
        }));
      }),
    );

    const fileLists = [
      parsedAttachments,
      parsedGatepass,
      ...receivers
        .map((r) => (r.collections || []).map((c) => c.gatepass || []))
        .flat(),
    ].flat();
    const uploaderKeys = [
      ...new Set(
        fileLists
          .map((f) => f?.uploadedBy)
          .filter(Boolean)
          .map((e) => String(e).trim().toLowerCase()),
      ),
    ];
    if (uploaderKeys.length) {
      // uploader may be stored as an email or a user id
      const { rows: uploaders } = await pool.query(
        `SELECT id::text AS id, LOWER(TRIM(email)) AS email, name FROM users
          WHERE LOWER(TRIM(email)) = ANY($1::text[]) OR id::text = ANY($1::text[])`,
        [uploaderKeys],
      );
      const nameByKey = new Map();
      uploaders.forEach((u) => {
        nameByKey.set(u.email, u.name);
        nameByKey.set(u.id, u.name);
      });
      fileLists.forEach((f) => {
        if (f?.uploadedBy)
          f.uploadedByName =
            nameByKey.get(String(f.uploadedBy).trim().toLowerCase()) || null;
      });
    }

    const formattedOrderRow = {
      ...orderRow,
      eta: orderRow.eta ? String(orderRow.eta).split("T")[0] : "",
      etd: orderRow.etd ? String(orderRow.etd).split("T")[0] : "",
      drop_date: orderRow.drop_date
        ? String(orderRow.drop_date).split("T")[0]
        : "",
      deliveryDate: orderRow.delivery_date
        ? String(orderRow.delivery_date).split("T")[0]
        : "",
    };

    let overallEta = null;
    const withContainers = receivers.filter((r) =>
      r.shippingDetails?.some((sd) => sd.containerDetails?.length > 0),
    );

    if (withContainers.length > 0) {
      const etas = withContainers
        .map((r) => r.eta)
        .filter((eta) => eta && eta.trim() !== "")
        .map((eta) => {
          const d = new Date(eta.includes("T") ? eta : `${eta}T00:00:00.000Z`);
          return isNaN(d.getTime()) ? null : d.getTime();
        })
        .filter(Boolean)
        .sort((a, b) => a - b);

      overallEta = etas.length
        ? new Date(etas[0]).toISOString().split("T")[0]
        : null;
    }

    res.json({
      ...formattedOrderRow,
      shipping_line: consignmentShippingLine || orderRow.shipping_line || "",
      eta: overallEta,
      status: orderRow.status,
      attachments: parsedAttachments,
      gatepass: parsedGatepass,
      collection_scope: orderRow.collection_scope,
      qty_delivered: orderRow.qty_delivered,
      receivers,
      assignmentHistory: historyResult.rows,
      tracking: trackingResult.rows,
    });
  } catch (err) {
    console.error("Error in getOrderById:", err);
    res.status(500).json({
      error: "Failed to fetch order",
      details: err.message,
      stack: process.env.NODE_ENV === "development" ? err.stack : undefined,
    });
  } finally {
    if (client) client.release();
  }
}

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

      const senderRes = await client.query(
        `SELECT id, sender_email, sender_name FROM senders WHERE order_id = $1 LIMIT 1`,
        [orderIdNum],
      );
      const sender = senderRes.rows[0] || null;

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
      const itemRef = targetItem.item_ref;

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

    const changedBy = req.user?.id || req.user?.email || "system-fallback";
    if (
      !assignments ||
      typeof assignments !== "object" ||
      !Object.keys(assignments).length
    ) {
      return res
        .status(400)
        .json({ error: "Valid non-empty assignments object required" });
    }

    const orderIds = Object.keys(assignments).map(Number).filter(Boolean);
    if (!orderIds.length)
      return res.status(400).json({ error: "No valid order IDs" });

    const trackingData = [];
    const readyRow = await getStatusRow(client, "order", "Ready for Loading");
    const readyEta =
      (await calculateETA(client, "Ready for Loading"))?.eta ?? null;

    for (const orderId of orderIds) {
      const orderAssign = assignments[orderId];
      let orderAssignedQty = 0;

      const senderRes = await client.query(
        `SELECT id, sender_email, sender_name FROM senders WHERE order_id = $1 LIMIT 1`,
        [orderId],
      );
      const sender = senderRes.rows[0] || null;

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
          let removeWeight = parseFloat(assign.totalAssignedWeight || 0);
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
          const itemRef = item.item_ref;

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

    if (
      !assignments ||
      typeof assignments !== "object" ||
      !Object.keys(assignments).length
    ) {
      return res
        .status(400)
        .json({ error: "Valid non-empty assignments object required" });
    }

    const orderIds = Object.keys(assignments).map(Number).filter(Boolean);
    if (!orderIds.length)
      return res.status(400).json({ error: "No valid order IDs" });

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

    // Receiver summary containers clean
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

    const deletedItems = await client.query(
      `DELETE FROM order_items WHERE receiver_id = $1 RETURNING id`,
      [receiverId],
    );

    const deletedDropOffs = await client.query(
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

// An item can only be collected (partial or full) once it is Ready for Delivery,
// or when it is already Shipment Delivered (e.g. a later partial collection).
const DELIVERED_STATUS = "Shipment Delivered";
const COLLECTABLE_STATUSES = ["Ready for Delivery", DELIVERED_STATUS];
const isCollectableStatus = (status) =>
  COLLECTABLE_STATUSES.some(
    (s) =>
      s.toLowerCase() ===
      String(status ?? "")
        .trim()
        .toLowerCase(),
  );
const notCollectableMessage = (items) =>
  `Only items that are Ready for Delivery or Shipment Delivered can be collected. Not eligible: ${items
    .map((i) => `${i.item_ref} (${i.status || "Created"})`)
    .join(", ")}`;

// Moves the given items to "Shipment Delivered" (tracking row, item/receiver/order
// status sync, status emails and delivered roll-up) inside the caller's transaction.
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
    // This order's own config (if any) wins over the global status toggle.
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

export async function getOrderByItemRef(req, res) {
  const { ref } = req.params;

  if (!ref || typeof ref !== "string" || ref.trim() === "") {
    return res.status(400).json({
      success: false,
      message: "Item reference is required",
    });
  }

  const trackingId = ref.trim().toUpperCase();

  try {
    const { rows: statusRows } = await pool.query(
      `SELECT order_status
       FROM statuses
       WHERE status = true
       ORDER BY sorting_number ASC`,
    );
    const statusSequence = statusRows.map((s) => s.order_status);

    const query = `
      SELECT 
        o.id AS order_id,
        o.booking_ref,
        o.rgl_booking_number,
        o.place_of_loading,
        o.place_of_delivery,
        pol.name AS place_of_loading_name,
        pod.name AS place_of_delivery_name,
        r.id AS receiver_id,
        r.status AS receiver_base_status,
        oi.id AS item_id,
        oi.item_ref,
        oi.tracking_id AS item_tracking_id,
        oi.status AS item_status,
        oi.total_number,
        oi.weight,
        ot.id AS ot_tracking_id,
        ot.old_status AS ot_old_status,
        ot.status AS ot_new_status,
        ot.created_time AS ot_timestamp,
        ot.created_by AS ot_created_by,
        ot.eta AS ot_eta,
        ot.etd AS ot_etd,
        ot.consignment_id AS ot_consignment_number
      FROM order_items oi
      INNER JOIN orders o ON oi.order_id = o.id
      LEFT JOIN places pol ON pol.id = o.place_of_loading
      LEFT JOIN places pod ON pod.id = o.place_of_delivery
      LEFT JOIN receivers r ON oi.receiver_id = r.id
      LEFT JOIN order_tracking ot
        ON ot.order_id = o.id
        AND ot.item_ref = oi.item_ref
      WHERE UPPER(oi.tracking_id) = $1
      ORDER BY o.created_at DESC, oi.id, ot.created_time DESC
    `;

    const { rows } = await pool.query(query, [trackingId]);

    if (rows.length === 0) {
      return res.status(404).json({
        success: false,
        message: `No item found for tracking ID "${trackingId}"`,
      });
    }

    const orderMap = {};

    const itemIds = [...new Set(rows.map((r) => r.item_id).filter(Boolean))];
    const shipRes = await pool.query(
      `SELECT oi.id AS item_id,
              ar.assigned_qty, ar.assigned_weight_kg,
              cm.container_number,
              ls.status, ls.eta,
              COALESCE((
                SELECT json_agg(json_build_object(
                  'status', d.status, 'time', d.created_time, 'eta', d.eta
                ) ORDER BY d.created_time, d.id)
                FROM (
                  SELECT DISTINCT ON (h.status)
                    h.id, h.status, h.created_time, h.eta
                  FROM order_tracking h
                  WHERE h.order_id = oi.order_id AND h.item_ref = oi.item_ref
                    AND (h.container_id = ar.cid OR h.container_id IS NULL)
                  ORDER BY h.status, h.created_time DESC, h.id DESC
                ) d
              ), '[]'::json) AS history
         FROM order_items oi
         JOIN LATERAL (${assignedRows}) ar ON true
         LEFT JOIN container_master cm ON cm.cid = ar.cid
         LEFT JOIN LATERAL (
           SELECT t.status, t.eta
             FROM order_tracking t
            WHERE t.order_id = oi.order_id AND t.item_ref = oi.item_ref
              AND (t.container_id = ar.cid OR t.container_id IS NULL)
            ORDER BY (t.container_id IS NOT NULL) DESC, t.created_time DESC, t.id DESC
            LIMIT 1
         ) ls ON true
        WHERE oi.id = ANY($1::int[])
        ORDER BY oi.id, ar.cid`,
      [itemIds],
    );

    const shipMap = new Map();
    shipRes.rows.forEach((r) => {
      if (!shipMap.has(r.item_id)) shipMap.set(r.item_id, []);
      shipMap.get(r.item_id).push({
        qty: r.assigned_qty,
        weight: r.assigned_weight_kg,
        container: r.container_number,
        status: r.status,
        eta: r.eta,
        history: r.history,
      });
    });

    rows.forEach((row) => {
      const orderId = row.order_id;

      if (!orderMap[orderId]) {
        orderMap[orderId] = {
          order_id: orderId,
          booking_ref: row.booking_ref,
          rgl_booking_number: row.rgl_booking_number,
          place_of_loading: row.place_of_loading_name || null,
          place_of_delivery: row.place_of_delivery_name || null,
          receivers: {},
        };
      }

      const ord = orderMap[orderId];
      const recvKey = row.receiver_id
        ? row.receiver_id
        : `no_receiver_${orderId}`;

      if (!ord.receivers[recvKey]) {
        const receiverCurrent = row.item_status || "Created";

        const currentIdx = statusSequence.indexOf(receiverCurrent);
        const remaining =
          currentIdx === -1 || currentIdx >= statusSequence.length - 1
            ? []
            : statusSequence.slice(currentIdx + 1);

        ord.receivers[recvKey] = {
          receiver_id: row.receiver_id || null,
          status: receiverCurrent,
          eta: null,
          items: {},
          current_status: receiverCurrent,
          status_history: [],
          remaining_status_steps: remaining,
        };
      }

      const recv = ord.receivers[recvKey];

      if (row.ot_tracking_id) {
        const existing = recv.status_history.find(
          (h) => h.status === row.ot_new_status,
        );
        const entry = {
          tracking_id: row.ot_tracking_id,
          old_status: row.ot_old_status || null,
          status: row.ot_new_status,
          time: row.ot_timestamp,
          created_by: row.ot_created_by || null,
          eta: row.ot_eta || null,
          etd: row.ot_etd || null,
          consignment_number: row.ot_consignment_number || null,
        };

        if (!existing) {
          recv.status_history.push(entry);
        } else if (new Date(entry.time) > new Date(existing.time)) {
          Object.assign(existing, entry);
        }
      }

      if (row.item_id && !recv.items[row.item_id]) {
        recv.items[row.item_id] = {
          item_id: row.item_id,
          tracking_id: row.item_tracking_id,
          item_ref: row.item_ref || "—",
          status: row.item_status || "Created",
          total_number: Number(row.total_number) || 0,
          weight: Number(row.weight) || 0,
          shipments: shipMap.get(row.item_id) || [],
        };
      }
    });

    const result = Object.values(orderMap).map((order) => {
      Object.values(order.receivers).forEach((recv) => {
        recv.status_history.sort((a, b) => new Date(b.time) - new Date(a.time));

        recv.current_status = recv.status;

        if (recv.status_history.length > 0) {
          recv.latest_tracking_status = recv.status_history[0].status;
          recv.eta = recv.status_history[0].eta || null;
        } else {
          recv.latest_tracking_status = null;
        }
      });

      return {
        ...order,
        status_sequence: statusSequence,
        receivers: Object.values(order.receivers).map((r) => ({
          ...r,
          items: Object.values(r.items),
        })),
      };
    });

    res.json({
      success: true,
      data: result.length === 1 ? result[0] : result,
      count: result.length,
      message: `Found tracking details for "${trackingId}"`,
    });
  } catch (err) {
    console.error("getOrderByItemRef error:", err.stack || err);
    res.status(500).json({
      success: false,
      message: "Failed to fetch item tracking details",
      error: process.env.NODE_ENV === "development" ? err.message : undefined,
    });
  }
}

export async function getOrderByTrackingId(req, res) {
  const { id } = req.params;

  if (!id?.trim()) {
    return res
      .status(400)
      .json({ success: false, message: "Consignment number required" });
  }

  const consNumber = id.trim().toUpperCase();

  try {
    const consRes = await pool.query(
      `
      SELECT
        c.id,
        c.consignment_number,
        c.status,
        c.eta,
        c.origin,
        c.destination,
        c.shipping_line,
        c.vessel,
        c.voyage,
        c.seal_no,
        c.net_weight,
        c.gross_weight,
        c.consignment_value,
        c.currency_code,
        c.containers
      FROM consignments c
      WHERE c.consignment_number = $1
      `,
      [consNumber],
    );

    if (consRes.rowCount === 0) {
      return res
        .status(404)
        .json({ success: false, message: "Consignment not found" });
    }

    const cons = consRes.rows[0];

    let containers = [];
    try {
      containers =
        typeof cons.containers === "string"
          ? JSON.parse(cons.containers)
          : cons.containers || [];
    } catch (e) {
      console.warn("Invalid consignment containers JSON:", e);
    }

    const { rows } = await pool.query(
      `
      SELECT
        o.id                  AS order_id,
        o.tracking_id         AS order_tracking_id,
        o.booking_ref,
        o.rgl_booking_number,
        o.created_at,
        s.sender_name,
        t.transport_type,
        t.collection_scope,

        r.id                  AS receiver_id,
        r.receiver_name,
        r.receiver_address,
        r.receiver_email,

        oi.id                 AS item_id,
        oi.tracking_id        AS item_tracking_id,
        oi.item_ref,
        oi.category,
        oi.subcategory,
        oi.type,
        COALESCE(oi.total_number, 0) AS total_number,
        COALESCE(oi.weight, 0)       AS weight,

        ar.cid,
        ar.assigned_qty,
        ar.assigned_weight_kg,
        cm.container_number,

        ls.status             AS ship_status,
        ls.eta                AS ship_eta,
        ls.created_time       AS ship_last_updated,

        COALESCE((
          SELECT json_agg(json_build_object(
            'status', d.status, 'time', d.created_time, 'eta', d.eta
          ) ORDER BY d.created_time, d.id)
          FROM (
            SELECT DISTINCT ON (h.status)
              h.id, h.status, h.created_time, h.eta
            FROM order_tracking h
            WHERE h.order_id = oi.order_id AND h.item_ref = oi.item_ref
              AND (h.container_id = ar.cid OR h.container_id IS NULL)
            ORDER BY h.status, h.created_time DESC, h.id DESC
          ) d
        ), '[]'::json) AS history,

        COALESCE((
          SELECT SUM(a2.assigned_qty)
          FROM (
            SELECT DISTINCT ON (h2.cid)
              h2.assigned_qty, h2.action_type
            FROM container_assignment_history h2
            WHERE h2.detail_id = oi.id
            ORDER BY h2.cid, h2.id DESC
          ) a2
          WHERE a2.action_type = 'ASSIGN'
        ), 0)::int AS total_assigned_all

      FROM (
        SELECT DISTINCT ON (h.cid, h.detail_id)
          h.cid, h.detail_id, h.assigned_qty, h.assigned_weight_kg, h.action_type
        FROM container_assignment_history h
        WHERE h.consignment_id = $1
        ORDER BY h.cid, h.detail_id, h.id DESC
      ) ar
      JOIN order_items oi ON oi.id = ar.detail_id
      JOIN orders o ON o.id = oi.order_id
      LEFT JOIN receivers r ON r.id = oi.receiver_id
      LEFT JOIN senders s ON s.order_id = o.id
      LEFT JOIN transport_details t ON t.order_id = o.id
      LEFT JOIN container_master cm ON cm.cid = ar.cid
      LEFT JOIN LATERAL (
        SELECT tr.status, tr.eta, tr.created_time
        FROM order_tracking tr
        WHERE tr.order_id = oi.order_id
          AND tr.item_ref = oi.item_ref
          AND (tr.container_id = ar.cid OR tr.container_id IS NULL)
        ORDER BY (tr.container_id IS NOT NULL) DESC, tr.created_time DESC, tr.id DESC
        LIMIT 1
      ) ls ON true
      WHERE ar.action_type = 'ASSIGN'
      ORDER BY o.created_at DESC, o.id, r.id, oi.id, cm.container_number
      `,
      [cons.id],
    );

    const receiverIds = [
      ...new Set(rows.map((r) => r.receiver_id).filter(Boolean)),
    ];
    const dropMap = new Map();
    if (receiverIds.length > 0) {
      const dropRes = await pool.query(
        `
        SELECT receiver_id, drop_method, dropoff_name, drop_off_mobile,
               plate_no, TO_CHAR(drop_date, 'YYYY-MM-DD') AS drop_date
        FROM drop_off_details
        WHERE receiver_id = ANY($1::int[])
        ORDER BY id
        `,
        [receiverIds],
      );
      dropRes.rows.forEach((d) => {
        if (!dropMap.has(d.receiver_id)) dropMap.set(d.receiver_id, []);
        dropMap.get(d.receiver_id).push({
          drop_method: d.drop_method,
          dropoff_name: d.dropoff_name,
          drop_off_mobile: d.drop_off_mobile,
          plate_no: d.plate_no,
          drop_date: d.drop_date,
        });
      });
    }

    const orderIds = [...new Set(rows.map((r) => r.order_id))];
    const receiverItemsMap = new Map();
    if (orderIds.length > 0) {
      const allItemsRes = await pool.query(
        `
        SELECT
          oi.id,
          oi.receiver_id,
          oi.tracking_id,
          COALESCE(lt.status, oi.status, 'Created') AS status
        FROM order_items oi
        LEFT JOIN LATERAL (
          SELECT ot.status
          FROM order_tracking ot
          WHERE ot.item_ref = oi.item_ref AND ot.order_id = oi.order_id
          ORDER BY ot.created_time DESC, ot.id DESC
          LIMIT 1
        ) lt ON true
        WHERE oi.order_id = ANY($1::int[])
        ORDER BY oi.id
        `,
        [orderIds],
      );
      allItemsRes.rows.forEach((it) => {
        if (!receiverItemsMap.has(it.receiver_id))
          receiverItemsMap.set(it.receiver_id, []);
        receiverItemsMap.get(it.receiver_id).push({
          id: it.id,
          trackingId: it.tracking_id,
          status: it.status,
        });
      });
    }

    const orderMap = new Map();
    const itemSet = new Set();
    const containerSet = new Set();
    let totalAssigned = 0;
    let totalWeight = 0;
    let shipmentCount = 0;
    let latestActivity = null;

    rows.forEach((row) => {
      if (!orderMap.has(row.order_id)) {
        orderMap.set(row.order_id, {
          order_id: row.order_id,
          tracking_id: row.order_tracking_id,
          booking_ref: row.booking_ref,
          rgl_booking_number: row.rgl_booking_number || row.booking_ref,
          created_at: row.created_at,
          sender_name: row.sender_name || null,
          transport_type: row.transport_type || null,
          collection_scope: row.collection_scope || "Partial",
          receivers: new Map(),
        });
      }
      const ord = orderMap.get(row.order_id);

      const recvKey = row.receiver_id || `no_receiver_${row.order_id}`;
      if (!ord.receivers.has(recvKey)) {
        ord.receivers.set(recvKey, {
          id: row.receiver_id || recvKey,
          receiverName: row.receiver_name || null,
          receiverAddress: row.receiver_address || null,
          receiverEmail: row.receiver_email || null,
          dropOffDetails: dropMap.get(row.receiver_id) || [],
          allItems: receiverItemsMap.get(row.receiver_id) || [],
          items: new Map(),
        });
      }
      const recv = ord.receivers.get(recvKey);

      if (!recv.items.has(row.item_id)) {
        const total = Number(row.total_number) || 0;
        recv.items.set(row.item_id, {
          id: row.item_id,
          trackingId: row.item_tracking_id,
          itemRef: row.item_ref || "",
          category: row.category || "",
          subcategory: row.subcategory || "",
          type: row.type || "",
          totalNumber: total,
          weight: Number(row.weight) || 0,
          assignedHere: 0,
          assignedWeightHere: 0,
          remainingItems: Math.max(0, total - (row.total_assigned_all || 0)),
          shipments: [],
        });
      }
      const item = recv.items.get(row.item_id);

      const qty = Number(row.assigned_qty) || 0;
      const itemTotal = Number(row.total_number) || 0;
      const wt =
        row.assigned_weight_kg != null
          ? Number(row.assigned_weight_kg) || 0
          : itemTotal > 0
            ? Math.round(((Number(row.weight) || 0) * qty * 100) / itemTotal) /
              100
            : 0;

      item.assignedHere += qty;
      item.assignedWeightHere += wt;
      item.shipments.push({
        qty,
        weight: wt,
        container: row.container_number || null,
        status: row.ship_status || "Created",
        eta: row.ship_eta || null,
        lastUpdated: row.ship_last_updated || null,
        history: row.history || [],
      });

      itemSet.add(row.item_id);
      if (row.container_number) containerSet.add(row.container_number);
      totalAssigned += qty;
      totalWeight += wt;
      shipmentCount += 1;

      if (
        row.ship_last_updated &&
        (!latestActivity || new Date(row.ship_last_updated) > latestActivity)
      ) {
        latestActivity = new Date(row.ship_last_updated);
      }
    });

    const orders = [...orderMap.values()].map((o) => ({
      ...o,
      receivers: [...o.receivers.values()].map((r) => ({
        ...r,
        shippingDetails: [...r.items.values()],
        items: undefined,
      })),
    }));

    const summary = {
      order_count: orders.length,
      item_count: itemSet.size,
      shipment_count: shipmentCount,
      total_assigned: totalAssigned,
      total_weight_kg: Math.round(totalWeight * 100) / 100,
      active_containers: [...containerSet],
      latest_activity: latestActivity ? latestActivity.toISOString() : null,
    };

    res.json({
      success: true,
      data: {
        consignment: {
          id: cons.id,
          number: cons.consignment_number,
          status: cons.status,
          eta: cons.eta,
          origin: cons.origin,
          destination: cons.destination,
          shipping_line: cons.shipping_line,
          vessel: cons.vessel,
          voyage: cons.voyage,
          seal_no: cons.seal_no,
          net_weight: cons.net_weight,
          gross_weight: cons.gross_weight,
          value: cons.consignment_value,
          currency: cons.currency_code,
          containers,
        },
        orders,
        summary,
      },
    });
  } catch (err) {
    console.error("getOrderByTrackingId error:", err.stack || err);
    res.status(500).json({
      success: false,
      message: "Server error while tracking consignment",
      details: process.env.NODE_ENV === "development" ? err.message : undefined,
    });
  }
}

async function resolveOrderByTrackingId(trackingId) {
  const direct = await pool.query(
    `SELECT id FROM orders
      WHERE UPPER(tracking_id) = $1
      ORDER BY id DESC
      LIMIT 1`,
    [trackingId],
  );
  if (direct.rowCount) {
    return { orderId: direct.rows[0].id, via: "order", sheetPart: null };
  }

  const mapRes = await pool.query(
    `SELECT TRIM(form_number) AS sheet_form_no
       FROM order_tracking_map
      WHERE UPPER(TRIM(tracking_id)) = $1
      LIMIT 1`,
    [trackingId],
  );
  if (!mapRes.rowCount) return null;

  const sheetFormNo = mapRes.rows[0].sheet_form_no || "";
  if (!sheetFormNo) return null;
  const baseFormNo = sheetFormNo.replace(/[A-Za-z]$/, "");

  const orderRes = await pool.query(
    `SELECT id, rgl_booking_number
       FROM orders
      WHERE UPPER(rgl_booking_number) IN (UPPER($1), UPPER($2))
      ORDER BY (UPPER(rgl_booking_number) = UPPER($1)) DESC, id DESC
      LIMIT 1`,
    [sheetFormNo, baseFormNo],
  );
  if (!orderRes.rowCount) return null;

  const formNo = orderRes.rows[0].rgl_booking_number || "";
  const sheetPart =
    formNo &&
    sheetFormNo.length === formNo.length + 1 &&
    sheetFormNo.toUpperCase().startsWith(formNo.toUpperCase())
      ? sheetFormNo.slice(formNo.length).toUpperCase()
      : null;

  return { orderId: orderRes.rows[0].id, via: "sheet", sheetPart };
}

export async function getOrderByOrderId(req, res) {
  const { ref } = req.params;

  if (!ref || typeof ref !== "string" || ref.trim() === "") {
    return res.status(400).json({
      success: false,
      message: "Order reference (ID or booking ref) is required",
    });
  }

  const trackingId = ref.trim().toUpperCase();

  try {
    const resolved = await resolveOrderByTrackingId(trackingId);
    if (!resolved) {
      return res.status(404).json({
        success: false,
        message: `No order found for tracking ID "${trackingId}"`,
      });
    }

    const safeIntCast = (val) => `COALESCE(${val}, 0)`;
    const safeNumericCast = (val) => `COALESCE(${val}, 0)`;

    const containerDetailsSub = `
      COALESCE((
        SELECT jsonb_agg(
          jsonb_build_object(
            'status',           COALESCE(ct.status, 'Created'),
            'container',        jsonb_build_object(
              'cid',              ar.cid,
              'container_number', COALESCE(cm2.container_number, 'Unknown')
            ),
            'assign_weight',    COALESCE(ar.assigned_weight_kg, 0)::text,
            'assign_total_box', COALESCE(ar.assigned_qty, 0)::text,
            'eta',              ct.eta
          ) ORDER BY cm2.container_number
        )
        FROM (${assignedRows}) ar
        LEFT JOIN container_master cm2 ON cm2.cid = ar.cid
        LEFT JOIN LATERAL (
          SELECT t.status, t.eta
          FROM order_tracking t
          WHERE t.order_id = o.id
            AND t.item_ref = oi.item_ref
            AND (t.container_id = ar.cid OR t.container_id IS NULL)
          ORDER BY (t.container_id IS NOT NULL) DESC, t.created_time DESC, t.id DESC
          LIMIT 1
        ) ct ON true
      ), '[]'::jsonb)
    `;

    const shippingDetailsAgg = `
      (SELECT COALESCE(jsonb_agg(
        jsonb_build_object(
          'id',              oi.id,
          'trackingId',      oi.tracking_id,
          'category',        COALESCE(oi.category, ''),
          'subcategory',     COALESCE(oi.subcategory, ''),
          'type',            COALESCE(oi.type, ''),
          'totalNumber',     ${safeIntCast("oi.total_number")},
          'weight',          ${safeNumericCast("oi.weight")},
          'itemRef',         COALESCE(oi.item_ref, ''),

          'status',          COALESCE(lt.status, oi.status, 'Created'),
          'lastUpdated',     lt.created_time,
          'eta',             lt_eta.eta,

          'containerDetails', ${containerDetailsSub},

          -- distinct consignments this item has tracking rows for
          'consignments', COALESCE((
            SELECT jsonb_agg(jsonb_build_object(
              'number', x.consignment_number,
              'status', x.status
            ) ORDER BY x.id)
            FROM (
              SELECT DISTINCT c.id, c.consignment_number, c.status
              FROM order_tracking ot
              JOIN consignments c ON c.id = ot.consignment_id
              WHERE ot.item_ref = oi.item_ref AND ot.order_id = o.id
            ) x
          ), '[]'::jsonb),

          -- full per-item history (no created_by / emails: this is a public page)
          'status_history', COALESCE((
            SELECT jsonb_agg(jsonb_build_object(
              'status',             d.status,
              'time',               d.created_time,
              'eta',                d.eta,
              'container_number',   d.container_number,
              'consignment_number', d.consignment_number
            ) ORDER BY d.created_time DESC, d.id DESC)
            FROM (
              SELECT DISTINCT ON (ot.status)
                ot.id, ot.status, ot.created_time, ot.eta,
                cm.container_number, c.consignment_number
              FROM order_tracking ot
              LEFT JOIN container_master cm ON cm.cid = ot.container_id
              LEFT JOIN consignments c ON c.id = ot.consignment_id
              WHERE ot.item_ref = oi.item_ref AND ot.order_id = o.id
              ORDER BY ot.status, ot.created_time DESC, ot.id DESC
            ) d
          ), '[]'::jsonb),

                    'shipments', COALESCE((
            SELECT jsonb_agg(jsonb_build_object(
              'qty',         ar.assigned_qty,
              'weight',      ar.assigned_weight_kg,
              'container',   cmx.container_number,
              'status',      COALESCE(ls.status, 'Created'),
              'eta',         ls.eta,
              'lastUpdated', ls.created_time,
              'history',     COALESCE((
                SELECT jsonb_agg(jsonb_build_object(
                  'status', d.status,
                  'time',   d.created_time,
                  'eta',    d.eta
                ) ORDER BY d.created_time, d.id)
                FROM (
                  SELECT DISTINCT ON (h.status)
                    h.id, h.status, h.created_time, h.eta
                  FROM order_tracking h
                  WHERE h.order_id = o.id
                    AND h.item_ref = oi.item_ref
                    AND (h.container_id = ar.cid OR h.container_id IS NULL)
                  ORDER BY h.status, h.created_time DESC, h.id DESC
                ) d
              ), '[]'::jsonb)
            ) ORDER BY ar.cid)
            FROM (${assignedRows}) ar
            LEFT JOIN container_master cmx ON cmx.cid = ar.cid
            LEFT JOIN LATERAL (
              SELECT t.status, t.eta, t.created_time
              FROM order_tracking t
              WHERE t.order_id = o.id
                AND t.item_ref = oi.item_ref
                AND (t.container_id = ar.cid OR t.container_id IS NULL)
              ORDER BY (t.container_id IS NOT NULL) DESC, t.created_time DESC, t.id DESC
              LIMIT 1
            ) ls ON true
          ), '[]'::jsonb),

          'remainingItems', GREATEST(0, COALESCE(oi.total_number, 0)::int - COALESCE((
            SELECT SUM(a2.assigned_qty) FROM (${assignedRows}) a2
          ), 0))::int
        ) ORDER BY oi.id
      ), '[]'::jsonb)
      FROM order_items oi
      LEFT JOIN LATERAL (
        SELECT ot.created_time, ot.status
        FROM order_tracking ot
        WHERE ot.item_ref = oi.item_ref
          AND ot.order_id = o.id
        ORDER BY ot.created_time DESC, ot.id DESC
        LIMIT 1
      ) lt ON true
      LEFT JOIN LATERAL (
        SELECT ot.eta
        FROM order_tracking ot
        WHERE ot.item_ref = oi.item_ref AND ot.order_id = o.id AND ot.eta IS NOT NULL
        ORDER BY ot.created_time DESC, ot.id DESC
        LIMIT 1
      ) lt_eta ON true
      WHERE oi.receiver_id = r.id
        AND oi.order_id = o.id)
    `;

    const query = `
      SELECT 
        o.id AS order_id,
        o.tracking_id,
        o.booking_ref,
        o.rgl_booking_number,
        o.created_at,
        s.sender_name,
        s.sender_contact,
        s.sender_email,
        t.collection_scope,
        t.transport_type,

        (SELECT COALESCE(jsonb_agg(r_full ORDER BY r_full.id), '[]'::jsonb) 
         FROM (
           SELECT 
             r.id,
             r.receiver_name               AS "receiverName",
             r.receiver_address            AS "receiverAddress",
             r.receiver_email              AS "receiverEmail",
             r.containers,
             ${shippingDetailsAgg}         AS "shippingDetails",
             COALESCE((
               SELECT jsonb_agg(
                 jsonb_build_object(
                   'drop_method',    dod.drop_method,
                   'dropoff_name',   dod.dropoff_name,
                   'drop_off_mobile',dod.drop_off_mobile,
                   'plate_no',       dod.plate_no,
                   'drop_date',      TO_CHAR(dod.drop_date, 'YYYY-MM-DD')
                 ) ORDER BY dod.id
               ) FROM drop_off_details dod 
               WHERE dod.receiver_id = r.id
             ), '[]'::jsonb) AS "dropOffDetails"
           FROM receivers r
           WHERE r.order_id = o.id
         ) r_full) AS receivers
      FROM orders o
      LEFT JOIN senders s ON s.order_id = o.id
      LEFT JOIN transport_details t ON t.order_id = o.id
      WHERE o.id = $1
      LIMIT 1
    `;

    const params = [resolved.orderId];

    const { rows } = await pool.query(query, params);

    if (rows.length === 0) {
      return res.status(404).json({
        success: false,
        message: `No order found for tracking ID "${trackingId}"`,
      });
    }

    const formatted = rows.map((row) => {
      let receivers = row.receivers || "[]";
      if (typeof receivers === "string") {
        try {
          receivers = JSON.parse(receivers);
        } catch {
          receivers = [];
        }
      }

      return {
        id: row.order_id,
        order_id: row.order_id,
        tracking_id: row.tracking_id,
        booking_ref: row.booking_ref,
        rgl_booking_number: row.rgl_booking_number || row.booking_ref,
        created_at: row.created_at,
        sender_name: row.sender_name || null,
        sender_contact: row.sender_contact || null,
        sender_email: row.sender_email || null,
        transport_type: row.transport_type || null,
        collection_scope: row.collection_scope || "Partial",
        receivers,
        lookup: { via: resolved.via, sheetPart: resolved.sheetPart },
      };
    });

    const data = formatted.length === 1 ? formatted[0] : formatted;

    res.json({
      success: true,
      data,
    });
  } catch (err) {
    console.error("getOrderByOrderId error:", err.stack || err);
    res.status(500).json({
      success: false,
      message: "Failed to fetch order details",
      details: process.env.NODE_ENV === "development" ? err.message : undefined,
    });
  }
}

export async function getOrderByRglBookingNo(req, res) {
  const { rglBookingNo } = req.params;

  if (
    !rglBookingNo ||
    typeof rglBookingNo !== "string" ||
    rglBookingNo.trim() === ""
  ) {
    return res.status(400).json({
      success: false,
      message: "RGL Booking Number is required",
    });
  }

  const search = rglBookingNo.trim();

  try {
    const safeIntCast = (val) => `COALESCE(${val}, 0)`;
    const safeNumericCast = (val) => `COALESCE(${val}, 0)`;

    const containerDetailsSub = `
      COALESCE((
        SELECT jsonb_agg(
          jsonb_build_object(
            'status',      COALESCE(cs.availability, 'Created'),
            'container', jsonb_build_object(
              'container_number', COALESCE(cd_obj->'container'->>'container_number', 'Unknown')
            ),
            'assign_weight',   COALESCE(cd_obj->>'assign_weight', '0')::text,
            'assign_total_box',COALESCE(cd_obj->>'assign_total_box', '0')::text
          ) ORDER BY (cd_obj->'container'->>'container_number')
        )
        FROM jsonb_array_elements(COALESCE(oi.container_details, '[]'::jsonb)) cd_obj
        LEFT JOIN LATERAL (
          SELECT availability
          FROM container_status
          WHERE cid = (cd_obj->'container'->>'cid')::int
          ORDER BY sid DESC LIMIT 1
        ) cs ON true
        WHERE (cd_obj->'container'->>'cid') ~ '^[0-9]+$'
      ), '[]'::jsonb)
    `;

    const shippingDetailsAgg = `
      (SELECT COALESCE(jsonb_agg(
        jsonb_build_object(
          'id',              oi.id,
          'category',        COALESCE(oi.category, ''),
          'subcategory',     COALESCE(oi.subcategory, ''),
          'type',            COALESCE(oi.type, ''),
          'totalNumber',     ${safeIntCast("oi.total_number")},
          'weight',          ${safeNumericCast("oi.weight")},
          'itemRef',         COALESCE(oi.item_ref, ''),
          'containerDetails', ${containerDetailsSub},
          'remainingItems',  ${safeIntCast(`
            oi.total_number - (
              SELECT COALESCE(SUM((cd_obj->>'assign_total_box')::int), 0)
              FROM jsonb_array_elements(COALESCE(oi.container_details, '[]'::jsonb)) cd_obj
            )
          `)}
        ) ORDER BY oi.id
      ), '[]'::jsonb)
      FROM order_items oi 
      WHERE oi.receiver_id = r.id
      AND oi.order_id = o.id)
    `;

    const query = `
      SELECT 
        o.id AS order_id,
        o.booking_ref,
        o.rgl_booking_number,
        s.sender_contact,
        s.sender_email,
        t.collection_scope,

        (SELECT COALESCE(jsonb_agg(r_full ORDER BY r_full.id), '[]'::jsonb) 
         FROM (
           SELECT 
             r.id,
             r.receiver_name               AS "receiverName",
             r.receiver_address            AS "receiverAddress",
             r.receiver_email              AS "receiverEmail",
             r.containers,
             r.status,
             r.eta                         AS eta,
             ${shippingDetailsAgg}                  AS "shippingDetails",
             COALESCE((
               SELECT jsonb_agg(
                 jsonb_build_object(
                   'drop_method',    dod.drop_method,
                   'dropoff_name',   dod.dropoff_name,
                   'drop_off_mobile',dod.drop_off_mobile,
                   'plate_no',       dod.plate_no,
                   'drop_date',      TO_CHAR(dod.drop_date, 'YYYY-MM-DD')
                 ) ORDER BY dod.id
               ) FROM drop_off_details dod 
               WHERE dod.receiver_id = r.id
             ), '[]'::jsonb) AS "dropOffDetails",
             COALESCE((
               SELECT jsonb_agg(
                 jsonb_build_object(
                   'status',      ct.new_status,
                   'time',        ct."timestamp",
                   'old_status',  ct.old_status,
                   'event_type',  ct.event_type,
                   'reason',      ct.reason,
                   'location',    ct.location,
                   'notes',       ct.details
                 ) ORDER BY ct."timestamp" DESC
               ) FROM consignment_tracking ct
               WHERE ct.consignment_id = c.id
                 AND ct.event_type IN ('status_advanced','status_updated','order_synced','status_auto_updated')
             ), '[]'::jsonb) AS "status_history"
           FROM receivers r
           LEFT JOIN consignments c ON (
             c.orders @> jsonb_build_array(o.id::text)
             OR c.orders @> jsonb_build_array(o.id)
             OR c.orders ? o.id::text
           )
           WHERE r.order_id = o.id
         ) r_full) AS receivers
      FROM orders o
      LEFT JOIN senders s ON s.order_id = o.id
      LEFT JOIN transport_details t ON t.order_id = o.id
      WHERE o.rgl_booking_number ILIKE $1
      LIMIT 5
    `;

    const { rows } = await pool.query(query, [`%${search}%`]);

    if (rows.length === 0) {
      return res.status(404).json({
        success: false,
        message: `No order found for RGL Booking Number "${search}"`,
      });
    }

    const formatted = rows.map((row) => {
      let receivers = row.receivers || "[]";
      if (typeof receivers === "string") {
        try {
          receivers = JSON.parse(receivers);
        } catch (e) {
          console.warn(`Failed to parse receivers for order ${row.order_id}`);
          receivers = [];
        }
      }

      return {
        id: row.order_id,
        booking_ref: row.booking_ref,
        rgl_booking_number: row.rgl_booking_number,
        sender_contact: row.sender_contact || null,
        sender_email: row.sender_email || null,
        collection_scope: row.collection_scope || "Partial",
        receivers,
      };
    });

    const data = formatted.length === 1 ? formatted[0] : formatted;

    res.json({
      success: true,
      data,
    });
  } catch (err) {
    console.error("getOrderByRglBookingNo error:", err.stack || err);
    res.status(500).json({
      success: false,
      message: "Failed to fetch order details",
      details: process.env.NODE_ENV === "development" ? err.message : undefined,
    });
  }
}

export async function getOrderUsageHistory(req, res) {
  try {
    const { order_id } = req.params || req.query;

    if (!order_id) {
      return res.status(400).json({ error: "order_id is required" });
    }

    const query = `
      SELECT 
        ot.created_time AS usage_time,
        ot.status AS usage_status,
        ot.created_by AS updated_by,
        t.driver_name, t.truck_number, t.drop_date AS transport_date,
        r.receiver_name, r.consignment_number
      FROM order_tracking ot
      LEFT JOIN transport_details t ON ot.order_id = t.order_id
      LEFT JOIN receivers r ON ot.receiver_id = r.id
      WHERE ot.order_id = $1
      ORDER BY ot.created_time ASC
    `;

    const result = await pool.query(query, [order_id]);
    const history = result.rows;

    res.json({ history });
  } catch (err) {
    console.error("Error fetching order usage history:", err.message);
    res.status(500).json({
      error: "Failed to fetch order usage history",
      details: err.message,
    });
  }
}

export const getAssignedOrderById = async (req, res) => {
  let client;

  try {
    const { id } = req.params;
    const numericId = parseInt(id, 10);

    if (!numericId || numericId <= 0) {
      return res.status(400).json({
        error: "Invalid order ID",
      });
    }

    client = await pool.connect();

    const orderResult = await client.query(
      `
      SELECT
        id,
        booking_ref,
        rgl_booking_number,
        place_of_loading
      FROM orders
      WHERE id = $1
      `,
      [numericId],
    );

    if (!orderResult.rowCount) {
      return res.status(404).json({
        error: "Order not found",
      });
    }

    const containerDetailsSub = `
      COALESCE(
        (
          SELECT json_agg(
            json_build_object(
              'assign_total_box',
              COALESCE(elem->>'assign_total_box', '0'),

              'assign_weight',
              COALESCE(elem->>'assign_weight', '0'),

              'container',
              json_build_object(
                'cid',
                (elem->'container'->>'cid')::int,

                'container_number',
                COALESCE(
                  cm.container_number,
                  elem->'container'->>'container_number',
                  ''
                )
              )
            )
          )
          FROM jsonb_array_elements(
            COALESCE(oi.container_details, '[]'::jsonb)
          ) elem

          LEFT JOIN container_master cm
            ON cm.cid = (elem->'container'->>'cid')::int

          WHERE (elem->'container'->>'cid') ~ '^[0-9]+$'
        ),
        '[]'::json
      )
    `;

    const receiversResult = await client.query(
      `
      SELECT
        r.id,
        r.receiver_name,
        r.receiver_contact,
        r.receiver_email,

        COALESCE(r.total_number,0)::int AS total_number,

        (
          SELECT json_agg(
            json_build_object(
              'id', oi.id,

              'category',
              COALESCE(oi.category,''),

              'deliveryAddress',
              COALESCE(oi.delivery_address,''),

              'totalNumber',
              COALESCE(oi.total_number,0)::int,

              'weight',
              COALESCE(oi.weight,0)::numeric,

              'remainingItems',
              GREATEST(
                0,
                COALESCE(oi.total_number,0)::int -
                COALESCE(
                  (
                    SELECT SUM(
                      (cd->>'assign_total_box')::int
                    )
                    FROM jsonb_array_elements(
                      COALESCE(
                        oi.container_details,
                        '[]'::jsonb
                      )
                    ) cd
                  ),
                  0
                )
              ),

              'containerDetails',
              ${containerDetailsSub}
            )
            ORDER BY oi.id
          )
          FROM order_items oi
          WHERE oi.receiver_id = r.id
        ) AS shippingdetails

      FROM receivers r
      WHERE r.order_id = $1
      ORDER BY r.id
      `,
      [numericId],
    );

    return res.status(200).json({
      id: orderResult.rows[0].id,
      booking_ref: orderResult.rows[0].booking_ref,
      rgl_booking_number: orderResult.rows[0].rgl_booking_number,
      place_of_loading: orderResult.rows[0].place_of_loading,
      receivers: receiversResult.rows.map((r) => ({
        ...r,
        shippingdetails: r.shippingdetails || [],
      })),
    });
  } catch (err) {
    console.error("getAssignedOrderById:", err);

    return res.status(500).json({
      error: "Failed to fetch assigned order",
      details: err.message,
    });
  } finally {
    if (client) client.release();
  }
};

function normalizeReceiver(row) {
  const kycApproved = row.receiver_kyc_status === "approved";
  const dropOff = (row.drop_off_details || [])[0] || {};
  return {
    id: row.id,
    receiverName: kycApproved
      ? row.receiver_kyc_name
      : row.receiver_customer_name || row.receiver_name || "",
    receiverContact: kycApproved
      ? row.receiver_kyc_phone
      : row.receiver_customer_phone || row.receiver_contact || "",
    receiverAddress: kycApproved
      ? row.receiver_kyc_address
      : row.receiver_customer_address || row.receiver_address || "",
    receiverEmail: kycApproved
      ? row.receiver_kyc_email
      : row.receiver_customer_email || row.receiver_email || "",
    receiverMarksAndNumber: row.receiver_marks_and_number,
    receiver_marks_and_number: row.receiver_marks_and_number || "",
    kycApproved,
    emiratesId: row.receiver_emirates_id || "",
    passportNumber: row.receiver_passport_number || "",
    tradeLicense: row.receiver_trade_license || "",
    signatureUrl: row.receiver_signature_url || "",
    containers: (() => {
      try {
        return typeof row.containers === "string"
          ? JSON.parse(row.containers)
          : row.containers || [];
      } catch {
        return [];
      }
    })(),
    shippingdetails: row.shippingdetails || [],
    drop_off_details: row.drop_off_details || [],
    truck_number: dropOff.plate_no || "",
    plate_no: dropOff.plate_no || "",
    drop_method: dropOff.drop_method || "",
    dropoff_name: dropOff.dropoff_name || "",
    drop_off_mobile: dropOff.drop_off_mobile || "",
    drop_date: dropOff.drop_date || "",
  };
}

export async function getPdfData(req, res) {
  let client;
  try {
    const orderId = parseInt(req.params.orderId, 10);
    if (isNaN(orderId) || orderId <= 0) {
      return res.status(400).json({ error: "Invalid order ID" });
    }

    const KYC_LATERAL = (refColumn) => `
      LEFT JOIN LATERAL (
        SELECT
          kf.id,
          kf.status,
          kf.name,
          kf.email,
          kf.phone,
          kf.address,
          kf.emirates_id,
          kf.passport_number,
          kf.trade_license,
          kf.signature_url
        FROM kyc_form kf
        WHERE kf.customer_ref = ${refColumn}
          AND kf.status = 'approved'
        ORDER BY kf.created_at DESC
        LIMIT 1
      ) kyc ON TRUE
    `;

    const CUSTOMER_LATERAL = (refColumn) => `
      LEFT JOIN customers cust ON cust.zoho_id = ${refColumn}
    `;

    const RECEIVERS_QUERY = `
      SELECT
        r.id, r.order_id,
        r.receiver_name, r.receiver_contact, r.receiver_address, r.receiver_email, r.receiver_marks_and_number as marksAndNumber, r.receiver_marks_and_number,
        r.receiver_ref,
        r.containers,
        sd_full.shippingdetails,
        kyc.status           AS receiver_kyc_status,
        kyc.name             AS receiver_kyc_name,
        kyc.email            AS receiver_kyc_email,
        kyc.phone            AS receiver_kyc_phone,
        kyc.address          AS receiver_kyc_address,
        kyc.emirates_id      AS receiver_emirates_id,
        kyc.passport_number  AS receiver_passport_number,
        kyc.trade_license    AS receiver_trade_license,
        kyc.signature_url    AS receiver_signature_url,
        cust.contact_name    AS receiver_customer_name,
        cust.email           AS receiver_customer_email,
        cust.phone_number    AS receiver_customer_phone,
        cust.address         AS receiver_customer_address
      FROM receivers r
      LEFT JOIN LATERAL (
        SELECT json_agg(
          json_build_object(
            'id', oi.id,
            'category', COALESCE(oi.category, ''),
            'subcategory', COALESCE(oi.subcategory, ''),
            'itemName', COALESCE(NULLIF(oi.subcategory, ''), oi.category, ''),
            'totalNumber', COALESCE(oi.total_number, 0)::int,
            'weight', COALESCE(oi.weight, 0)::numeric,
            'itemRef', COALESCE(oi.item_ref, ''),
            'status', COALESCE(oi.status, ''),
            'consignmentStatus', COALESCE(oi.consignment_status, ''),
            'trackingEta', TO_CHAR(ot.eta, 'YYYY-MM-DD'),
            'containerAssignments', COALESCE(cah_agg.assignments, '[]'::json),
            'containerDetails', COALESCE(cah_agg.legacy_shape, '[]'::json)
          ) ORDER BY oi.id
        ) AS shippingdetails
        FROM order_items oi
        LEFT JOIN LATERAL (
          SELECT eta FROM order_tracking t
          WHERE t.receiver_id = r.id AND t.item_ref = oi.item_ref
          ORDER BY t.created_time DESC LIMIT 1
        ) ot ON TRUE
        LEFT JOIN LATERAL (
          SELECT
            json_agg(
              json_build_object(
                'container_number', COALESCE(cm.container_number, cah.container_number, ''),
                'cid', cah.cid,
                'assigned_qty', COALESCE(cah.assigned_qty, 0)::int,
                'assigned_weight_kg', COALESCE(cah.assigned_weight_kg, 0)::numeric,
                'status', cah.status,
                'action_type', cah.action_type,
                'created_at', cah.created_at
              ) ORDER BY cah.id
            ) AS assignments,
            json_agg(
              json_build_object(
                'container', json_build_object(
                  'cid', cah.cid,
                  'container_number', COALESCE(cm.container_number, cah.container_number, ''),
                  'size', cm.container_size,
                  'containerType', cm.container_type
                ),
                'total_number', COALESCE(cah.assigned_qty, 0)::int,
                'assign_weight', COALESCE(cah.assigned_weight_kg, 0)::text,
                'assign_total_box', COALESCE(cah.assigned_qty, 0)::int,
                'status', cah.status
              ) ORDER BY cah.id
            ) AS legacy_shape
          FROM container_assignment_history cah
          LEFT JOIN container_master cm ON cm.cid = cah.cid
          WHERE cah.detail_id = oi.id
            AND cah.action_type = 'ASSIGN'
        ) cah_agg ON TRUE
        WHERE oi.receiver_id = r.id
      ) sd_full ON TRUE
      ${KYC_LATERAL("r.receiver_ref")}
      ${CUSTOMER_LATERAL("r.receiver_ref")}
      WHERE r.order_id = $1
      ORDER BY r.id
    `;

    const DROPOFF_QUERY = `
      SELECT receiver_id, json_agg(
        json_build_object(
          'drop_method', drop_method, 'dropoff_name', dropoff_name,
          'drop_off_mobile', drop_off_mobile, 'plate_no', plate_no,
          'drop_date', TO_CHAR(drop_date, 'YYYY-MM-DD')
        ) ORDER BY id
      ) AS drop_off_details
      FROM drop_off_details WHERE order_id = $1 GROUP BY receiver_id
    `;

    const CONSIGNMENT_QUERY = `
      SELECT
        c.id,
        c.consignment_number,
        c.shipper,
        c.shipper_address,
        tp_shipper.contact_phone AS shipper_contact,
        c.consignee,
        c.consignee_address,
        tp_consignee.contact_phone AS consignee_contact,
        c.voyage,
        v.name AS vessel_name,
        c.shipping_line_name,
        c.gross_weight,
        c.containers,
        c.seal_no,
        c.customs_crn
      FROM consignments c
      LEFT JOIN third_parties tp_shipper ON tp_shipper.id = c.shipper_id
      LEFT JOIN third_parties tp_consignee ON tp_consignee.id = c.consignee_id
      LEFT JOIN vessels v ON v.id = c.vessel
      WHERE c.id IN (
        SELECT consignment_id FROM (
          SELECT DISTINCT ON (detail_id, cid, consignment_id)
            consignment_id, action_type
          FROM container_assignment_history
          WHERE order_id = $1 AND consignment_id IS NOT NULL
          ORDER BY detail_id, cid, consignment_id, id DESC
        ) x
        WHERE action_type = 'ASSIGN'
      )
      ORDER BY c.id
    `;
    client = await pool.connect();

    const orderResult = await client.query(
      `
    SELECT
      o.id, o.booking_ref, o.rgl_booking_number, o.status, o.transport_type,
      o.place_of_loading, o.final_destination, o.place_of_delivery,
      o.truck_number, o.created_at,
      s.sender_name, s.sender_contact, s.sender_address, s.sender_email, s.sender_ref,
      kyc.status           AS sender_kyc_status,
      kyc.name             AS sender_kyc_name,
      kyc.email            AS sender_kyc_email,
      kyc.phone            AS sender_kyc_phone,
      kyc.address          AS sender_kyc_address,
      kyc.emirates_id      AS sender_emirates_id,
      kyc.passport_number  AS sender_passport_number,
      kyc.trade_license    AS sender_trade_license,
      kyc.signature_url    AS sender_signature_url,
      cust.contact_name    AS sender_customer_name,
      cust.email           AS sender_customer_email,
      cust.phone_number    AS sender_customer_phone,
      cust.address         AS sender_customer_address
    FROM orders o
    LEFT JOIN senders s ON o.id = s.order_id
    ${KYC_LATERAL("s.sender_ref")}
    ${CUSTOMER_LATERAL("s.sender_ref")}
    WHERE o.id = $1
  `,
      [orderId],
    );

    if (orderResult.rowCount === 0) {
      return res.status(404).json({ error: "Order not found" });
    }
    const orderRow = orderResult.rows[0];

    const [receiversResult, dropOffResult, consignmentResult, mblIdsResult] =
      await Promise.all([
        client.query(RECEIVERS_QUERY, [orderId]),
        client.query(DROPOFF_QUERY, [orderId]),
        client.query(CONSIGNMENT_QUERY, [orderId]),
        client.query(
          `
          SELECT DISTINCT consignment_id
          FROM (
            SELECT DISTINCT ON (detail_id, cid, consignment_id)
              consignment_id, action_type
            FROM container_assignment_history
            WHERE order_id = $1 AND consignment_id IS NOT NULL
            ORDER BY detail_id, cid, consignment_id, id DESC
          ) x
          WHERE action_type = 'ASSIGN'
          ORDER BY consignment_id
          `,
          [orderId],
        ),
      ]);

    const dropOffMap = new Map(
      dropOffResult.rows.map((r) => [r.receiver_id, r.drop_off_details || []]),
    );

    const receivers = receiversResult.rows.map((row) =>
      normalizeReceiver({
        ...row,
        drop_off_details: dropOffMap.get(row.id) || [],
      }),
    );

    const mapConsignment = (c) => ({
      id: c.id,
      consignment_number: c.consignment_number,
      gross_weight: c.gross_weight,
      vessel: c.vessel_name || "",
      voyage: c.voyage || "",
      shipping_line_name: c.shipping_line_name || "",
      seal_no: c.seal_no || "",
      customs_crn: c.customs_crn || "",
      containers: (c.containers || []).map(
        (ct) => ct.containerNo || ct.container_number || "",
      ),
      shipper: {
        company_name: c.shipper || "",
        address: c.shipper_address || "",
        contact_phone: c.shipper_contact || "",
      },
      consignee: {
        company_name: c.consignee || "",
        address: c.consignee_address || "",
        contact_phone: c.consignee_contact || "",
      },
    });

    const consignments = consignmentResult.rows.map(mapConsignment);
    const consignment = consignments[0] || null;

    const senderKycApproved = orderRow.sender_kyc_status === "approved";

    const sender = {
      name: senderKycApproved
        ? orderRow.sender_kyc_name
        : orderRow.sender_customer_name || orderRow.sender_name || "",
      email: senderKycApproved
        ? orderRow.sender_kyc_email
        : orderRow.sender_customer_email || orderRow.sender_email || "",
      contact: senderKycApproved
        ? orderRow.sender_kyc_phone
        : orderRow.sender_customer_phone || orderRow.sender_contact || "",
      address: senderKycApproved
        ? orderRow.sender_kyc_address
        : orderRow.sender_customer_address || orderRow.sender_address || "",
      ref: orderRow.sender_ref,
      kycApproved: senderKycApproved,
      emiratesId: orderRow.sender_emirates_id || "",
      passportNumber: orderRow.sender_passport_number || "",
      tradeLicense: orderRow.sender_trade_license || "",
      signatureUrl: orderRow.sender_signature_url || "",
    };

    const topDropOff = receivers[0]?.drop_off_details?.[0] || {};

    res.json({
      id: orderRow.id,
      booking_ref: orderRow.booking_ref,
      rgl_booking_number: orderRow.rgl_booking_number,
      status: orderRow.status,
      transport_type: orderRow.transport_type,
      place_of_loading: orderRow.place_of_loading,
      final_destination: orderRow.final_destination,
      place_of_delivery: orderRow.place_of_delivery,
      created_at: orderRow.created_at,
      drop_method: topDropOff.drop_method || "",
      dropoff_name: topDropOff.dropoff_name || "",
      drop_off_mobile: topDropOff.drop_off_mobile || "",
      truck_number: topDropOff.plate_no || "",
      plate_no: topDropOff.plate_no || "",
      drop_date: topDropOff.drop_date || "",
      sender,
      receivers,
      consignment,
      consignments,
      mbl_consignment_ids: mblIdsResult.rows.map((r) => r.consignment_id),
    });
  } catch (err) {
    console.error("Error in getPdfData:", err);
    res.status(500).json({
      error: "Failed to fetch PDF data",
      details: err.message,
    });
  } finally {
    if (client) client.release();
  }
}

export async function getMblData(req, res) {
  const id = parseInt(req.params.consignmentId, 10);
  if (isNaN(id) || id <= 0) {
    return res.status(400).json({ error: "Invalid consignment ID" });
  }
  let client;
  try {
    client = await pool.connect();

    const latest = `
      SELECT DISTINCT ON (h.detail_id, h.cid)
        h.detail_id, h.cid, h.assigned_qty, h.assigned_weight_kg, h.action_type
      FROM container_assignment_history h
      WHERE h.consignment_id = $1
      ORDER BY h.detail_id, h.cid, h.id DESC
    `;

    const consignmentRes = await client.query(
      `
      SELECT
        c.id, c.consignment_number, c.status, c.eform,
        TO_CHAR(c.eform_date, 'YYYY-MM-DD') AS eform_date,
        c.origin, c.destination, c.voyage, c.shipping_line_name, c.seal_no,
        c.payment_type, c.customs_crn, c.gross_weight, c.net_weight,
        c.shipper, c.shipper_address, c.consignee, c.consignee_address,
        v.name AS vessel_name,
        tps.contact_phone AS shipper_contact,
        tpc.contact_phone AS consignee_contact
      FROM consignments c
      LEFT JOIN vessels v ON v.id = c.vessel
      LEFT JOIN third_parties tps ON tps.id = c.shipper_id
      LEFT JOIN third_parties tpc ON tpc.id = c.consignee_id
      WHERE c.id = $1
      `,
      [id],
    );
    if (consignmentRes.rowCount === 0) {
      return res.status(404).json({ error: "Consignment not found" });
    }

    const [linesRes, ordersRes] = await Promise.all([
      client.query(
        `
        WITH latest AS (${latest})
        SELECT
          cm.cid, cm.container_number, cm.container_size, cm.container_type,
          oi.id AS item_id,
          o.id AS order_id, o.rgl_booking_number, o.booking_ref,
          oi.category, oi.subcategory, oi.type,
          r.receiver_marks_and_number AS marks,
          SUM(l.assigned_qty)::int AS pkgs,
          SUM(l.assigned_weight_kg)::numeric AS weight
        FROM latest l
        JOIN order_items oi ON oi.id = l.detail_id
        LEFT JOIN receivers r ON r.id = oi.receiver_id
        JOIN orders o ON o.id = oi.order_id
        JOIN container_master cm ON cm.cid = l.cid
        WHERE l.action_type = 'ASSIGN'
        GROUP BY cm.cid, cm.container_number, cm.container_size, cm.container_type,
                 oi.id, o.id, o.rgl_booking_number, o.booking_ref,
                 oi.category, oi.subcategory, oi.type,
                 r.receiver_marks_and_number
        ORDER BY cm.container_number, o.id, oi.id
        `,
        [id],
      ),
      client.query(
        `
        WITH latest AS (${latest})
        SELECT DISTINCT o.id, o.booking_ref, o.rgl_booking_number
        FROM latest l
        JOIN order_items oi ON oi.id = l.detail_id
        JOIN orders o ON o.id = oi.order_id
        WHERE l.action_type = 'ASSIGN'
        ORDER BY o.id
        `,
        [id],
      ),
    ]);

    const orderIds = ordersRes.rows.map((o) => o.id);
    const etdRes = orderIds.length
      ? await client.query(
          `SELECT TO_CHAR(MIN(t.etd), 'YYYY-MM-DD') AS etd
           FROM order_tracking t WHERE t.order_id = ANY($1::int[])`,
          [orderIds],
        )
      : { rows: [{ etd: null }] };
    const trucksRes = orderIds.length
      ? await client.query(
          `SELECT DISTINCT plate_no FROM drop_off_details
           WHERE order_id = ANY($1::int[]) AND plate_no IS NOT NULL AND plate_no <> ''
           ORDER BY plate_no`,
          [orderIds],
        )
      : { rows: [] };

    const containerMap = new Map();
    linesRes.rows.forEach((r) => {
      if (!containerMap.has(r.cid)) {
        containerMap.set(r.cid, {
          cid: r.cid,
          container_number: r.container_number,
          size: r.container_size || "",
          type: r.container_type || "",
          pkgs: 0,
          weight: 0,
          items: [],
        });
      }
      const c = containerMap.get(r.cid);
      const pkgs = Number(r.pkgs) || 0;
      const weight = Number(r.weight) || 0;
      c.pkgs += pkgs;
      c.weight += weight;
      c.items.push({
        item_id: r.item_id,
        order_id: r.order_id,
        order_no: r.rgl_booking_number || r.booking_ref || "",
        category: r.category || "",
        subcategory: r.subcategory || "",
        type: r.type || "",
        marks: r.marks || "",
        pkgs,
        weight,
      });
    });

    const containers = [...containerMap.values()];

    res.json({
      consignment: consignmentRes.rows[0],
      containers,
      orders: ordersRes.rows,
      totals: {
        containers: containers.length,
        pkgs: containers.reduce((s, c) => s + c.pkgs, 0),
        weight: containers.reduce((s, c) => s + c.weight, 0),
      },
      shipped_on_board: etdRes.rows[0]?.etd || "",
      trucks: trucksRes.rows.map((r) => r.plate_no),
    });
  } catch (err) {
    console.error("Error in getMblData:", err);
    res.status(500).json({
      error: "Failed to fetch MBL data",
      details: err.message,
    });
  } finally {
    if (client) client.release();
  }
}

export const getOrderTracking = async (req, res) => {
  try {
    const { rows } = await pool.query(`
      SELECT 
        ot.*,
        o.rgl_booking_number,
        o.booking_ref,
        cm.container_number,
        con.consignment_number,
        m.name as module
      FROM order_tracking ot
      LEFT JOIN orders o ON o.id = ot.order_id
      LEFT JOIN container_master cm ON cm.cid = ot.container_id
      LEFT JOIN consignments con ON con.id = ot.consignment_id
      LEFT JOIN modules m ON m.id = ot.module_id
      ORDER BY ot.created_time DESC
    `);

    if (rows.length === 0) {
      logger.warn("No Tracking Data Found");
      return res.status(404).json({
        success: false,
        message: "No Tracking data found",
      });
    }

    return res.status(200).json({
      success: true,
      rows,
    });
  } catch (error) {
    logger.error("Failed to get order tracking", { error });
    return res.status(500).json({
      success: false,
      message: "Something went wrong",
    });
  }
};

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

    // Every item being collected must belong to this order and be collectable.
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

    // Any collection (partial or full) moves the collected items to Shipment Delivered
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

export const listBookingFormsForImport = async (req, res) => {
  try {
    const { rows } = await pool.query(`
      SELECT
        bc.id,
        bc.form_id,
        bc.mode,
        bc.subject,
        bc.message,
        bc.total_qty,
        bc.total_weight,
        bc.created_at,
        bc.imported_order_id,
        o.rgl_booking_number AS imported_rgl_booking_number,
        row_to_json(c.*) AS company,
        COALESCE(
          json_agg(DISTINCT jsonb_build_object(
            'id', s.id, 'name', s.name, 'email', s.email,
            'phone', s.phone, 'address', s.address,
            'booking_submitted_at', CASE WHEN a_s.signing_party_id IS NULL THEN s.booking_submitted_at
                                         WHEN a_s.approved THEN a_s.reviewed_at END,
            'signature_url', CASE WHEN a_s.signing_party_id IS NULL THEN sub_s.signature_url
                                  WHEN a_s.approved THEN COALESCE(a_s.final_url, 'signed-electronically') END,
            'form_url', COALESCE(sub_s.form_url, a_s.final_url)
          )) FILTER (WHERE s.id IS NOT NULL), '[]'
        ) AS senders,
        COALESCE(
          json_agg(DISTINCT jsonb_build_object(
            'id', r.id, 'name', r.name, 'email', r.email,
            'phone', r.phone, 'address', r.address,
            'booking_submitted_at', CASE WHEN a_r.signing_party_id IS NULL THEN r.booking_submitted_at
                                         WHEN a_r.approved THEN a_r.reviewed_at END,
            'signature_url', CASE WHEN a_r.signing_party_id IS NULL THEN sub_r.signature_url
                                  WHEN a_r.approved THEN COALESCE(a_r.final_url, 'signed-electronically') END,
            'form_url', COALESCE(sub_r.form_url, a_r.final_url)
          )) FILTER (WHERE r.id IS NOT NULL), '[]'
        ) AS receivers
      FROM booking_confirmations bc
      JOIN companies c ON c.id = bc.company_id
      LEFT JOIN orders o ON o.id = bc.imported_order_id
      LEFT JOIN booking_confirmation_senders s ON s.booking_form_id = bc.id
      LEFT JOIN booking_confirmation_receivers r ON r.booking_form_id = bc.id
      LEFT JOIN booking_confirmation_submissions sub_s
        ON sub_s.form_submitter_id = s.id AND sub_s.participant_type = 'sender'
      LEFT JOIN booking_confirmation_submissions sub_r
        ON sub_r.form_submitter_id = r.id AND sub_r.participant_type = 'receiver'
      LEFT JOIN booking_party_approvals a_s
        ON a_s.party_type = 'sender' AND a_s.party_id = s.id
      LEFT JOIN booking_party_approvals a_r
        ON a_r.party_type = 'receiver' AND a_r.party_id = r.id
      GROUP BY bc.id, c.id, o.id
      ORDER BY bc.created_at DESC
    `);
    return res.json(rows);
  } catch (err) {
    console.error("listBookingFormsForImport error:", err);
    return res.status(500).json({ error: "Failed to fetch booking forms" });
  }
};

export const getBookingFormForImport = async (req, res) => {
  const { bookingFormId } = req.params;
  try {
    const bcRes = await pool.query(
      `SELECT bc.*, row_to_json(c.*) AS company
       FROM booking_confirmations bc
       JOIN companies c ON c.id = bc.company_id
       WHERE bc.id = $1`,
      [bookingFormId],
    );
    if (!bcRes.rows.length) return res.status(404).json({ error: "Not found" });
    const bc = bcRes.rows[0];

    if (bc.imported_order_id) {
      return res.status(409).json({
        error: "This booking form has already been imported into an order",
      });
    }

    const sendersRes = await pool.query(
      `SELECT s.id, s.name, s.email, s.phone, s.address,
              CASE WHEN a.signing_party_id IS NULL THEN s.booking_submitted_at
                   WHEN a.approved THEN a.reviewed_at END AS booking_submitted_at
         FROM booking_confirmation_senders s
         LEFT JOIN booking_party_approvals a ON a.party_type = 'sender' AND a.party_id = s.id
        WHERE s.booking_form_id = $1`,
      [bookingFormId],
    );
    const receiversRes = await pool.query(
      `SELECT r.id, r.name, r.email, r.phone, r.address, r.company_name,
              CASE WHEN a.signing_party_id IS NULL THEN r.booking_submitted_at
                   WHEN a.approved THEN a.reviewed_at END AS booking_submitted_at
         FROM booking_confirmation_receivers r
         LEFT JOIN booking_party_approvals a ON a.party_type = 'receiver' AND a.party_id = r.id
        WHERE r.booking_form_id = $1`,
      [bookingFormId],
    );

    if (!sendersRes.rows.some((s) => s.booking_submitted_at)) {
      return res.status(400).json({
        error:
          "The sender must submit the form (and have it approved, if sent for signature) before importing",
      });
    }

    const itemsRes = await pool.query(
      `SELECT id, category, subcategory, type, qty, weight, place_of_loading, place_of_destination,
              place_of_loading_id, place_of_destination_id
        FROM booking_confirmation_items
        WHERE booking_form_id = $1
        ORDER BY id ASC`,
      [bookingFormId],
    );

    const submitterIds = [
      ...sendersRes.rows.map((s) => s.id),
      ...receiversRes.rows.map((r) => r.id),
    ];
    let formUrl = null;
    if (submitterIds.length) {
      const urlRes = await pool.query(
        `SELECT form_url FROM booking_confirmation_submissions
         WHERE form_submitter_id = ANY($1::int[]) AND form_url IS NOT NULL
         ORDER BY submitted_at DESC LIMIT 1`,
        [submitterIds],
      );
      formUrl = urlRes.rows[0]?.form_url || null;
      if (!formUrl) {
        const signedRes = await pool.query(
          `SELECT final_url FROM booking_party_approvals
            WHERE final_url IS NOT NULL
              AND ((party_type = 'sender'   AND party_id = ANY($1::int[]))
                OR (party_type = 'receiver' AND party_id = ANY($2::int[])))
            ORDER BY reviewed_at DESC NULLS LAST LIMIT 1`,
          [
            sendersRes.rows.map((s) => s.id),
            receiversRes.rows.map((r) => r.id),
          ],
        );
        formUrl = signedRes.rows[0]?.final_url || null;
      }
    }

    return res.json({
      formUrl,
      orderData: {
        subject: bc.subject,
        message: bc.message,
        total_qty: bc.total_qty,
        total_weight: bc.total_weight,
        senders: sendersRes.rows,
        receivers: receiversRes.rows,
        items: itemsRes.rows,
      },
    });
  } catch (err) {
    console.error("getBookingFormForImport error:", err);
    return res
      .status(500)
      .json({ error: "Failed to fetch booking form detail" });
  }
};

export async function getPublicOrderTracking(req, res) {
  const { ref } = req.params;

  if (!ref || typeof ref !== "string" || ref.trim() === "") {
    return res.status(400).json({
      success: false,
      message: "Tracking ID is required",
    });
  }

  const trackingId = ref.trim().toUpperCase();

  try {
    const resolved = await resolveOrderByTrackingId(trackingId);
    if (!resolved) {
      return res.status(404).json({
        success: false,
        message: `No order found for tracking ID "${trackingId}"`,
      });
    }

    const assignedRows = `
      SELECT x.* FROM (
        SELECT DISTINCT ON (h.cid, h.consignment_id)
          h.cid, h.consignment_id, h.assigned_qty, h.assigned_weight_kg, h.action_type
        FROM container_assignment_history h
        WHERE h.detail_id = oi.id
        ORDER BY h.cid, h.consignment_id, h.id DESC
      ) x
      WHERE x.action_type = 'ASSIGN'
    `;

    const shippingDetailsAgg = `
      (SELECT COALESCE(jsonb_agg(
        jsonb_build_object(
          'id',            oi.id,
          'totalNumber',   COALESCE(oi.total_number, 0),
          'weight',        COALESCE(oi.weight, 0),
          'type',          oi.type,
          'assignedQty',   COALESCE(oi.assigned_boxes, 0),
          'assignedWeight', COALESCE((
            SELECT SUM(ar2.assigned_weight_kg)
            FROM (${assignedRows}) ar2
          ), 0),
          'status',        COALESCE(lt.status, oi.status, 'Created'),
          'lastUpdated',   lt.created_time,
          'eta',           lt_eta.eta,
          'status_history', COALESCE((
            SELECT jsonb_agg(jsonb_build_object(
              'status', d.status,
              'time',   d.created_time
            ) ORDER BY d.created_time DESC, d.id DESC)
            FROM (
              SELECT DISTINCT ON (ot.status)
                ot.id, ot.status, ot.created_time
              FROM order_tracking ot
              WHERE ot.item_ref = oi.item_ref AND ot.order_id = o.id
              ORDER BY ot.status, ot.created_time DESC, ot.id DESC
            ) d
          ), '[]'::jsonb),
          'shipments', COALESCE((
            SELECT jsonb_agg(jsonb_build_object(
              'qty',     ar.assigned_qty,
              'weight',  ar.assigned_weight_kg,
              'status',  COALESCE(ls.status, 'Created'),
              'eta',     ls.eta,
              'history', COALESCE((
                SELECT jsonb_agg(jsonb_build_object(
                  'status', d.status,
                  'time',   d.created_time
                ) ORDER BY d.created_time, d.id)
                FROM (
                  SELECT DISTINCT ON (h.status)
                    h.id, h.status, h.created_time
                  FROM order_tracking h
                  WHERE h.order_id = o.id
                    AND h.item_ref = oi.item_ref
                    AND (h.container_id = ar.cid OR h.container_id IS NULL)
                  ORDER BY h.status, h.created_time DESC, h.id DESC
                ) d
              ), '[]'::jsonb)
            ) ORDER BY ar.cid)
            FROM (${assignedRows}) ar
            LEFT JOIN LATERAL (
              SELECT t.status, t.eta
              FROM order_tracking t
              WHERE t.order_id = o.id
                AND t.item_ref = oi.item_ref
                AND (t.container_id = ar.cid OR t.container_id IS NULL)
              ORDER BY (t.container_id IS NOT NULL) DESC, t.created_time DESC, t.id DESC
              LIMIT 1
            ) ls ON true
          ), '[]'::jsonb)
        ) ORDER BY oi.id
      ), '[]'::jsonb)
      FROM order_items oi
      LEFT JOIN LATERAL (
        SELECT ot.created_time, ot.status
        FROM order_tracking ot
        WHERE ot.item_ref = oi.item_ref AND ot.order_id = o.id
        ORDER BY ot.created_time DESC, ot.id DESC
        LIMIT 1
      ) lt ON true
      LEFT JOIN LATERAL (
        SELECT ot.eta
        FROM order_tracking ot
        WHERE ot.item_ref = oi.item_ref AND ot.order_id = o.id AND ot.eta IS NOT NULL
        ORDER BY ot.created_time DESC, ot.id DESC
        LIMIT 1
      ) lt_eta ON true
      WHERE oi.receiver_id = r.id
        AND oi.order_id = o.id)
    `;

    const query = `
      SELECT
        o.id AS order_id,
        o.tracking_id,
        o.booking_ref,
        o.rgl_booking_number,
        o.created_at,
        COALESCE(NULLIF(TRIM(pol.port), ''), pol.name) AS pol_name,
        COALESCE(NULLIF(TRIM(pod.port), ''), pod.name) AS pod_name,
        t.transport_type,
        (SELECT COALESCE(jsonb_agg(r_full ORDER BY r_full.id), '[]'::jsonb)
         FROM (
           SELECT
             r.id,
             r.receiver_name    AS "receiverName",
             r.receiver_address AS "receiverAddress",
             ${shippingDetailsAgg} AS "shippingDetails"
           FROM receivers r
           WHERE r.order_id = o.id
         ) r_full) AS receivers
      FROM orders o
      LEFT JOIN transport_details t ON t.order_id = o.id
      LEFT JOIN places pol ON pol.id = o.place_of_loading
      LEFT JOIN places pod ON pod.id = o.place_of_delivery
      WHERE o.id = $1
      LIMIT 1
    `;

    const { rows } = await pool.query(query, [resolved.orderId]);

    if (rows.length === 0) {
      return res.status(404).json({
        success: false,
        message: `No order found for tracking ID "${trackingId}"`,
      });
    }

    const row = rows[0];

    res.json({
      success: true,
      data: {
        id: row.order_id,
        tracking_id: row.tracking_id,
        booking_ref: row.booking_ref,
        rgl_booking_number: row.rgl_booking_number || row.booking_ref,
        created_at: row.created_at,
        place_of_loading: row.pol_name || null,
        place_of_delivery: row.pod_name || null,
        transport_type: row.transport_type || null,
        receivers: row.receivers || [],
        lookup: { via: resolved.via, sheetPart: resolved.sheetPart },
      },
    });
  } catch (err) {
    console.error("getPublicOrderTracking error:", err.stack || err);
    res.status(500).json({
      success: false,
      message: "Failed to fetch order details",
      details: process.env.NODE_ENV === "development" ? err.message : undefined,
    });
  }
}

// Full Run
// export async function syncOrderTrackingIds(req, res) {
//   const input = Array.isArray(req.body?.rows) ? req.body.rows : [];
//   if (!input.length) {
//     return res
//       .status(400)
//       .json({ success: false, message: "rows[] is required" });
//   }

//   const groups = new Map();
//   for (const r of input) {
//     const refId = String(r?.refId ?? "")
//       .trim()
//       .toUpperCase();
//     const orderNo = String(r?.orderNo ?? "")
//       .trim()
//       .toUpperCase();
//     if (!refId || !orderNo) continue;
//     const m = /^(\d+)([A-Z])?$/.exec(orderNo);
//     const base = m ? m[1] : orderNo;
//     const suffix = m?.[2] || "";
//     if (!groups.has(base)) groups.set(base, []);
//     groups.get(base).push({ refId, orderNo, suffix });
//   }

//   const result = {
//     updated: 0,
//     unchanged: 0,
//     mapInserted: 0,
//     mapUpdated: 0,
//     unmatched: [],
//     conflicts: [],
//   };

//   const client = await pool.connect();
//   try {
//     await client.query("BEGIN");

//     for (const [base, parts] of groups) {
//       const { rows: orderRows } = await client.query(
//         `SELECT id, tracking_id FROM orders WHERE TRIM(rgl_booking_number) = $1`,
//         [base],
//       );
//       if (orderRows.length === 0) {
//         result.unmatched.push(base);
//         continue;
//       }
//       if (orderRows.length > 1) {
//         result.conflicts.push({
//           orderNo: base,
//           reason: `${orderRows.length} orders share this form number`,
//         });
//         continue;
//       }
//       const order = orderRows[0];

//       const sorted = [...parts].sort((a, b) =>
//         a.suffix.localeCompare(b.suffix),
//       );
//       const primary = sorted[0];

//       const { rows: clash } = await client.query(
//         `SELECT id, rgl_booking_number FROM orders
//           WHERE UPPER(TRIM(tracking_id)) = $1 AND id <> $2 LIMIT 1`,
//         [primary.refId, order.id],
//       );
//       if (clash.length) {
//         result.conflicts.push({
//           orderNo: primary.orderNo,
//           reason: `${primary.refId} is already used by order ${clash[0].rgl_booking_number}`,
//         });
//         continue;
//       }

//       for (const p of parts.filter((x) => x.suffix)) {
//         const { rows: existing } = await client.query(
//           `SELECT id, tracking_id FROM order_tracking_map
//             WHERE UPPER(TRIM(form_number)) = $1`,
//           [p.orderNo],
//         );
//         if (existing.length === 0) {
//           await client.query(
//             `INSERT INTO order_tracking_map (form_number, tracking_id) VALUES ($1, $2)`,
//             [p.orderNo, p.refId],
//           );
//           result.mapInserted++;
//         } else if (existing[0].tracking_id.trim().toUpperCase() !== p.refId) {
//           await client.query(
//             `UPDATE order_tracking_map SET tracking_id = $1 WHERE id = $2`,
//             [p.refId, existing[0].id],
//           );
//           result.mapUpdated++;
//         }
//       }

//       const current = (order.tracking_id || "").trim().toUpperCase();
//       if (current === primary.refId) {
//         result.unchanged++;
//       } else {
//         await client.query(`UPDATE orders SET tracking_id = $1 WHERE id = $2`, [
//           primary.refId,
//           order.id,
//         ]);
//         result.updated++;
//       }
//     }

//     await client.query("COMMIT");
//     return res.json({ success: true, ...result });
//   } catch (err) {
//     await client.query("ROLLBACK").catch(() => {});
//     console.error("syncOrderTrackingIds error:", err);
//     return res.status(500).json({
//       success: false,
//       message: "Failed to sync tracking IDs",
//       details: err.message,
//     });
//   } finally {
//     client.release();
//   }
// }

export async function syncOrderTrackingIds(req, res) {
  const input = Array.isArray(req.body?.rows) ? req.body.rows : [];
  if (!input.length) {
    return res
      .status(400)
      .json({ success: false, message: "rows[] is required" });
  }

  // 1) Group sheet rows by base form number (38829A / 38829B -> 38829)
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
