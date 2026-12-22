import { calculateETA } from "../../../services/orders/calculateEta.js";
import crypto from "crypto";
import pool from "../../../db/pool.js";
import { withUserAudit } from "../../../middleware/dbAudit.js";
import {
  cleanPartyIds,
  readPartyIds,
  syncPartyIdsToZoho,
  validatePartyIds,
} from "../../../services/orders/partyIds.js";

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

export function normalizeDate(dateStr) {
  if (!dateStr) return null;
  const date = new Date(dateStr);
  return isNaN(date.getTime()) ? null : date.toISOString().split("T")[0];
}

const parseStorageRate = (value) => {
  if (value === undefined || value === null || String(value).trim() === "") {
    return null;
  }
  const n = Number(value);
  return Number.isFinite(n) && n >= 0 ? n : null;
};

const parseStorageFreeDays = (value) => {
  if (value === undefined || value === null || String(value).trim() === "") {
    return null;
  }
  const n = parseInt(value, 10);
  return Number.isFinite(n) && n >= 0 ? n : null;
};

const resolveStatusEmailConfig = (rawConfig, statusRows) => {
  const names = new Map();
  const defaults = new Map();
  for (const row of statusRows) {
    const key = row.order_status.trim().toLowerCase();
    if (names.has(key)) continue;
    names.set(key, row.order_status);
    defaults.set(row.order_status, row.send_email === true);
  }

  let entries = [];
  try {
    const parsed = JSON.parse(rawConfig || "[]");
    if (Array.isArray(parsed)) entries = parsed;
  } catch {}

  const effective = new Map(defaults);
  for (const entry of entries) {
    const name = names.get(
      String(entry?.order_status ?? "")
        .trim()
        .toLowerCase(),
    );
    if (!name) continue;
    effective.set(
      name,
      entry.send_email === true || entry.send_email === "true",
    );
  }

  const isOverridden = [...effective].some(
    ([name, enabled]) => enabled !== defaults.get(name),
  );

  return { effective, overrides: isOverridden ? effective : new Map() };
};

const isOptedIn = (...values) =>
  !values.some((value) => value === false || value === "false");

const isAnyStatusEnabled = (statuses, emailMap) =>
  statuses.some((status) => emailMap.get(status) === true);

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

    const ownerIds = readPartyIds(b, ownerPrefix);
    const partyIdsList = shippingParties.map((p) =>
      readPartyIds(p, partyPrefix),
    );
    const partyLabel = partyPrefix === "sender" ? "Sender" : "Receiver";
    const idErrors = [
      ...validatePartyIds(
        ownerIds,
        ownerPrefix === "sender" ? "Sender" : "Receiver",
      ),
      ...partyIdsList.flatMap((ids, i) =>
        validatePartyIds(ids, `${partyLabel} ${i + 1}`),
      ),
    ];
    if (idErrors.length) {
      await client.query("ROLLBACK");
      return res.status(400).json({
        error: idErrors.join("; "),
        details: idErrors,
      });
    }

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
      `SELECT order_status, send_email FROM statuses
        WHERE status = true AND order_status IS NOT NULL
        ORDER BY sorting_number ASC`,
    );
    const { effective: sendEmailMap, overrides: orderStatusEmailConfig } =
      resolveStatusEmailConfig(b.status_email_config, statusEmailRes.rows);

    const orderTrackingId = await generateTrackingId(client, usedTrackingIds);

    const ordersResult = await withUserAudit(
      req,
      client,
      `INSERT INTO orders (
        booking_ref, status, rgl_booking_number, place_of_loading, point_of_origin,
        final_destination, place_of_delivery, order_remarks, attachments, tracking_id,
        storage_rate, storage_free_days
      ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)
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
        parseStorageRate(b.storage_rate),
        parseStorageFreeDays(b.storage_free_days),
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
        sender_ref, sender_remarks, sender_type, selected_sender_owner,
        cnic, emirates_id, passport_number
      ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)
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
        ownerIds.cnic || null,
        ownerIds.emiratesId || null,
        ownerIds.passport || null,
      ],
    );
    const senderId = senderResult.rows[0].id;
    const trackingData = [];
    const trackingRows = [];

    const ownerRequestedEmail = isOptedIn(b.send_email_notification);

    await client.query(`UPDATE senders SET email_opt_in = $1 WHERE id = $2`, [
      ownerRequestedEmail,
      senderId,
    ]);

    const itemStatuses = Object.values(itemsByParty)
      .flat()
      .map((it) => it.status || "Created");
    const ownerWantsEmail =
      ownerRequestedEmail && isAnyStatusEnabled(itemStatuses, sendEmailMap);

    if (ownerRequestedEmail && !ownerWantsEmail) {
      console.warn(
        `[createOrder] Owner (sender ${senderId}) requested email but no item status has send_email enabled; skipping`,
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
          total_number, total_weight, remarks, containers, status, full_partial, qty_delivered, item_ref, receiver_ref, tracking_id,
          cnic, emirates_id, passport_number
        ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22,$23,$24,$25,$26)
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
          partyIdsList[i].cnic || null,
          partyIdsList[i].emiratesId || null,
          partyIdsList[i].passport || null,
        ],
      );

      const receiverId = recResult.rows[0].id;
      const receiverRef =
        p[`${partyPrefix}_ref`] || p.receiver_ref || p.sender_ref || "";

      const partyRequestedEmail = isOptedIn(
        p.send_email_notification,
        p.sendEmailNotification,
      );

      await client.query(
        `UPDATE receivers SET email_opt_in = $1 WHERE id = $2`,
        [partyRequestedEmail, receiverId],
      );

      const wantsEmail =
        partyRequestedEmail &&
        isAnyStatusEnabled(
          items.map((it) => it.status || "Created"),
          sendEmailMap,
        );

      if (partyRequestedEmail && !wantsEmail) {
        console.warn(
          `[createOrder] Receiver ${receiverId} requested email but no item status has send_email enabled; skipping`,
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

    const zohoIds = await syncPartyIdsToZoho([
      { zohoId: owner.ref, ids: ownerIds, label: owner.name || "Owner" },
      ...shippingParties.map((p, i) => ({
        zohoId: p[`${partyPrefix}_ref`] || p.receiver_ref || p.sender_ref,
        ids: partyIdsList[i],
        label:
          p[`${partyPrefix}_name`] ||
          p.receiver_name ||
          p.sender_name ||
          `${partyLabel} ${i + 1}`,
      })),
    ]);

    res.status(201).json({
      success: true,
      order: newOrder,
      tracking: trackingData,
      attachments: newAttachments,
      gatepass: newGatepass,
      zohoIds,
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
    const newPartyZoho = [];

    const existingReceiversRes = await client.query(
      `SELECT id, eta::text AS eta, etd::text AS etd
     FROM receivers WHERE order_id = $1 ORDER BY id`,
      [id],
    );
    existingReceiversRes.rows.map((r) => r.id);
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
        const newIds = cleanPartyIds({
          cnic: rec.receiver_cnic || rec.sender_cnic,
          emiratesId: rec.receiver_emirates_id || rec.sender_emirates_id,
          passport: rec.receiver_passport || rec.sender_passport,
        });
        const newIdErrors = validatePartyIds(newIds, name || `Party ${i + 1}`);
        if (newIdErrors.length) {
          await client.query("ROLLBACK");
          return res.status(400).json({
            error: newIdErrors.join("; "),
            details: newIdErrors,
          });
        }
        newPartyZoho.push({
          zohoId: receiverRef,
          ids: newIds,
          label: name || `Party ${i + 1}`,
        });

        const receiverTrackingId = await generateReceiverTrackingId(
          client,
          usedTrackingIds,
        );
        const insertRes = await client.query(
          `INSERT INTO receivers (order_id, receiver_name, receiver_contact, receiver_address, 
      receiver_email, receiver_marks_and_number, eta, etd, status, remarks, 
      full_partial, qty_delivered, shipping_line, containers, tracking_id, receiver_ref,
      cnic, emirates_id, passport_number, created_at, updated_at)
     VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,NOW(),NOW()) RETURNING id`,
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
            newIds.cnic || null,
            newIds.emiratesId || null,
            newIds.passport || null,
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

    if (updates.storage_rate !== undefined) {
      ordersSet.push(`storage_rate = $${paramIndex}`);
      ordersValues.push(parseStorageRate(updates.storage_rate));
      paramIndex++;
    }
    if (updates.storage_free_days !== undefined) {
      ordersSet.push(`storage_free_days = $${paramIndex}`);
      ordersValues.push(parseStorageFreeDays(updates.storage_free_days));
      paramIndex++;
    }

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

    const zohoIds = await syncPartyIdsToZoho(newPartyZoho);

    res.status(200).json({
      message: "Order updated successfully",
      zohoIds,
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
