import pool from "../../db/pool.js";
import { transporter } from "./nodeMailer.js";
import { escapeHtml } from "../../lib/escapeHtml.js";
import logger from "../../lib/logger.js";
import { renderEmail } from "./renderEmail.js";

const KARACHI_TIMEZONE = "Asia/Karachi";
const FRONTEND_URL = process.env.FORM_BASE_URL || "http://localhost:5174";
const TRACK_BASE =
  process.env.TRACK_BASE_URL || "https://trackorder.royalgulfshipping.com";

function formatDate(date) {
  if (!date) return "—";
  return (
    new Intl.DateTimeFormat("en-GB", {
      timeZone: KARACHI_TIMEZONE,
      day: "2-digit",
      month: "2-digit",
      year: "numeric",
    }).format(new Date(date)) + " (GMT+5)"
  );
}

function formatDateTime(date) {
  if (!date) return "—";
  return (
    new Intl.DateTimeFormat("en-GB", {
      timeZone: KARACHI_TIMEZONE,
      day: "2-digit",
      month: "2-digit",
      year: "numeric",
      hour: "2-digit",
      minute: "2-digit",
      hour12: false,
    }).format(new Date(date)) + " (GMT+5)"
  );
}

function buildTrackLink(trackingId) {
  if (!trackingId) return `${TRACK_BASE}/`;
  return `${TRACK_BASE}/?ref=${encodeURIComponent(trackingId)}`;
}

const STATUS_ACTION_LINKS = {
  "Order Created": {
    recipientType: "sender",
    heading: "Want to schedule your drop-off?",
    links: [
      {
        path: "drop-off-request",
        text: "Schedule Drop-off",
        description:
          "Choose a pickup date and zone so we can collect your shipment from your address.",
      },
    ],
  },
  "Shipment Delivered": {
    recipientType: "receiver",
    heading: "Your shipment has arrived. What would you like to do next?",
    links: [
      {
        path: "purchase-storage",
        text: "Arrange Storage",
        description:
          "Need more time before collecting? Request storage space for your goods.",
      },
      {
        path: "request-delivery",
        text: "Request Delivery",
        description:
          "Want it brought to you? Request delivery to your address.",
      },
    ],
  },
};

function buildActionLinksHtml(statusLabel, trackingId, recipientType) {
  const config = STATUS_ACTION_LINKS[statusLabel];
  if (
    !config ||
    !trackingId ||
    config.recipientType !== String(recipientType || "").toLowerCase()
  ) {
    return "";
  }

  const width = Math.floor(100 / config.links.length);
  const cells = config.links
    .map(
      (link) =>
        `<td style="vertical-align:top;width:${width}%;padding:0 10px 0 0"><p style="margin:0 0 6px;font-size:13px;color:#475569">${escapeHtml(link.description)}</p><a style="display:inline-block;margin:0;background:#F26B1D;color:#ffffff;font-weight:bold;font-size:13px;padding:11px 20px;border-radius:4px;text-decoration:none" href="${FRONTEND_URL}/${link.path}/${encodeURIComponent(trackingId)}" target="_blank" rel="noopener noreferrer">${escapeHtml(link.text)}</a></td>`,
    )
    .join("");

  return `<div style="margin-top:18px"><p style="margin:0;font-weight:700;color:#0f172a">${escapeHtml(config.heading)}</p><table role="presentation" style="width:100%;margin-top:14px;border-collapse:collapse"><tr>${cells}</tr></table></div>`;
}

function buildSubject(templateData) {
  return `Royal Gulf Shipping – ${templateData.statusLabel} (Tracking ID: ${templateData.refId || "—"})`;
}

function baseEmailFields(templateData) {
  return {
    recipientName: escapeHtml(templateData.receiverName || "Valued Customer"),
    refId: escapeHtml(templateData.refId || "—"),
    orderId: escapeHtml(templateData.orderId || "—"),
    lastUpdated: escapeHtml(
      templateData.lastUpdated || formatDateTime(new Date()),
    ),
    trackLink: escapeHtml(templateData.trackLink || `${TRACK_BASE}/`),
  };
}

function routeEtaFields(templateData) {
  return {
    route: escapeHtml(templateData.route || "—"),
    eta: escapeHtml(templateData.etaFormatted || "—"),
  };
}

function buildSubscriptionConfirmationHtml(templateData) {
  const route = `${escapeHtml(templateData.place_of_loading || "—")} &rarr; ${escapeHtml(templateData.place_of_delivery || "—")}`;
  return renderEmail("subscription_confirmed", {
    ...baseEmailFields(templateData),
    route,
    eta: escapeHtml(templateData.eta || "—"),
  });
}

function buildOrderCreatedHtml(templateData) {
  return renderEmail("order_created", {
    ...baseEmailFields(templateData),
    statusLabel: escapeHtml(templateData.statusLabel || "Order Created"),
    statusMsg: escapeHtml(
      templateData.statusMsg ||
        "An order has been generated and is now pending further action.",
    ),
    ...routeEtaFields(templateData),
    actionLinks: buildActionLinksHtml(
      templateData.statusLabel || "Order Created",
      templateData.refId,
      templateData.recipientType,
    ),
  });
}

function buildShipmentUpdateHtml(templateData) {
  return renderEmail("shipment_update", {
    ...baseEmailFields(templateData),
    statusLabel: escapeHtml(templateData.statusLabel || "Shipment Updated"),
    statusMsg: escapeHtml(
      templateData.statusMsg || "We have an update on your shipment.",
    ),
    ...routeEtaFields(templateData),
    actionLinks: buildActionLinksHtml(
      templateData.statusLabel === "Order Created"
        ? ""
        : templateData.statusLabel || "Shipment Updated",
      templateData.refId,
      templateData.recipientType,
    ),
  });
}

async function sendOrderEmail(toEmails, templateData) {
  const emails = (Array.isArray(toEmails) ? toEmails : [toEmails])
    .filter((e) => typeof e === "string" && e.includes("@"))
    .map((e) => e.trim());

  if (emails.length === 0) {
    return { success: false, message: "No valid recipients" };
  }

  logger.info("Building notification email", {
    refId: templateData.refId,
    statusLabel: templateData.statusLabel,
    isNewOrder: !!templateData.isNewOrder,
    etaFormatted: templateData.etaFormatted || null,
    recipients: emails.length,
  });

  const html = templateData.isNewOrder
    ? buildOrderCreatedHtml(templateData)
    : buildShipmentUpdateHtml(templateData);

  const mailOptions = {
    from: `"${process.env.EMAIL_FROM_NAME || "Royal Gulf Shipping"}" <${process.env.EMAIL_FROM_ADDRESS || "support@royalgulfshipping.com"}>`,
    to: emails.join(", "),
    subject: buildSubject(templateData),
    html,
  };

  try {
    const info = await transporter.sendMail(mailOptions);
    logger.info("Notification email sent", {
      recipients: emails.length,
      messageId: info.messageId,
    });
    return { success: true, messageId: info.messageId };
  } catch (error) {
    logger.error("Failed to send notification email", {
      error: error.message,
      code: error.code,
    });
    return { success: false, error: error.message };
  }
}

async function isStatusEmailEnabled(orderStatus) {
  if (!orderStatus) return false;
  const { rows } = await pool.query(
    `SELECT send_email FROM statuses
      WHERE status = true AND order_status ILIKE $1 LIMIT 1`,
    [orderStatus],
  );
  return rows[0]?.send_email === true;
}

async function getSubscribedEmails(trackingId, orderId) {
  const { rows } = await pool.query(
    `SELECT DISTINCT email
       FROM notification_subscriptions
      WHERE (reference_id IS NOT NULL AND TRIM(reference_id) ILIKE TRIM($1))
         OR (order_id IS NOT NULL AND order_id = $2)`,
    [trackingId, orderId],
  );
  return rows.map((r) => r.email).filter(Boolean);
}

function mergeRecipients(primaryEmails, subscriberEmails) {
  const seen = new Map();
  for (const e of [...primaryEmails, ...subscriberEmails]) {
    if (!e) continue;
    const key = e.trim().toLowerCase();
    if (!seen.has(key)) seen.set(key, e.trim());
  }
  return [...seen.values()];
}

async function resolveTrackingEta(orderId, itemRef, receiverId) {
  const { rows } = await pool.query(
    `WITH latest AS (
       SELECT DISTINCT ON (ot.item_ref)
              ot.id, ot.status, ot.eta, ot.created_time
         FROM order_tracking ot
         JOIN order_items oi
              ON oi.order_id = ot.order_id AND oi.item_ref = ot.item_ref
        WHERE ot.order_id = $1
          AND ($2::varchar IS NULL OR ot.item_ref = $2::varchar)
          AND ($3::int IS NULL OR oi.receiver_id = $3::int)
          AND ot.eta IS NOT NULL
        ORDER BY ot.item_ref, ot.created_time DESC, ot.id DESC
     )
     SELECT l.eta
       FROM latest l
       LEFT JOIN statuses st
              ON st.status = true AND LOWER(st.order_status) = LOWER(l.status::text)
      ORDER BY st.sorting_number DESC NULLS LAST, l.created_time DESC, l.id DESC
      LIMIT 1`,
    [orderId, itemRef || null, receiverId || null],
  );
  return rows[0]?.eta || null;
}

async function resolveTarget(trackingId) {
  const tid = String(trackingId || "")
    .trim()
    .toUpperCase();
  if (!tid) return null;

  const { rows } = await pool.query(
    `SELECT o.id AS order_id, o.tracking_id AS order_tracking_id, o.rgl_booking_number, o.status AS order_status,
            oi.id AS item_id, oi.item_ref, oi.status AS item_status,
            rc.id AS receiver_id, rc.status AS receiver_status,
            pol.port AS pol_port, pod.port AS pod_port
       FROM orders o
       LEFT JOIN order_items oi
              ON oi.order_id = o.id AND UPPER(oi.tracking_id) = $1
       LEFT JOIN receivers rc
              ON rc.order_id = o.id AND UPPER(rc.tracking_id) = $1
       LEFT JOIN places pol ON pol.id = o.place_of_loading
       LEFT JOIN places pod ON pod.id = o.place_of_delivery
      WHERE UPPER(o.tracking_id) = $1 OR oi.id IS NOT NULL OR rc.id IS NOT NULL
      LIMIT 1`,
    [tid],
  );
  const row = rows[0] || null;
  if (row) {
    row.eta = await resolveTrackingEta(
      row.order_id,
      row.item_ref,
      row.receiver_id,
    );
  }
  logger.info("Resolved email target", {
    trackingId: tid,
    found: !!row,
    orderId: row?.order_id,
    itemId: row?.item_id,
    receiverId: row?.receiver_id,
    eta: row?.eta ?? null,
  });
  return row;
}

async function sendTrackingEmail({
  email,
  trackingId,
  recipientType,
  receiverName,
  eta,
  isNewOrder = false,
}) {
  if (!email || typeof email !== "string" || !email.includes("@")) {
    return { success: false, error: "Invalid email address" };
  }
  if (!trackingId) {
    return { success: false, error: "trackingId is required" };
  }

  const t = await resolveTarget(trackingId);
  if (!t) return { success: false, error: "No order found for tracking ID" };

  const status = t.item_id
    ? t.item_status
    : t.receiver_id
      ? t.receiver_status
      : t.order_status;

  if (!isNewOrder && !(await isStatusEmailEnabled(status))) {
    return {
      success: false,
      skipped: true,
      message: `Notifications for status "${status}" are disabled`,
    };
  }

  const isSender = String(recipientType || "").toLowerCase() === "sender";
  const subscribers =
    isSender || isNewOrder
      ? []
      : await getSubscribedEmails(trackingId, t.order_id);
  const emails = mergeRecipients([email.trim()], subscribers);

  const resolvedEta = eta || t.eta || null;
  const etaFormatted = resolvedEta ? formatDate(resolvedEta) : "";
  if (!etaFormatted) {
    logger.warn("ETA missing for notification email", {
      trackingId,
      isNewOrder,
      status,
      callerEta: eta ?? null,
      trackingEta: t.eta ?? null,
    });
  }

  return sendOrderEmail(emails, {
    isNewOrder,
    recipientType,
    receiverName: receiverName || "Valued Customer",
    statusLabel: isNewOrder ? "Order Created" : status || "Shipment Updated",
    statusMsg: isNewOrder
      ? "An order has been generated and is now pending further action."
      : "We have an update on your shipment.",
    refId: trackingId,
    orderId: t.rgl_booking_number || "—",
    route: `${t.pol_port || "—"} → ${t.pod_port || "—"}`,
    etaFormatted,
    trackLink: buildTrackLink(trackingId),
  });
}

export const sendShipmentEmail = (data) =>
  sendTrackingEmail({ ...data, isNewOrder: true });

export async function notifySingleStatusUpdate(data) {
  const r = await sendTrackingEmail({ ...data, isNewOrder: false });
  return {
    success: r.success,
    skipped: r.skipped,
    message: r.message,
    error: r.error,
    results: [r],
  };
}

export async function subscribeToShipment(shipmentData) {
  const { email, referenceId } = shipmentData;

  if (!email || typeof email !== "string" || !email.trim().includes("@")) {
    return { success: false, error: "Invalid email address" };
  }
  if (!referenceId) {
    return { success: false, error: "referenceId is required" };
  }

  const t = await resolveTarget(referenceId);
  if (!t) {
    return { success: false, error: "No order found for this tracking ID" };
  }

  try {
    await pool.query(
      `INSERT INTO notification_subscriptions (order_id, reference_id, email)
       VALUES ($1, $2, $3)
       ON CONFLICT (order_id, email) DO UPDATE SET updated_at = now()`,
      [t.order_id, t.order_tracking_id || referenceId, email.trim()],
    );
  } catch (err) {
    logger.error("Failed to save subscription", {
      referenceId,
      email,
      error: err.message,
    });
    return { success: false, error: "Could not save subscription" };
  }

  const mailOptions = {
    from: `"${process.env.EMAIL_FROM_NAME || "Royal Gulf Shipping"}" <${process.env.EMAIL_FROM_ADDRESS || "support@royalgulfshipping.com"}>`,
    to: email.trim(),
    subject: `You're subscribed to updates for shipment ${referenceId}`,
    html: buildSubscriptionConfirmationHtml({
      refId: referenceId,
      orderId: t.rgl_booking_number || "—",
      place_of_loading: t.pol_port || "—",
      place_of_delivery: t.pod_port || "—",
      eta: t.eta ? formatDate(t.eta) : "",
      trackLink: buildTrackLink(referenceId),
    }),
  };

  try {
    const info = await transporter.sendMail(mailOptions);
    return { success: true, messageId: info.messageId };
  } catch (error) {
    logger.error("Failed to send subscription confirmation", {
      error: error.message,
    });
    return { success: false, error: error.message };
  }
}
