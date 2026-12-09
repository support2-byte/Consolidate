import pool from "../../db/pool.js";
import { withUserAudit } from "../../middleware/dbAudit.js";
import { calculateETA } from "../../services/calculateEta.js";
import logger from "../../services/logger.js";
import { withTransaction } from "../../services/transaction.js";
import {
  getStatusRow,
  applyConsignmentStatus,
  getActorLabel,
  countDeliveredSlots,
  applyConsignmentEta,
  assertEtaInWindow,
  assertNotBackward,
  httpError,
  isStatusLocked,
  getStatusRank,
} from "../../services/statusSync.js";
import { uploadConsignmentInvoicesToZoho } from "../zoho-invoices/zoho-invoice.service.js";
import { syncConsignmentFromZoho } from "../zoho-invoices/zoho-bill.controller.js";
import { v2 as cloudinary } from "cloudinary";

// Fire-and-forget: pull invoices + bills from Zoho when a consignment reaches
// "In Transit" (same sync as the manual button in the Finance tab). Never
// blocks or fails the status change.
const syncZohoOnInTransit = (consignmentNumber, userEmail = null) => {
  if (!consignmentNumber) return;
  syncConsignmentFromZoho(consignmentNumber, {
    force: true,
    syncedBy: userEmail,
  })
    .then((errors) => {
      logger.info("[In Transit] Zoho billing sync finished", {
        consignmentNumber,
        invoicesOk: !errors?.[0],
        billsOk: !errors?.[1],
      });
    })
    .catch((err) => {
      logger.error("[In Transit] Zoho billing sync failed", {
        consignmentNumber,
        err: err.response?.data || err.message,
      });
    });
};

const isAdminLevel = (user) =>
  ["admin", "super admin"].includes(String(user?.roleName || "").toLowerCase());

const LOCK_FROM_STATUS = "In Transit";
const FALLBACK_LOCKED = [
  "In Transit",
  "Partially Delivered",
  "Delivered",
  "Cancelled",
];

let rankCache = { at: 0, map: null };

const getConsignmentStatusRanks = async () => {
  if (rankCache.map && Date.now() - rankCache.at < 60 * 1000) {
    return rankCache.map;
  }
  const { rows } = await pool.query(
    `SELECT consignment_status, sorting_number
       FROM statuses
      WHERE status = true AND consignment_status IS NOT NULL`,
  );
  const map = new Map();
  rows.forEach((r) => {
    const key = String(r.consignment_status).trim();
    const rank = Number(r.sorting_number);
    if (key && !Number.isNaN(rank) && !map.has(key)) map.set(key, rank);
  });
  rankCache = { at: Date.now(), map };
  return map;
};

const isEditLockedByStatus = (ranks, status) => {
  const current = String(status ?? "").trim();
  if (!current) return false;
  const from = ranks.get(LOCK_FROM_STATUS);
  const rank = ranks.get(current);
  if (from != null && rank != null) return rank >= from;
  return FALLBACK_LOCKED.includes(current);
};

const canEditConsignmentRow = (user, row, ranks) =>
  isAdminLevel(user) ||
  !isEditLockedByStatus(ranks, row?.status) ||
  (row?.edit_access_to != null &&
    String(row.edit_access_to) === String(user?.id));

const LOCKED_CONSIGNMENT_STATUSES = ["Delivered", "Cancelled"];

const isConsignmentStatusLocked = (status) =>
  LOCKED_CONSIGNMENT_STATUSES.includes(String(status ?? "").trim());

const sendStatusLocked = (res, status) => {
  const msg = `This consignment is ${status}, so its status can no longer be changed.`;
  return res.status(409).json({
    success: false,
    code: "STATUS_LOCKED",
    message: msg,
    error: msg,
    currentStatus: status,
  });
};

export async function getEditAccessUsers(req, res) {
  try {
    const { rows } = await pool.query(
      `SELECT u.id, u.name, u.email
         FROM users u
         JOIN roles r ON r.id = u.role
        WHERE u.id <> $1
          AND u.active = true
          AND LOWER(r.name) NOT IN ('admin', 'super admin')
        ORDER BY u.name`,
      [req.user.id],
    );
    res.json({ data: rows });
  } catch (err) {
    console.error("Error fetching users for edit access:", err);
    res.status(500).json({ error: "Failed to fetch users" });
  }
}

export async function setConsignmentEditAccess(req, res) {
  try {
    const numericId = parseInt(req.params.id, 10);
    if (isNaN(numericId) || numericId <= 0) {
      return res.status(400).json({ error: "Invalid consignment ID." });
    }

    const { userId } = req.body;
    const grant = userId !== null && userId !== undefined && userId !== "";

    const { rows } = grant
      ? await pool.query(
          `UPDATE consignments
           SET edit_access_to = $1, edit_access_by = $2, edit_access_at = NOW()
           WHERE id = $3
           RETURNING id, edit_access_to, edit_access_by, edit_access_at`,
          [String(userId), String(req.user.id), numericId],
        )
      : await pool.query(
          `UPDATE consignments
           SET edit_access_to = NULL, edit_access_by = NULL, edit_access_at = NULL
           WHERE id = $1
           RETURNING id, edit_access_to, edit_access_by, edit_access_at`,
          [numericId],
        );

    if (rows.length === 0) {
      return res.status(404).json({ error: "Consignment not found" });
    }

    res.json({
      message: grant ? "Edit access granted" : "Edit access revoked",
      data: rows[0],
    });
  } catch (err) {
    console.error("Error updating edit access:", err);
    res.status(500).json({ error: "Failed to update edit access" });
  }
}

export async function setConsignmentEditAccessBulk(req, res) {
  try {
    const ids = (Array.isArray(req.body.ids) ? req.body.ids : [])
      .map((x) => parseInt(x, 10))
      .filter((x) => Number.isInteger(x) && x > 0);
    if (ids.length === 0) {
      return res.status(400).json({ error: "No consignments selected." });
    }
    const { userId } = req.body;
    const grant = userId !== null && userId !== undefined && userId !== "";

    const { rowCount } = grant
      ? await pool.query(
          `UPDATE consignments
           SET edit_access_to = $1, edit_access_by = $2, edit_access_at = NOW()
           WHERE id = ANY($3::int[])`,
          [String(userId), String(req.user.id), ids],
        )
      : await pool.query(
          `UPDATE consignments
           SET edit_access_to = NULL, edit_access_by = NULL, edit_access_at = NULL
           WHERE id = ANY($1::int[])`,
          [ids],
        );

    res.json({
      message: grant ? "Edit access granted" : "Edit access revoked",
      updated: rowCount,
    });
  } catch (err) {
    console.error("Error updating bulk edit access:", err);
    res.status(500).json({ error: "Failed to update edit access" });
  }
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

async function updateLinkedContainersStatus(
  client,
  receiverId,
  newReceiverStatus,
  created_by = "system",
) {
  try {
    const receiverQuery = `SELECT containers FROM receivers WHERE id = $1`;
    const recResult = await client.query(receiverQuery, [receiverId]);

    if (recResult.rowCount === 0 || !recResult.rows[0].containers) {
      return;
    }

    let containers = [];
    const rawContainers = recResult.rows[0].containers;

    if (typeof rawContainers === "string") {
      let cleaned = rawContainers.trim();

      try {
        const parsed = JSON.parse(cleaned);
        if (Array.isArray(parsed)) {
          containers = parsed;
        }
      } catch {
        cleaned = cleaned
          .replace(/^["'\[]+|["'\]]+$/g, "")
          .replace(/["']/g, "")
          .replace(/\s+/g, " ");

        if (cleaned.includes(",")) {
          containers = cleaned
            .split(",")
            .map((s) => s.trim())
            .filter(Boolean);
        } else if (cleaned) {
          containers = [cleaned];
        }
      }
    } else if (Array.isArray(rawContainers)) {
      containers = rawContainers;
    }

    if (containers.length === 0) {
      return;
    }

    const cidQuery = `
      SELECT cid
      FROM container_master
      WHERE container_number = ANY($1)
    `;

    const cidResult = await client.query(cidQuery, [containers]);

    const cids = cidResult.rows
      .map((row) => row.cid)
      .filter((cid) => !isNaN(cid));

    if (cids.length === 0) {
      return;
    }

    console.log(
      `[Container Sync Disabled] Receiver ${receiverId} | Status "${newReceiverStatus}" | CIDs: ${cids.join(", ")}`,
    );

    return;
  } catch (err) {
    console.error(
      `Error processing linked containers for receiver ${receiverId}:`,
      err.message,
    );
  }
}

function withViewUrl(row) {
  const view_url =
    row.delivery_type === "authenticated"
      ? cloudinary.url(row.public_id, {
          resource_type: row.resource_type,
          type: "authenticated",
          sign_url: true,
          secure: true,
        })
      : row.url;
  return { ...row, view_url };
}

function isValidDate(dateString) {
  if (!dateString) return false;
  const normalized = dateString.toString().split("T")[0];
  const date = new Date(normalized);
  return !isNaN(date.getTime()) && normalized.match(/^\d{4}-\d{2}-\d{2}$/);
}

function validateConsignmentFields({
  consignment_number,
  status,
  remarks,
  shipper,
  consignee,
  origin,
  destination,
  eform,
  eform_date,
  bank,
  consignment_value,
  paymentType,
  vessel,
  voyage,
  eta,
  seal_no,
  netWeight,
  gross_weight,
  containers,
  orders,
}) {
  const errors = [];
  if (!consignment_number) errors.push("consignment_number");
  if (!shipper) errors.push("shipper");
  if (!consignee) errors.push("consignee");
  if (!origin) errors.push("origin");
  if (!destination) errors.push("destination");
  if (!eform || !eform.match(/^[A-Z]{3}-\d{6}$/))
    errors.push(`eform (invalid format, got: "${eform}")`);
  if (!isValidDate(eform_date))
    errors.push(`eform_date (got: "${eform_date}")`);
  if (
    consignment_value === undefined ||
    consignment_value < 0 ||
    isNaN(consignment_value)
  )
    errors.push("consignment_value (must be non-negative number)");
  if (!voyage || voyage.length < 3)
    errors.push(`voyage (min 3 chars, got: "${voyage}")`);
  if (eta && !isValidDate(eta)) errors.push(`eta (got: "${eta}")`);
  if (!Array.isArray(containers) || containers.length < 1)
    errors.push("containers (at least one required)");
  if (!Array.isArray(orders) || orders.length < 1)
    errors.push("orders (at least one required)");
  return errors;
}

function validateContainers(containers) {
  return containers
    .map((container, index) => {
      const errors = [];
      if (!container.containerNo)
        errors.push(`containers[${index}].containerNo`);
      return { index, errors };
    })
    .filter((item) => item.errors.length > 0);
}

function validateOrders(orders) {
  return orders
    .map((order, index) => {
      const errors = [];
      if (!order || typeof order !== "object") {
        errors.push(`orders[${index}]: Must be an object`);
      } else if (
        order.quantity === undefined ||
        order.quantity <= 0 ||
        !Number.isInteger(order.quantity)
      ) {
        errors.push(`orders[${index}].quantity (must be positive integer)`);
      }
      return { index, errors };
    })
    .filter((item) => item.errors.length > 0);
}

export function getStatusColor(status) {
  if (!status) return "#E0E0E0";

  const colors = {
    Draft: "#E0E0E0",
    "Drafts Cleared": "#E0E0E0",
    "Order Created": "#E0E0E0",
    Created: "#E0E0E0",

    Submitted: "#FFEB3B",
    "Submitted On Vessel": "#9C27B0",
    "Customs Cleared": "#4CAF50",

    "In Transit": "#4CAF50",
    "In Transit On Vessel": "#4CAF50",
    "Shipment In Transit": "#4CAF50",
    "In Transit": "#4CAF50",

    "Under Shipment Processing": "#FF9800",
    "Shipment Processing": "#FF9800",
    "Under Processing": "#FF9800",

    "Arrived at Facility": "#795548",
    "Arrived at Sort Facility": "#795548",
    "Ready for Delivery": "#FFEB3B",
    "Cleared for Delivery": "#FFEB3B",

    "Arrived at Destination": "#FFEB3B",

    Delivered: "#2196F3",
    "Shipment Delivered": "#2196F3",
    "Partially Delivered": "#FF9800",

    HOLD: "#FF9800",
    "HOLD for Delivery": "#FF9800",
    "Under Repair": "#FF9800",

    "Ready for Loading": "#FFEB3B",
    "Loaded Into Container": "#2196F3",
    Loaded: "#2196F3",

    Available: "#E0E0E0",
    "Assigned to Job": "#FFEB3B",
    "Assigned to Consignment": "#FFEB3B",
    Occupied: "#4CAF50",
    Hired: "#9C27B0",
    "De-linked": "#F44336",
    Returned: "#795548",

    Cancelled: "#F44336",
  };

  return colors[status] || "#9E9E9E";
}

function normalizeDate(dateStr) {
  if (!dateStr) return null;
  const date = new Date(dateStr);
  return date.toISOString();
}

export async function getConsignmentById(req, res) {
  try {
    const { id } = req.params;
    const { autoSync = "false" } = req.query;
    const enableAutoSync = autoSync === "true";
    let orderIds = [];
    const numericId = parseInt(id, 10);
    if (isNaN(numericId) || numericId <= 0) {
      return res.status(400).json({ error: "Invalid consignment ID." });
    }

    const client = await pool.connect();
    let consignment = null;
    let containers = [];

    try {
      await client.query("BEGIN");

      const consRes = await client.query(
        "SELECT * FROM consignments WHERE id = $1",
        [numericId],
      );
      if (consRes.rowCount === 0) {
        await client.query("ROLLBACK");
        return res.status(404).json({ error: "Consignment not found" });
      }
      consignment = consRes.rows[0];

      const activeOrdersRes = await client.query(
        `
        SELECT DISTINCT oi.order_id
        FROM (
          SELECT DISTINCT ON (h.detail_id, h.cid) h.detail_id, h.action_type
          FROM container_assignment_history h
          WHERE h.consignment_id = $1
          ORDER BY h.detail_id, h.cid, h.id DESC
        ) a
        JOIN order_items oi ON oi.id = a.detail_id
        WHERE a.action_type = 'ASSIGN'
        `,
        [numericId],
      );
      orderIds = activeOrdersRes.rows.map((r) => r.order_id);

      const statusRes = await client.query(
        "SELECT order_status, sorting_number FROM statuses WHERE order_status IS NOT NULL",
      );

      const statusPriority = statusRes.rows.reduce((acc, row) => {
        if (row.order_status) {
          acc[row.order_status] = row.sorting_number || 0;
        }
        return acc;
      }, {});

      let linkedOrders = [];
      let minReceiverEta = null;
      let mostAdvancedReceiverStatus = null;

      if (orderIds.length > 0) {
        const orderRes = await client.query(
          `
          SELECT 
            id, 
            sender_name AS shipper, 
            receiver_name AS consignee, 
            eta AS order_eta, 
            etd, 
            qty_delivered AS delivered, 
            total_assigned_qty, 
            status AS order_status
          FROM orders 
          WHERE id = ANY($1::int[])
        `,
          [orderIds],
        );
        linkedOrders = orderRes.rows;

        const receiverRes = await client.query(
          `
          SELECT status, eta 
          FROM receivers 
          WHERE order_id = ANY($1::int[])
        `,
          [orderIds],
        );

        const receivers = receiverRes.rows;

        const validEtas = receivers
          .filter((r) => r.eta)
          .map((r) => new Date(r.eta));
        if (validEtas.length > 0) {
          minReceiverEta = new Date(Math.min(...validEtas));
        }

        mostAdvancedReceiverStatus = receivers.reduce((best, curr) => {
          const p = statusPriority[curr.status] || 0;
          const bp = statusPriority[best?.status] || 0;
          return p > bp ? curr : best;
        }, null)?.status;
      }

      consignment.statusColor = getStatusColor(consignment.status);

      if (linkedOrders.length > 0) {
        const first = linkedOrders[0];
        consignment.shipper = first.shipper || consignment.shipper;
        consignment.consignee = first.consignee || consignment.consignee;
        consignment.etd = first.etd ? normalizeDate(first.etd) : null;

        const totalAssigned = linkedOrders.reduce(
          (sum, o) => sum + (o.total_assigned_qty || 0),
          0,
        );
        const totalDelivered = linkedOrders.reduce(
          (sum, o) => sum + (o.delivered || 0),
          0,
        );
        consignment.delivered = totalDelivered;
        consignment.pending = Math.max(0, totalAssigned - totalDelivered);
        consignment.orders = linkedOrders;
      }

      if (!consignment.eta && minReceiverEta) {
        consignment.eta = minReceiverEta.toISOString().split("T")[0];
      }

      const today = new Date();
      today.setHours(0, 0, 0, 0);
      if (consignment.eta) {
        const etaDate = new Date(consignment.eta);
        etaDate.setHours(0, 0, 0, 0);
        consignment.days_until_eta = Math.max(
          0,
          Math.ceil((etaDate - today) / 86400000),
        );
      }

      if (
        typeof consignment.shipping_line === "number" &&
        consignment.shipping_line > 0
      ) {
        const { rows: slRows } = await client.query(
          "SELECT name FROM shipping_lines WHERE id = $1",
          [consignment.shipping_line],
        );
        consignment.shipping_line =
          slRows[0]?.name || consignment.shipping_line;
      }
      if (consignment.vessel) {
        const { rows: vRows } = await client.query(
          "SELECT name FROM vessels WHERE id = $1",
          [consignment.vessel],
        );
        consignment.vessel_name = vRows[0]?.name || null;
      }

      if (mostAdvancedReceiverStatus && enableAutoSync) {
        const suggested = Object.entries(CONSIGNMENT_TO_STATUS_MAP || {}).find(
          ([_, v]) => v.shipment === mostAdvancedReceiverStatus,
        )?.[0];

        if (suggested && suggested !== consignment.status) {
          consignment.suggested_status = suggested;
          consignment.suggested_status_reason = `Based on receiver status: ${mostAdvancedReceiverStatus}`;
        }
      }

      await client.query("COMMIT");
    } catch (innerErr) {
      await client.query("ROLLBACK");
      throw innerErr;
    } finally {
      client.release();
    }

    if (orderIds.length > 0) {
      const containerClient = await pool.connect();
      try {
        console.log(
          `Fetching containers for consignment ${numericId} with order IDs:`,
          orderIds,
        );

        const containerRes = await containerClient.query(
          `
            SELECT 
              cm.cid AS id,
              cm.container_size          AS size,
              cm.container_number        AS "containerNo",
              cm.container_type          AS "containerType",
              cm.owner_type               AS ownership,
              cm.status                   AS assignment_status,
              cs.location AS location,
              COALESCE(cs.availability, cm.derived_status, 'Available') AS derived_status
            FROM container_master cm
            LEFT JOIN LATERAL (
              SELECT location, availability
              FROM container_status
              WHERE cid = cm.cid
              ORDER BY created_time DESC
              LIMIT 1
            ) cs ON true
            WHERE cm.cid IN (
              SELECT x.cid
              FROM (
                SELECT DISTINCT ON (h.detail_id, h.cid) h.cid, h.action_type
                FROM container_assignment_history h
                WHERE h.consignment_id = $1
                ORDER BY h.detail_id, h.cid, h.id DESC
              ) x
              WHERE x.action_type = 'ASSIGN'
            )
            `,
          [numericId],
        );

        containers = containerRes.rows.map((row) => {
          const ds = row.derived_status || "Available";
          const assignmentStatus = row.assignment_status || ds;
          return {
            id: row.id,
            size: row.size,
            containerNo: row.containerNo,
            containerType: row.containerType,
            ownership: row.ownership,
            location: row.location,
            derived_status: ds,
            derived_status_color: getStatusColor(ds),
            assignment_status: assignmentStatus,
            status: assignmentStatus,
            statusColor: getStatusColor(assignmentStatus),
          };
        });

        console.log(
          `Fetched ${containers.length} containers for consignment ${numericId}`,
        );
      } catch (containerErr) {
        console.error(
          `Failed to fetch containers for consignment ${numericId}:`,
          containerErr.message,
          containerErr.stack,
        );
        containers = [];
      } finally {
        containerClient.release();
      }
    } else {
      console.log(
        `No order IDs → skipping containers for consignment ${numericId}`,
      );
    }

    try {
      const attRes = await pool.query(
        `SELECT * FROM consignment_attachment
         WHERE consignment_id = $1
         ORDER BY created_at DESC`,
        [numericId],
      );
      consignment.attachments = attRes.rows.map(withViewUrl);
    } catch (attErr) {
      console.error(
        `Failed to fetch attachments for consignment ${numericId}:`,
        attErr.message,
      );
      consignment.attachments = [];
    }

    const ranks = await getConsignmentStatusRanks();
    consignment.can_edit = canEditConsignmentRow(req.user, consignment, ranks);
    consignment.containers = containers;
    res.json({ data: consignment });
  } catch (err) {
    console.error("Error fetching consignment:", err.stack || err);
    res.status(500).json({ error: "Failed to fetch consignment" });
  }
}

async function logToTracking(
  client,
  consignmentId,
  eventType = "unknown",
  logData = {},
) {
  if (!eventType || typeof eventType !== "string" || eventType.trim() === "") {
    console.error(
      `Invalid eventType '${eventType}' for consignment ${consignmentId} – defaulting to 'unknown_event'`,
    );
    eventType = "unknown_event";
  }

  const validEvents = [
    "status_advanced",
    "status_updated",
    "status_auto_updated",
    "updated",
    "order_synced",
  ];
  if (!validEvents.includes(eventType)) {
    console.warn(
      `Event '${eventType}' not in DB CHECK – add to constraint or use valid one`,
    );
  }

  try {
    const {
      from: oldStatus = null,
      to: newStatus = null,
      offsetDays = 0,
      reason = null,
      ...extraDetails
    } = logData;

    const details = {
      ...extraDetails,
      old_status: oldStatus,
      new_status: newStatus,
      reason,
      action: logData.action || eventType,
    };

    const query = `
      INSERT INTO consignment_tracking (
        consignment_id, event_type, old_status, new_status, offset_days, details
      ) VALUES ($1, $2, $3, $4, $5, $6)
      ON CONFLICT (consignment_id, event_type, timestamp) DO NOTHING
      RETURNING id
    `;
    const result = await client.query(query, [
      consignmentId,
      eventType.trim(),
      oldStatus,
      newStatus,
      offsetDays,
      details,
    ]);

    if (result.rowCount > 0) {
      console.log(
        `✓ Logged '${eventType}' for ${consignmentId} (ID: ${result.rows[0].id})`,
      );
      return { success: true, id: result.rows[0].id };
    } else {
      console.log(`⚠ Duplicate '${eventType}' skipped for ${consignmentId}`);
      return { success: true, skipped: true };
    }
  } catch (error) {
    console.error(`Failed to log '${eventType}' for ${consignmentId}:`, error);
    if (error.code === "23502") {
      console.error("NOT NULL violation on event_type – ensure non-null param");
    } else if (error.code === "23514") {
      console.error(
        `CHECK violation: '${eventType}' not allowed – update DB constraint`,
      );
    }
    return { success: false, error: error.message };
  }
}

export async function getStatuses(req, res) {
  try {
    const fullStatuses = [
      { value: "HOLD", label: "HOLD", color: getStatusColor("HOLD") },
      {
        value: "Cancelled",
        label: "Cancelled",
        color: getStatusColor("Cancelled"),
      },
      {
        value: "Drafts Cleared",
        label: "Drafts Cleared",
        color: getStatusColor("Drafts Cleared"),
      },
      {
        value: "Submitted On Vessel",
        label: "Submitted On Vessel",
        color: getStatusColor("Submitted On Vessel"),
      },
      {
        value: "Customs Cleared",
        label: "Customs Cleared",
        color: getStatusColor("Customs Cleared"),
      },
      {
        value: "Submitted",
        label: "Submitted",
        color: getStatusColor("Submitted"),
      },
      {
        value: "Under Shipment Processing",
        label: "Under Shipment Processing",
        color: getStatusColor("Under Shipment Processing"),
      },
      {
        value: "In Transit",
        label: "In Transit",
        color: getStatusColor("In Transit"),
      },
      {
        value: "Arrived at Facility",
        label: "Arrived at Facility",
        color: getStatusColor("Arrived at Facility"),
      },
      {
        value: "Ready for Delivery",
        label: "Ready for Delivery",
        color: getStatusColor("Ready for Delivery"),
      },
      {
        value: "Arrived at Destination",
        label: "Arrived at Destination",
        color: getStatusColor("Arrived at Destination"),
      },
      {
        value: "Delivered",
        label: "Delivered",
        color: getStatusColor("Delivered"),
      },
    ];

    let dbStatuses = [];
    try {
      const query = `
        SELECT DISTINCT status AS value, 
               COUNT(*) as usage_count
        FROM consignments
        WHERE status IS NOT NULL
        GROUP BY status
        ORDER BY status
      `;

      const result = await pool.query(query);
      dbStatuses = result.rows.map((row) => ({
        ...row,
        label: row.value,
        color: getStatusColor(row.value) || "#000000",
      }));
    } catch (dbErr) {
      console.warn(
        "Failed to fetch DB statuses (non-critical); using full list:",
        dbErr,
      );
    }

    const statuses = fullStatuses.map((full) => {
      const dbMatch = dbStatuses.find((db) => db.value === full.value);
      return {
        ...full,
        usage_count: dbMatch ? dbMatch.usage_count : 0,
      };
    });

    res.json({ statusOptions: statuses });
  } catch (err) {
    console.error("Error fetching statuses:", err);
    res.status(500).json({
      statusOptions: [
        {
          value: "Drafts Cleared",
          label: "Drafts Cleared",
          color: "#E0E0E0",
          usage_count: 0,
        },
      ],
    });
  }
}

export async function getConsignments(req, res) {
  try {
    const {
      page = 1,
      limit = 10,
      order_by = "created_at",
      order = "desc",
      consignment_id = "",
      container_number = "",
      status = "",
    } = req.query;

    const offset = (parseInt(page) - 1) * parseInt(limit);
    const validOrderBys = [
      "id",
      "consignment_number",
      "status",
      "s.name",
      "c.name",
      "eta",
      "created_at",
      "gross_weight",
      "delivered",
      "pending",
    ];
    const safeOrderBy = validOrderBys.includes(order_by)
      ? order_by === "shipper"
        ? "s.name"
        : order_by === "consignee"
          ? "c.name"
          : order_by
      : "created_at";
    const safeOrder = order.toLowerCase() === "asc" ? "ASC" : "DESC";

    let baseQuery = `
      SELECT 
        cons.id,
        cons.consignment_number,
        cons.status,
        COALESCE(shipper_tp.company_name, cons.shipper) AS shipper,
        COALESCE(consignee_tp.company_name, cons.consignee) AS consignee,
        cons.eta,
        cons.containers,
        cons.created_at,
        cons.gross_weight,
        cons.orders,
        cons.delivered,
        cons.pending,
        cons.edit_access_to,
        cons.edit_access_at,
        cons.edit_access_by,
        COALESCE(item_counts.total_items, 0) AS total_items,
        COALESCE(item_counts.total_orders, 0) AS total_orders,
        COALESCE(item_counts.delivered_items, 0) AS delivered_items,
        COALESCE(item_counts.order_forms, '{}') AS order_forms,
        COALESCE(item_counts.items, '[]'::jsonb) AS items
      FROM consignments cons
      LEFT JOIN third_parties shipper_tp
        ON cons.shipper_id = shipper_tp.id
      LEFT JOIN third_parties consignee_tp
        ON cons.consignee_id = consignee_tp.id
      LEFT JOIN LATERAL (
        SELECT
          COUNT(DISTINCT oi.order_id) AS total_orders,
          COUNT(DISTINCT oi.id) AS total_items,
          COUNT(DISTINCT oi.id) FILTER (WHERE COALESCE(cst.status, oi.status) = 'Shipment Delivered') AS delivered_items,
          array_agg(DISTINCT btrim(o.rgl_booking_number))
            FILTER (WHERE btrim(COALESCE(o.rgl_booking_number, '')) <> '') AS order_forms,
          jsonb_agg(DISTINCT jsonb_build_object(
            'id', oi.id,
            'formNo', btrim(o.rgl_booking_number),
            'itemRef', oi.item_ref,
            'category', oi.category,
            'subcategory', oi.subcategory,
            'status', COALESCE(cst.status, oi.status)
          )) AS items
        FROM (
          SELECT DISTINCT ON (h.detail_id, h.cid) h.detail_id, h.action_type
          FROM container_assignment_history h
          WHERE h.consignment_id = cons.id
          ORDER BY h.detail_id, h.cid, h.id DESC
        ) a
        JOIN order_items oi ON oi.id = a.detail_id
        JOIN orders o ON o.id = oi.order_id
        -- item status within THIS consignment only (an item can be split
        -- across containers/consignments): least advanced container slot
        LEFT JOIN LATERAL (
          SELECT x.status
            FROM (
              SELECT DISTINCT ON (s.cid) s.cid, t.status
                FROM (
                  SELECT DISTINCT ON (h2.cid, h2.consignment_id)
                         h2.cid, h2.consignment_id, h2.action_type
                    FROM container_assignment_history h2
                   WHERE h2.detail_id = oi.id
                   ORDER BY h2.cid, h2.consignment_id, h2.id DESC
                ) s
                JOIN LATERAL (
                  SELECT t2.status
                    FROM order_tracking t2
                   WHERE t2.order_id = oi.order_id
                     AND t2.item_ref = oi.item_ref
                     AND (t2.container_id = s.cid OR t2.container_id IS NULL)
                   ORDER BY (t2.container_id IS NOT NULL) DESC,
                            t2.created_time DESC, t2.id DESC
                   LIMIT 1
                ) t ON true
               WHERE s.action_type = 'ASSIGN'
                 AND s.consignment_id = cons.id
               ORDER BY s.cid
            ) x
            LEFT JOIN statuses st
              ON st.order_status = x.status AND st.status = true
           ORDER BY st.sorting_number ASC NULLS LAST
           LIMIT 1
        ) cst ON true
        WHERE a.action_type = 'ASSIGN'
      ) item_counts ON true
    `;
    let whereClauses = [];
    let queryParams = [];

    if (consignment_id.trim()) {
      whereClauses.push(
        `cons.consignment_number ILIKE $${queryParams.length + 1}`,
      );
      queryParams.push(`%${consignment_id.trim()}%`);
    }
    if (container_number.trim()) {
      whereClauses.push(`
        EXISTS (
          SELECT 1
          FROM jsonb_array_elements(cons.containers) container
          WHERE container->>'containerNo' ILIKE $${queryParams.length + 1}
        )
      `);

      queryParams.push(`%${container_number.trim()}%`);
    }

    if (status.trim()) {
      whereClauses.push(`cons.status = $${queryParams.length + 1}`);
      queryParams.push(status.trim());
    }

    let whereClause = "";
    if (whereClauses.length > 0) {
      whereClause = ` WHERE ${whereClauses.join(" AND ")}`;
    }

    const orderByClause = ` ORDER BY ${safeOrderBy} ${safeOrder}`;
    const limitOffset = ` LIMIT $${queryParams.length + 1} OFFSET $${queryParams.length + 2}`;
    queryParams.push(parseInt(limit), offset);

    const fullQuery = baseQuery + whereClause + orderByClause + limitOffset;

    const { rows } = await pool.query(fullQuery, queryParams);

    const countQuery = `
      SELECT COUNT(*) as total
      FROM consignments cons
      ${whereClause}
    `;
    const countResult = await pool.query(countQuery, queryParams.slice(0, -2));
    const total = parseInt(countResult.rows[0].total);

    const ranks = await getConsignmentStatusRanks();
    const data = rows.map((r) => ({
      ...r,
      can_edit: canEditConsignmentRow(req.user, r, ranks),
    }));
    res.json({ data, total });
  } catch (err) {
    console.error("Error fetching consignments:", err);
    res.status(500).json({ error: "Failed to fetch consignments" });
  }
}

export async function createConsignment(req, res) {
  try {
    const data = req.body;

    logger.info(`[createConsignment] Request received`, {
      consignment_number: data.consignment_number || data.consignmentNumber,
      containers_count: Array.isArray(data.containers)
        ? data.containers.length
        : 0,
      orders_count: Array.isArray(data.orders) ? data.orders.length : 0,
    });

    const input = {
      user_id: data.user_id,
      consignment_number: data.consignment_number || data.consignmentNumber,
      remarks: data.remarks || "",
      shipper: data.shipper || "",
      consignee: data.consignee || "",
      shipper_id: data.shipper_id ? parseInt(data.shipper_id) : null,
      consignee_id: data.consignee_id ? parseInt(data.consignee_id) : null,
      shipper_address: data.shipper_address || "",
      consignee_address: data.consignee_address || "",
      origin: data.origin || "",
      destination: data.destination || "",
      eform: data.eform || "",
      eform_date: data.eform_date || data.eformDate,
      bank: data.bank || "",
      bank_id: data.bank_id ? parseInt(data.bank_id) : null,
      consignment_value: data.consignment_value || data.consignmentValue || 0,
      payment_type: data.payment_type || data.paymentType || "Collect",
      vessel: data.vessel ? parseInt(data.vessel) : null,
      voyage: data.voyage || "",
      eta: data.eta?.trim() || null,
      shipping_line: data.shipping_line || data.shippingLine || "",
      seal_no: data.seal_no || data.sealNo || "",
      net_weight: data.net_weight || data.netWeight || 0,
      gross_weight: data.gross_weight || data.grossWeight || 0,
      currency_code: data.currency_code || data.currencyCode || "USD",
      delivered: data.delivered || 0,
      pending: data.pending || 0,
      containers: Array.isArray(data.containers) ? data.containers : [],
      orders: Array.isArray(data.orders)
        ? data.orders.map((id) => parseInt(id))
        : [],
    };

    const validationErrors = validateConsignmentFields(input);
    if (validationErrors.length > 0) {
      logger.warn(`[createConsignment] Validation failed`, {
        consignment_number: input.consignment_number,
        errors: validationErrors,
      });
      return res
        .status(400)
        .json({ error: "Validation failed", details: validationErrors });
    }

    const containerErrors = validateContainers(input.containers);
    if (containerErrors.length > 0) {
      logger.warn(`[createConsignment] Container validation failed`, {
        consignment_number: input.consignment_number,
        errors: containerErrors,
      });
      return res.status(400).json({
        error: "Container validation failed",
        details: containerErrors,
      });
    }

    const dbData = {
      consignment_number: input.consignment_number,
      status: "Draft",
      remarks: input.remarks,
      shipper: input.shipper,
      consignee: input.consignee,
      shipper_id: input.shipper_id,
      consignee_id: input.consignee_id,
      shipper_address: input.shipper_address,
      consignee_address: input.consignee_address,
      origin: input.origin,
      destination: input.destination,
      eform: input.eform,
      eform_date: normalizeDate(input.eform_date),
      bank: input.bank,
      bank_id: input.bank_id,
      consignment_value: input.consignment_value,
      payment_type: input.payment_type,
      vessel: input.vessel,
      voyage: input.voyage,
      eta: input.eta ? normalizeDate(input.eta) : null,
      shipping_line_name: input.shipping_line,
      seal_no: input.seal_no,
      net_weight: input.net_weight,
      gross_weight: input.gross_weight,
      currency_code: input.currency_code,
      delivered: input.delivered,
      pending: input.pending,
      containers: JSON.stringify(input.containers),
      orders: JSON.stringify(input.orders),
    };

    const keys = Object.keys(dbData);
    const values = Object.values(dbData);
    const placeholders = keys.map((_, i) => `$${i + 1}`).join(", ");
    const columns = keys.join(", ");
    const insertQuery = `INSERT INTO consignments (${columns}) VALUES (${placeholders}) RETURNING *`;

    let newConsignment = null;
    let ccNew = [];

    await withTransaction(async (client) => {
      const result = await withUserAudit(req, client, insertQuery, values);
      newConsignment = result.rows[0];

      logger.info(`[createConsignment] Consignment row inserted`, {
        consignment_id: newConsignment.id,
        consignment_number: newConsignment.consignment_number,
      });

      if (input.containers.length === 0) {
        logger.info(
          `[createConsignment] No containers provided, skipping container linkage`,
          {
            consignment_id: newConsignment.id,
          },
        );
        return;
      }

      const chValues = [];
      const chPlaceholders = input.containers.map((container, index) => {
        const o = index * 6;
        chValues.push(
          newConsignment.id,
          container.cid,
          new Date(),
          input.eform_date,
          parseInt(input.user_id),
          true,
        );
        return `($${o + 1}, $${o + 2}, $${o + 3}, $${o + 4}, $${o + 5}, $${o + 6})`;
      });

      const chResult = await client.query(
        `INSERT INTO container_consignment_history
           (consignment_id, container_id, assigned_at, created_at, created_by, active)
         VALUES ${chPlaceholders.join(",")}
         RETURNING *`,
        chValues,
      );
      ccNew = chResult.rows;

      logger.info(
        `[createConsignment] container_consignment_history rows inserted`,
        {
          consignment_id: newConsignment.id,
          container_ids: ccNew.map((r) => r.container_id),
          rows_inserted: ccNew.length,
        },
      );

      if (ccNew.length === 0) return;

      const linkValues = [];
      const linkTuples = ccNew.map((row, index) => {
        const o = index * 2;
        linkValues.push(
          parseInt(row.container_id),
          parseInt(row.consignment_id),
        );
        return `($${o + 1}, $${o + 2})`;
      });
      const orderIds = input.orders.map((id) => parseInt(id));

      const linkResult = await client.query(
        `UPDATE container_assignment_history cah
         SET consignment_id = v.consignment_id::integer
         FROM (VALUES ${linkTuples.join(",")}) AS v(cid, consignment_id)
         WHERE cah.cid = v.cid::integer
           AND cah.action_type = 'ASSIGN'
           AND cah.order_id = ANY($${linkValues.length + 1}::int[])
         RETURNING cah.id, cah.cid, cah.order_id`,
        [...linkValues, orderIds],
      );

      logger.info(
        `[createConsignment] container_assignment_history linked to consignment`,
        {
          consignment_id: newConsignment.id,
          order_ids: orderIds,
          rows_updated: linkResult.rowCount,
          updated_rows: linkResult.rows,
        },
      );

      if (linkResult.rowCount !== orderIds.length) {
        logger.warn(
          `[createConsignment] Mismatch: expected to link orders but row count differs`,
          {
            consignment_id: newConsignment.id,
            expected_orders: orderIds.length,
            rows_updated: linkResult.rowCount,
          },
        );
      }

      const currentStatusResult = await client.query(
        `SELECT status FROM container_assignment_history WHERE consignment_id = $1 LIMIT 1`,
        [newConsignment.id],
      );
      const currentStatus = currentStatusResult.rows?.[0]?.status || null;

      logger.info(`[createConsignment] Current container status resolved`, {
        consignment_id: newConsignment.id,
        currentStatus,
      });

      if (currentStatus) {
        const statusesResult = await client.query(
          `SELECT container_status, sorting_number FROM statuses
           WHERE status = true AND container_status IS NOT NULL
           ORDER BY sorting_number ASC`,
        );
        const statuses = statusesResult.rows;
        const currentIndex = statuses.findIndex(
          (s) => s.container_status === currentStatus,
        );
        const nextStatus =
          currentIndex !== -1 && currentIndex < statuses.length - 1
            ? statuses[currentIndex + 1].container_status
            : null;

        if (nextStatus) {
          await client.query(
            `UPDATE container_assignment_history SET status = $1 WHERE consignment_id = $2`,
            [nextStatus, newConsignment.id],
          );
          logger.info(
            `[createConsignment] Advanced container_assignment_history status`,
            {
              consignment_id: newConsignment.id,
              from: currentStatus,
              to: nextStatus,
            },
          );
        } else {
          logger.info(
            `[createConsignment] No next status found, status unchanged`,
            {
              consignment_id: newConsignment.id,
              currentStatus,
            },
          );
        }
      }

      const containerIds = ccNew.map((row) => parseInt(row.container_id));
      const statusUpdateResult = await client.query(
        `UPDATE container_status SET availability = 'Occupied', created_time = NOW() WHERE cid = ANY($1::int[])`,
        [containerIds],
      );

      logger.info(`[createConsignment] container_status set to Occupied`, {
        consignment_id: newConsignment.id,
        container_ids: containerIds,
        rows_updated: statusUpdateResult.rowCount,
      });
    });

    logger.info(`[createConsignment] Consignment created successfully`, {
      consignment_id: newConsignment.id,
      consignment_number: newConsignment.consignment_number,
    });

    let zoho = { created: [], skipped: [], failed: [] };
    const zohoUploadEnabled =
      process.env.ZOHO_CONSIGNMENT_UPLOAD_ENABLED === "true";

    if (!zohoUploadEnabled) {
      logger.info(`[createConsignment] Zoho invoice upload paused, skipping`, {
        consignment_id: newConsignment.id,
        consignment_number: newConsignment.consignment_number,
      });
    } else {
      try {
        zoho = await uploadConsignmentInvoicesToZoho({
          consignmentNumber: newConsignment.consignment_number,
          orderIds: input.orders,
          consignmentValue: newConsignment.consignment_value,
        });
      } catch (zohoErr) {
        logger.error(`[createConsignment] Zoho invoice upload failed`, {
          consignment_id: newConsignment.id,
          message: zohoErr.message,
        });
      }
    }

    res.status(201).json({
      message: "Consignment created successfully",
      data: newConsignment,
      zoho,
    });
  } catch (err) {
    logger.error(`[createConsignment] Error creating consignment`, {
      message: err.message,
      code: err.code,
      stack: err.stack,
    });

    if (err.code === "23505") {
      return res
        .status(409)
        .json({ error: "Consignment number already exists" });
    }

    res
      .status(500)
      .json({ error: "Failed to create consignment", details: err.message });
  }
}

export async function updateConsignment(req, res) {
  const { id } = req.params;
  try {
    const accessRes = await pool.query(
      "SELECT id, status, edit_access_to FROM consignments WHERE id = $1",
      [id],
    );
    if (accessRes.rowCount === 0) {
      return res.status(404).json({ error: "Consignment not found" });
    }
    const ranks = await getConsignmentStatusRanks();
    if (!canEditConsignmentRow(req.user, accessRes.rows[0], ranks)) {
      return res.status(403).json({
        error:
          "This consignment is In Transit or later. Ask an admin for edit access.",
      });
    }

    const data = req.body;

    logger.info(`[updateConsignment] Request received`, {
      consignment_id: id,
      containers_count: Array.isArray(data.containers)
        ? data.containers.length
        : 0,
      orders_count: Array.isArray(data.orders) ? data.orders.length : 0,
      assignments_count: Array.isArray(data.assignments)
        ? data.assignments.length
        : 0,
      cleared_item_ids_count: Array.isArray(data.cleared_item_ids)
        ? data.cleared_item_ids.length
        : 0,
      status: data.status,
    });

    const input = {
      consignment_number: data.consignment_number || data.consignmentNumber,
      status: data.status,
      remarks: data.remarks,
      shipper: data.shipper,
      shipper_id: data.shipper_id,
      shipper_address: data.shipper_address || data.shipperAddress,
      consignee: data.consignee,
      consignee_id: data.consignee_id,
      consignee_address: data.consignee_address || data.consigneeAddress,
      origin: data.origin,
      destination: data.destination,
      eform: data.eform,
      eform_date: data.eform_date || data.eformDate,
      bank: data.bank,
      bank_id: data.bank_id,
      consignment_value: data.consignment_value || data.consignmentValue,
      payment_type: data.paymentType || data.payment_type,
      vessel: data.vessel,
      voyage: data.voyage,
      eta: data.eta,
      shipping_line_name: data.shippingLine || data.shipping_line,
      seal_no: data.seal_no || data.sealNo,
      net_weight: data.netWeight || data.net_weight,
      gross_weight: data.gross_weight || data.grossWeight,
      currency_code: data.currency_code || data.currencyCode,
      delivered: data.delivered || 0,
      pending: data.pending || 0,
      containers: data.containers || [],
      orders: data.orders || [],
    };

    const validationErrors = validateConsignmentFields(input);
    if (validationErrors.length > 0) {
      logger.warn(`[updateConsignment] Validation failed`, {
        consignment_id: id,
        errors: validationErrors,
      });
      return res
        .status(400)
        .json({ error: "Validation failed", details: validationErrors });
    }

    const containerErrors = validateContainers(input.containers);
    let orderErrors = [];
    if (!Array.isArray(input.orders)) {
      orderErrors = [{ index: -1, errors: ["orders: Must be an array"] }];
    } else if (
      input.orders.length > 0 &&
      input.orders.every((o) => typeof o === "number" && o > 0)
    ) {
      if (input.orders.some((id) => isNaN(id) || id <= 0)) {
        orderErrors = [
          { index: -1, errors: ["orders: All IDs must be positive integers"] },
        ];
      }
    } else {
      orderErrors = validateOrders(input.orders);
    }

    if (containerErrors.length > 0 || orderErrors.length > 0) {
      logger.warn(`[updateConsignment] Array validation failed`, {
        consignment_id: id,
        containerErrors,
        orderErrors,
      });
      return res.status(400).json({
        error: "Array validation failed",
        details: [...containerErrors, ...orderErrors],
      });
    }

    const userId = data.user_id || req.user?.id;
    if (!userId) {
      logger.warn(`[updateConsignment] Missing user_id for audit trail`, {
        consignment_id: id,
      });
      return res
        .status(400)
        .json({ error: "user_id is required for audit trail" });
    }

    const newContainerIds = new Set(
      input.containers
        .map((c) => (c.cid != null ? parseInt(c.cid, 10) : null))
        .filter((cid) => cid != null && !isNaN(cid)),
    );

    logger.info(`[updateConsignment] Resolved container id set`, {
      consignment_id: id,
      newContainerIds: [...newContainerIds],
    });

    const normalizedData = {
      consignment_number: input.consignment_number,
      status: input.status,
      remarks: input.remarks,
      shipper: input.shipper,
      shipper_id: input.shipper_id,
      shipper_address: input.shipper_address,
      consignee: input.consignee,
      consignee_id: input.consignee_id,
      consignee_address: input.consignee_address,
      origin: input.origin,
      destination: input.destination,
      eform: input.eform,
      eform_date: normalizeDate(input.eform_date),
      bank: input.bank,
      bank_id: input.bank_id,
      consignment_value: input.consignment_value,
      payment_type: input.payment_type,
      vessel: input.vessel,
      voyage: input.voyage,
      eta: normalizeDate(input.eta),
      shipping_line_name: input.shipping_line_name,
      seal_no: input.seal_no,
      net_weight: input.net_weight,
      gross_weight: input.gross_weight,
      currency_code: input.currency_code,
      delivered: input.delivered,
      pending: input.pending,
      containers: JSON.stringify(input.containers),
      orders: JSON.stringify(input.orders),
    };

    const updateFields = Object.keys(normalizedData);
    const setClause = updateFields
      .map((key, i) => `${key} = $${i + 2}`)
      .join(", ");
    const values = [id, ...updateFields.map((key) => normalizedData[key])];
    const query = `UPDATE consignments SET ${setClause}, updated_at = CURRENT_TIMESTAMP WHERE id = $1 RETURNING *`;

    let updatedConsignment;
    let movedToInTransit = false;
    let finalEta = null;
    const containerDiffSummary = { released: [], added: [] };

    await withTransaction(async (client) => {
      const curRes = await client.query(
        `SELECT status::text AS status, eta::date::text AS eta
           FROM consignments WHERE id = $1 FOR UPDATE`,
        [id],
      );
      if (curRes.rowCount === 0) throw new Error("Consignment not found");
      const { status: currentStatus, eta: currentEta } = curRes.rows[0];

      const requestedStatus =
        input.status != null && String(input.status).trim() !== ""
          ? String(input.status).trim()
          : null;
      const statusChanged =
        requestedStatus !== null && requestedStatus !== currentStatus;
      const toYmd = async (v) => {
        const n = normalizeDate(v);
        if (!n) return null;
        const r = await client.query(`SELECT $1::date::text AS d`, [n]);
        return r.rows[0]?.d || null;
      };
      const requestedEta = await toYmd(input.eta);
      const etaRequestedChange =
        requestedEta !== null && requestedEta !== currentEta;

      if (
        isStatusLocked(currentStatus) &&
        (statusChanged || etaRequestedChange)
      ) {
        throw httpError(
          409,
          "STATUS_LOCKED",
          `This consignment is ${currentStatus}, so its status and ETA can no longer be changed.`,
        );
      }

      if (statusChanged) {
        await assertNotBackward(client, {
          entity: "consignment",
          current: currentStatus,
          target: requestedStatus,
        });
      }

      movedToInTransit = statusChanged && requestedStatus === LOCK_FROM_STATUS;

      const statusIdx = updateFields.indexOf("status");
      if (statusIdx !== -1) {
        values[statusIdx + 1] = statusChanged ? requestedStatus : currentStatus;
      }

      let nextEta = currentEta;
      if (etaRequestedChange) {
        await assertEtaInWindow(client, currentEta, requestedEta);
        nextEta = requestedEta;
      } else if (requestedEta === null && statusChanged) {
        const statusRow = await client.query(
          `SELECT order_status FROM statuses WHERE consignment_status = $1 AND status = true LIMIT 1`,
          [requestedStatus],
        );
        const resolvedStatus =
          statusRow.rows[0]?.order_status ?? requestedStatus;
        const etaResult = await calculateETA(client, resolvedStatus);
        const computed = await toYmd(etaResult.eta);

        logger.info(`[updateConsignment] ETA recomputed`, {
          consignment_id: id,
          resolvedStatus,
          computed,
        });

        if (computed && (!currentEta || computed >= currentEta)) {
          nextEta = computed;
        }
      }
      finalEta = nextEta;
      const etaChanged = !!nextEta && nextEta !== currentEta;

      const etaIdx = updateFields.indexOf("eta");
      if (etaIdx !== -1) values[etaIdx + 1] = nextEta || null;

      const updateResult = await withUserAudit(req, client, query, values);
      if (updateResult.rowCount === 0) {
        logger.warn(`[updateConsignment] No consignment found for update`, {
          consignment_id: id,
        });
        throw new Error("Consignment not found");
      }
      updatedConsignment = updateResult.rows[0];

      logger.info(`[updateConsignment] Consignment row updated`, {
        consignment_id: id,
        status: updatedConsignment.status,
        orders: updatedConsignment.orders,
      });

      const deleteResult = await client.query(
        `DELETE FROM container_consignment_history WHERE consignment_id = $1 RETURNING container_id`,
        [id],
      );
      containerDiffSummary.released = deleteResult.rows.map(
        (r) => r.container_id,
      );

      logger.info(
        `[updateConsignment] container_consignment_history rows deleted (released)`,
        {
          consignment_id: id,
          released_container_ids: containerDiffSummary.released,
          rows_deleted: deleteResult.rowCount,
        },
      );

      for (const cid of newContainerIds) {
        const insertResult = await client.query(
          `INSERT INTO container_consignment_history
             (container_id, consignment_id, assigned_at, created_at, created_by, active)
           VALUES ($1, $2, NOW(), NOW(), $3, true)
           RETURNING container_id`,
          [cid, id, userId],
        );
        if (insertResult.rowCount > 0) containerDiffSummary.added.push(cid);
      }

      logger.info(
        `[updateConsignment] container_consignment_history rows added`,
        {
          consignment_id: id,
          added_container_ids: containerDiffSummary.added,
        },
      );

      if (Array.isArray(data.assignments)) {
        const byOrderItem = data.assignments.reduce((acc, a) => {
          if (!a.shippingDetailId) return acc;
          (acc[a.shippingDetailId] ||= []).push(a);
          return acc;
        }, {});

        const orderItemIds = Object.keys(byOrderItem);
        logger.info(`[updateConsignment] Applying assignments to order_items`, {
          consignment_id: id,
          order_item_ids: orderItemIds,
          total_assignment_rows: data.assignments.length,
        });

        for (const [orderItemId, itemAssignments] of Object.entries(
          byOrderItem,
        )) {
          const newContainerDetails = itemAssignments.map((a) => ({
            container: { cid: a.containerCid, container_number: a.containerNo },
            assign_weight: a.assignedWeight,
            assign_total_box: a.assignedBoxes,
          }));

          const itemUpdateResult = await client.query(
            `UPDATE order_items SET container_details = $1 WHERE id = $2 RETURNING id`,
            [JSON.stringify(newContainerDetails), orderItemId],
          );

          if (itemUpdateResult.rowCount === 0) {
            logger.warn(
              `[updateConsignment] order_items update matched 0 rows`,
              {
                consignment_id: id,
                orderItemId,
              },
            );
          } else {
            logger.debug(
              `[updateConsignment] order_items.container_details updated`,
              {
                consignment_id: id,
                orderItemId,
                containers_assigned: newContainerDetails.length,
              },
            );
          }
        }
      } else {
        logger.info(`[updateConsignment] No assignments array provided`, {
          consignment_id: id,
        });
      }

      if (
        Array.isArray(data.cleared_item_ids) &&
        data.cleared_item_ids.length > 0
      ) {
        const clearedIds = data.cleared_item_ids
          .map((cid) => parseInt(cid, 10))
          .filter((cid) => !isNaN(cid));

        if (clearedIds.length > 0) {
          const clearResult = await client.query(
            `UPDATE order_items SET container_details = '[]'::jsonb WHERE id = ANY($1::int[]) RETURNING id`,
            [clearedIds],
          );

          logger.info(
            `[updateConsignment] Cleared container_details for removed shipment lines`,
            {
              consignment_id: id,
              requested_ids: clearedIds,
              rows_cleared: clearResult.rowCount,
              cleared_ids: clearResult.rows.map((r) => r.id),
            },
          );

          if (clearResult.rowCount !== clearedIds.length) {
            logger.warn(
              `[updateConsignment] Mismatch clearing order_items — some IDs not found`,
              {
                consignment_id: id,
                requested: clearedIds.length,
                cleared: clearResult.rowCount,
              },
            );
          }
        }
      } else {
        logger.info(`[updateConsignment] No cleared_item_ids provided`, {
          consignment_id: id,
        });
      }

      if (etaChanged) {
        await applyConsignmentEta(client, {
          consignmentId: Number(id),
          eta: nextEta,
          skipGuards: true,
        });
      }

      if (data.status !== undefined) {
        const logResult = await logToTracking(client, id, "status_updated", {
          newStatus: statusChanged ? requestedStatus : currentStatus,
          eta: nextEta,
        });
        if (!logResult.success) {
          logger.warn(`[updateConsignment] Tracking log failed`, {
            consignment_id: id,
            error: logResult.error,
          });
        } else {
          logger.info(`[updateConsignment] Tracking log recorded`, {
            consignment_id: id,
            newStatus: statusChanged ? requestedStatus : currentStatus,
            eta: nextEta,
          });
        }
      }
    });

    logger.info(`[updateConsignment] Consignment updated successfully`, {
      consignment_id: id,
      released: containerDiffSummary.released,
      added: containerDiffSummary.added,
    });

    if (movedToInTransit) {
      syncZohoOnInTransit(
        updatedConsignment?.consignment_number,
        req.user?.email ?? null,
      );
    }

    res.status(200).json({
      message: "Consignment updated",
      data: {
        ...updatedConsignment,
        statusColor: getStatusColor(updatedConsignment.status),
        shipperAddress: updatedConsignment.shipper_address || "",
        consigneeAddress: updatedConsignment.consignee_address || "",
        paymentType: updatedConsignment.payment_type || "",
        shippingLine: updatedConsignment.shipping_line || null,
        netWeight: updatedConsignment.net_weight || "0.00",
        containerDiff: {
          released: containerDiffSummary.released,
          added: containerDiffSummary.added,
          noChange: [...newContainerIds].filter(
            (cid) => !containerDiffSummary.added.includes(cid),
          ),
        },
      },
    });
  } catch (err) {
    logger.error(`[updateConsignment] Error updating consignment`, {
      consignment_id: id,
      message: err.message,
      code: err.code,
      stack: err.stack,
    });

    if (err.status) {
      return res
        .status(err.status)
        .json({ error: err.message, message: err.message, code: err.code });
    }
    if (err.message === "Consignment not found") {
      return res.status(404).json({ error: "Consignment not found" });
    }
    if (err.code === "23505") {
      return res
        .status(409)
        .json({ error: "Consignment number already exists" });
    }
    if (err.code === "23503") {
      return res.status(400).json({
        error: "Foreign key violation — container or user ID not found",
        details: err.detail,
      });
    }

    res
      .status(500)
      .json({ error: "Failed to update consignment", details: err.message });
  }
}

export async function deleteConsignment(req, res) {
  try {
    const { id } = req.params;
    await withTransaction(async (client) => {
      await logToTracking(client, id, "deleted", { reason: "user_request" });

      const result = await client.query(
        "DELETE FROM consignments WHERE id = $1 RETURNING id",
        [id],
      );
      if (result.rowCount === 0) {
        throw new Error("Consignment not found");
      }
    });
    res.json({ message: "Consignment deleted" });
  } catch (err) {
    console.error("Error deleting consignment:", err);
    if (err.message === "Consignment not found") {
      return res.status(404).json({ error: "Consignment not found" });
    }
    res.status(500).json({ error: "Failed to delete consignment" });
  }
}

export async function advanceStatus(req, res) {
  try {
    const numericId = Number(req.params.id);
    if (!Number.isInteger(numericId) || numericId <= 0) {
      return res.status(400).json({
        success: false,
        message: "Invalid consignment ID.",
        error: "Invalid consignment ID.",
      });
    }

    const { rows } = await pool.query(
      `SELECT id, status, consignment_number FROM consignments WHERE id = $1`,
      [numericId],
    );
    if (!rows.length) {
      return res.status(404).json({
        success: false,
        message: "Consignment not found",
        error: "Consignment not found",
      });
    }
    const currentStatus = rows[0].status;
    const consignmentNumber = rows[0].consignment_number;
    if (isConsignmentStatusLocked(currentStatus)) {
      return sendStatusLocked(res, currentStatus);
    }

    const statusResult = await pool.query(
      `SELECT id, consignment_status, order_status, container_status, days_offset, sorting_number, send_email
         FROM statuses
        WHERE status = true AND consignment_status IS NOT NULL
        ORDER BY sorting_number ASC`,
    );
    const statuses = statusResult.rows;
    const currentIndex = statuses.findIndex(
      (s) => s.consignment_status === currentStatus,
    );

    if (currentIndex === -1) {
      const msg = `Current status "${currentStatus}" is not part of the workflow; use manual status change`;
      return res.status(400).json({ success: false, message: msg, error: msg });
    }
    const nextRow = statuses[currentIndex + 1];
    if (!nextRow) {
      return res.status(400).json({
        success: false,
        message: "No next status available",
        error: "No next status available",
      });
    }
    const nextStatus = nextRow.consignment_status;

    let consignmentEta = null;
    if (nextStatus === "Delivered") {
      const assigned = await getAssignedItems(pool, "consignment", numericId);
      const { total, delivered } = await countDeliveredSlots(pool, assigned);
      if (total === 0 || delivered < total) {
        const msg = `Cannot advance to Delivered — ${delivered}/${total} items have "Shipment Delivered" status.`;
        return res
          .status(400)
          .json({ success: false, message: msg, error: msg });
      }
      consignmentEta = new Date().toISOString().split("T")[0];
    } else if (nextRow.order_status) {
      consignmentEta =
        (await calculateETA(pool, nextRow.order_status))?.eta ?? null;
    }
    const createdBy = await getActorLabel(pool, req);
    let updatedItems = [];
    await withTransaction(async (client) => {
      updatedItems = await applyConsignmentStatus(client, {
        consignmentId: numericId,
        statusRow: nextRow,
        previousStatus: currentStatus,
        eta: consignmentEta,
        createdBy,
        userId: req.user?.id,
        reason: "Advanced to next status",
      });
    });

    if (nextStatus === LOCK_FROM_STATUS) {
      syncZohoOnInTransit(consignmentNumber, req.user?.email ?? null);
    }

    return res.json({
      success: true,
      data: {
        previousStatus: currentStatus,
        newStatus: nextStatus,
        syncedStatus: nextRow.order_status,
        eta: consignmentEta,
        affectedItems: updatedItems.length,
      },
    });
  } catch (err) {
    logger.error("advanceStatus ERROR:", {
      message: err.message,
      code: err.code,
      detail: err.detail,
      hint: err.hint,
      stack: err.stack,
    });
    return res.status(500).json({
      success: false,
      message: "Failed",
      error: "Failed",
      details: err.message,
    });
  }
}

export async function changeConsignmentStatus(req, res) {
  try {
    const numericId = Number(req.params.id);
    if (!Number.isInteger(numericId) || numericId <= 0) {
      return res.status(400).json({
        success: false,
        message: "Invalid consignment ID.",
        error: "Invalid consignment ID.",
      });
    }

    const { newStatus, reason, days_offset } = req.body;
    if (!newStatus?.trim()) {
      return res.status(400).json({
        success: false,
        message: "newStatus is required",
        error: "newStatus is required",
      });
    }
    if (days_offset === undefined || days_offset === null) {
      return res.status(400).json({
        success: false,
        message: "days_offset is required",
        error: "days_offset is required",
      });
    }

    const statusRow = await getStatusRow(pool, "consignment", newStatus);
    if (!statusRow) {
      return res.status(400).json({
        success: false,
        message: `"${newStatus}" is not a valid consignment status`,
        error: `"${newStatus}" is not a valid consignment status`,
      });
    }
    const trimmedStatus = statusRow.consignment_status;

    const { rows } = await pool.query(
      `SELECT id, status, consignment_number FROM consignments WHERE id = $1`,
      [numericId],
    );
    if (!rows.length) {
      return res.status(404).json({
        success: false,
        message: "Consignment not found",
        error: "Consignment not found",
      });
    }
    const currentStatus = rows[0].status;
    const consignmentNumber = rows[0].consignment_number;
    if (isConsignmentStatusLocked(currentStatus)) {
      return sendStatusLocked(res, currentStatus);
    }
    if (currentStatus === trimmedStatus) {
      return res.status(400).json({
        success: false,
        message: "New status is the same as current status",
        error: "New status is the same as current status",
      });
    }

    const currentRank = await getStatusRank(pool, currentStatus);
    const nextRank =
      Number(statusRow.sorting_number) ||
      (await getStatusRank(pool, trimmedStatus));
    if (currentRank > 0 && nextRank > 0 && nextRank < currentRank) {
      const msg = `Cannot move consignment back from "${currentStatus}" to "${trimmedStatus}".`;
      return res.status(409).json({
        success: false,
        code: "STATUS_BACKWARD",
        message: msg,
        error: msg,
      });
    }

    const consignmentEta =
      trimmedStatus === "Delivered"
        ? new Date().toISOString().split("T")[0]
        : new Date(Date.now() + Number(days_offset) * 86400000)
            .toISOString()
            .split("T")[0];
    const createdBy = await getActorLabel(pool, req);
    let updatedItems = [];
    await withTransaction(async (client) => {
      updatedItems = await applyConsignmentStatus(client, {
        consignmentId: numericId,
        statusRow,
        previousStatus: currentStatus,
        eta: consignmentEta,
        createdBy,
        userId: req.user?.id,
        reason: reason || "Manual status change",
        daysOffset: Number(days_offset),
      });
    });

    if (trimmedStatus === LOCK_FROM_STATUS) {
      syncZohoOnInTransit(consignmentNumber, req.user?.email ?? null);
    }

    return res.json({
      success: true,
      message: `Status changed to "${trimmedStatus}"`,
      data: {
        previousStatus: currentStatus,
        newStatus: trimmedStatus,
        syncedStatus: statusRow.order_status,
        newEta: consignmentEta,
        daysOffset: Number(days_offset),
        affectedItems: updatedItems.length,
        affectedOrders: new Set(updatedItems.map((i) => i.order_id)).size,
      },
    });
  } catch (err) {
    logger.error("Error changing consignment status:", err);
    return res.status(500).json({
      success: false,
      message: "Failed to change status",
      error: "Failed to change status",
      details: err.message,
    });
  }
}

export async function updateConsignmentEta(req, res) {
  try {
    const numericId = Number(req.params.id);
    if (!Number.isInteger(numericId) || numericId <= 0) {
      return res.status(400).json({
        success: false,
        message: "Invalid consignment ID.",
        error: "Invalid consignment ID.",
      });
    }

    const { eta } = req.body || {};
    if (!eta || !/^\d{4}-\d{2}-\d{2}$/.test(eta)) {
      const msg = "eta is required in YYYY-MM-DD format";
      return res.status(400).json({
        success: false,
        code: "ETA_INVALID",
        message: msg,
        error: msg,
      });
    }

    let result;
    await withTransaction(async (client) => {
      result = await applyConsignmentEta(client, {
        consignmentId: numericId,
        eta,
      });
    });

    return res.json({
      success: true,
      message: `ETA updated for ${result.affectedContainers} container(s) and ${result.affectedItems} item(s)${result.skippedItems ? `. ${result.skippedItems} item(s) skipped (Shipment Delivered or Ready for Delivery)` : ""}`,
      data: result,
    });
  } catch (err) {
    if (err.status) {
      return res.status(err.status).json({
        success: false,
        code: err.code,
        message: err.message,
        error: err.message,
      });
    }
    logger.error("updateConsignmentEta ERROR:", err);
    return res.status(500).json({
      success: false,
      message: "Failed to update ETA",
      error: "Failed to update ETA",
      details: err.message,
    });
  }
}

export async function logManifestPrint(req, res) {
  if (!req.user) {
    return res
      .status(401)
      .json({ success: false, message: "Authentication required" });
  }
  const consignmentId = parseInt(req.params.id, 10);
  if (isNaN(consignmentId) || consignmentId <= 0) {
    return res
      .status(400)
      .json({ success: false, message: "Invalid consignment ID." });
  }
  const documentType = String(req.body?.document_type || "")
    .trim()
    .substring(0, 100);
  if (!documentType) {
    return res
      .status(400)
      .json({ success: false, message: "document_type is required" });
  }
  try {
    const { rows } = await pool.query(
      `INSERT INTO manifest_print_logs (consignment_id, user_id, user_email, document_type)
       VALUES ($1, $2, $3, $4)
       RETURNING id, printed_at`,
      [consignmentId, req.user.id ?? null, req.user.email, documentType],
    );
    return res.status(201).json({ success: true, data: rows[0] });
  } catch (err) {
    console.error("Error in logManifestPrint:", err);
    return res
      .status(500)
      .json({ success: false, message: "Something went wrong!" });
  }
}

export async function getManifestPrints(req, res) {
  if (!req.user) {
    return res
      .status(401)
      .json({ success: false, message: "Authentication required" });
  }
  const consignmentId = parseInt(req.params.id, 10);
  if (isNaN(consignmentId) || consignmentId <= 0) {
    return res
      .status(400)
      .json({ success: false, message: "Invalid consignment ID." });
  }
  try {
    const { rows } = await pool.query(
      `SELECT id, user_id, user_email, document_type, printed_at
       FROM manifest_print_logs
       WHERE consignment_id = $1
       ORDER BY printed_at DESC, id DESC`,
      [consignmentId],
    );
    return res.json({ success: true, data: rows });
  } catch (err) {
    console.error("Error in getManifestPrints:", err);
    return res
      .status(500)
      .json({ success: false, message: "Something went wrong!" });
  }
}

export async function uploadConsignmentAttachments(req, res) {
  const files = req.files || [];
  try {
    const consignmentId = parseInt(req.params.id, 10);
    if (isNaN(consignmentId) || consignmentId <= 0) {
      return res.status(400).json({ error: "Invalid consignment ID." });
    }
    if (files.length === 0) {
      return res.status(400).json({ error: "No files uploaded." });
    }

    const exists = await pool.query(
      "SELECT 1 FROM consignments WHERE id = $1",
      [consignmentId],
    );
    if (exists.rowCount === 0) {
      throw new Error("Consignment not found");
    }

    const createdBy = String(req.user?.id ?? req.user?.email ?? "unknown");
    const params = [];
    const tuples = files.map((f, i) => {
      const isImage = f.mimetype.startsWith("image/");
      const o = i * 7;
      params.push(
        consignmentId,
        f.path,
        f.filename,
        isImage ? "image" : "raw",
        isImage ? "upload" : "authenticated",
        createdBy,
        f.originalname,
      );
      return `($${o + 1}, $${o + 2}, $${o + 3}, $${o + 4}, $${o + 5}, NOW(), $${o + 6}, $${o + 7})`;
    });

    const result = await pool.query(
      `INSERT INTO consignment_attachment
         (consignment_id, url, public_id, resource_type, delivery_type, created_at, created_by, original_name)
       VALUES ${tuples.join(",")}
       RETURNING *`,
      params,
    );

    res.status(201).json({
      message: "Files uploaded successfully",
      data: result.rows.map(withViewUrl),
    });
  } catch (err) {
    await Promise.all(
      files.map((f) =>
        cloudinary.uploader
          .destroy(f.filename, {
            resource_type: f.mimetype.startsWith("image/") ? "image" : "raw",
            type: f.mimetype.startsWith("image/") ? "upload" : "authenticated",
          })
          .catch(() => {}),
      ),
    );
    console.error("uploadConsignmentAttachments error:", err);
    res.status(500).json({ error: err.message || "Failed to upload files" });
  }
}

export async function deleteConsignmentAttachment(req, res) {
  try {
    const consignmentId = parseInt(req.params.id, 10);
    const attachmentId = parseInt(req.params.attachmentId, 10);
    if (!consignmentId || !attachmentId) {
      return res.status(400).json({ error: "Invalid ID." });
    }

    const { rows } = await pool.query(
      `SELECT * FROM consignment_attachment WHERE id = $1 AND consignment_id = $2`,
      [attachmentId, consignmentId],
    );
    if (rows.length === 0) {
      return res.status(404).json({ error: "Attachment not found" });
    }
    const att = rows[0];

    await cloudinary.uploader
      .destroy(att.public_id, {
        resource_type: att.resource_type,
        type: att.delivery_type,
      })
      .catch((e) => console.warn("Cloudinary delete failed:", e.message));

    await pool.query(`DELETE FROM consignment_attachment WHERE id = $1`, [
      attachmentId,
    ]);
    res.json({ message: "Attachment deleted" });
  } catch (err) {
    console.error("deleteConsignmentAttachment error:", err);
    res.status(500).json({ error: "Failed to delete attachment" });
  }
}
