import {
  applyConsignmentEta,
  applyConsignmentStatus,
  countDeliveredSlots,
  getActorLabel,
  getAssignedItems,
  getStatusRank,
  getStatusRow,
} from "../../../services/orders/statusSync.js";
import { calculateETA } from "../../../services/orders/calculateEta.js";
import logger from "../../../lib/logger.js";
import pool from "../../../db/pool.js";
import { withTransaction } from "../../../lib/transaction.js";
import { LOCK_FROM_STATUS, syncZohoOnInTransit } from "./consignment.shared.js";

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

const loadConsignmentForStatusChange = async (res, numericId) => {
  const { rows } = await pool.query(
    `SELECT id, status, consignment_number FROM consignments WHERE id = $1`,
    [numericId],
  );
  if (!rows.length) {
    res.status(404).json({
      success: false,
      message: "Consignment not found",
      error: "Consignment not found",
    });
    return null;
  }
  const currentStatus = rows[0].status;
  if (isConsignmentStatusLocked(currentStatus)) {
    sendStatusLocked(res, currentStatus);
    return null;
  }
  return { currentStatus, consignmentNumber: rows[0].consignment_number };
};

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

    const loaded = await loadConsignmentForStatusChange(res, numericId);
    if (!loaded) return;
    const { currentStatus, consignmentNumber } = loaded;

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

    const loaded = await loadConsignmentForStatusChange(res, numericId);
    if (!loaded) return;
    const { currentStatus, consignmentNumber } = loaded;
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
        ...req.etaOptions,
      });
    });

    const updated = [
      result.updatedContainers && `${result.affectedContainers} container(s)`,
      result.updatedItems && `${result.affectedItems} item(s)`,
    ].filter(Boolean);

    return res.json({
      success: true,
      message: `${updated.length ? `ETA updated for the consignment, ${updated.join(" and ")}` : "Consignment ETA updated"}${result.skippedItems ? `. ${result.skippedItems} item(s) skipped (Shipment Delivered or Ready for Delivery)` : ""}`,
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
