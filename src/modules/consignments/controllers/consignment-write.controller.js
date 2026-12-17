import {
  applyConsignmentEta,
  assertEtaInWindow,
  assertNotBackward,
  httpError,
  isStatusLocked,
} from "../../../services/orders/statusSync.js";
import { calculateETA } from "../../../services/orders/calculateEta.js";
import logger from "../../../lib/logger.js";
import pool from "../../../db/pool.js";
import { uploadConsignmentInvoicesToZoho } from "../../zoho-invoices/zoho-invoice.service.js";
import { withTransaction } from "../../../lib/transaction.js";
import { withUserAudit } from "../../../middleware/dbAudit.js";
import {
  LOCK_FROM_STATUS,
  canEditConsignmentRow,
  getConsignmentStatusRanks,
  normalizeDate,
  syncZohoOnInTransit,
} from "./consignment.shared.js";
import { getStatusColor } from "./consignment-read.controller.js";
import { resolveVesselId } from "../../../services/consignments/resolveVesselId.js";

function isValidDate(dateString) {
  if (!dateString) return false;
  const normalized = dateString.toString().split("T")[0];
  const date = new Date(normalized);
  return !isNaN(date.getTime()) && normalized.match(/^\d{4}-\d{2}-\d{2}$/);
}

function validateConsignmentFields(
  {
    consignment_number,
    shipper,
    consignee,
    origin,
    destination,
    eform,
    eform_date,
    consignment_value,
    voyage,
    eta,
    containers,
    orders,
  },
  { allowEmpty = false } = {},
) {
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
  if (!Array.isArray(containers) || (!allowEmpty && containers.length < 1))
    errors.push("containers (at least one required)");
  if (!Array.isArray(orders) || (!allowEmpty && orders.length < 1))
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
      vessel_name: String(data.vessel_name || "").trim(),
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

    let newConsignment = null;
    let ccNew = [];

    await withTransaction(async (client) => {
      dbData.vessel = await resolveVesselId(
        client,
        input.vessel,
        input.vessel_name,
      );

      const keys = Object.keys(dbData);
      const values = Object.values(dbData);
      const placeholders = keys.map((_, i) => `$${i + 1}`).join(", ");
      const columns = keys.join(", ");
      const insertQuery = `INSERT INTO consignments (${columns}) VALUES (${placeholders}) RETURNING *`;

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

    const validationErrors = validateConsignmentFields(input, {
      allowEmpty: true,
    });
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
        const stillAssigned = new Set(
          (Array.isArray(data.assignments) ? data.assignments : [])
            .map((a) => parseInt(a.shippingDetailId, 10))
            .filter((n) => !isNaN(n)),
        );
        const clearedIds = data.cleared_item_ids
          .map((cid) => parseInt(cid, 10))
          .filter((cid) => !isNaN(cid) && !stillAssigned.has(cid));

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
