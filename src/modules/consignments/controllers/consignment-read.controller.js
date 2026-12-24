import pool from "../../../db/pool.js";
import { resolvedConsignmentSql } from "../../../services/orders/assignedRows.js";
import {
  canEditConsignmentRow,
  getConsignmentStatusRanks,
  normalizeDate,
  withViewUrl,
} from "./consignment.shared.js";

const assignedPairsSql = (consignmentId) => `
  SELECT c.detail_id, c.cid
    FROM (
      SELECT DISTINCT ON (h.detail_id, h.cid)
             h.detail_id, h.cid, h.action_type,
             ${resolvedConsignmentSql("h")} AS consignment_id
        FROM container_assignment_history h
       WHERE h.detail_id IN (
         SELECT detail_id FROM container_assignment_history
          WHERE consignment_id = ${consignmentId}
       )
       ORDER BY h.detail_id, h.cid, h.id DESC
    ) c
   WHERE c.action_type = 'ASSIGN' AND c.consignment_id = ${consignmentId}
`;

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

export async function getConsignmentById(req, res) {
  try {
    const { id } = req.params;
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
        FROM (${assignedPairsSql("$1")}) a
        JOIN order_items oi ON oi.id = a.detail_id
        `,
        [numericId],
      );
      orderIds = activeOrdersRes.rows.map((r) => r.order_id);

      const statusRes = await client.query(
        "SELECT order_status, sorting_number FROM statuses WHERE order_status IS NOT NULL",
      );

      statusRes.rows.reduce((acc, row) => {
        if (row.order_status) {
          acc[row.order_status] = row.sorting_number || 0;
        }
        return acc;
      }, {});

      let linkedOrders = [];
      let minReceiverEta = null;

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
              SELECT x.cid FROM (${assignedPairsSql("$1")}) x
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
      remarks = "",
      vessel_id = "",
      voyage = "",
      date_field = "created_at",
      date_from = "",
      date_to = "",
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
        cons.vessel,
        cons.voyage,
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
        FROM (${assignedPairsSql("cons.id")}) a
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

    if (String(remarks).trim()) {
      whereClauses.push(
        `(cons.remarks ILIKE '%sno%' OR cons.remarks ILIKE '%sr no%')`,
      );
      whereClauses.push(`cons.remarks ILIKE $${queryParams.length + 1}`);
      queryParams.push(
        `%${String(remarks)
          .trim()
          .replace(/[\\%_]/g, "\\$&")}%`,
      );
    }

    if (String(vessel_id).trim()) {
      whereClauses.push(`cons.vessel::text = $${queryParams.length + 1}`);
      queryParams.push(String(vessel_id).trim());
    }

    if (String(voyage).trim()) {
      whereClauses.push(`btrim(cons.voyage) = $${queryParams.length + 1}`);
      queryParams.push(String(voyage).trim());
    }

    const dateColumn = date_field === "eta" ? "cons.eta" : "cons.created_at";
    const isIsoDate = (v) => /^\d{4}-\d{2}-\d{2}$/.test(String(v).trim());
    if (isIsoDate(date_from)) {
      whereClauses.push(
        `${dateColumn}::date >= $${queryParams.length + 1}::date`,
      );
      queryParams.push(String(date_from).trim());
    }
    if (isIsoDate(date_to)) {
      whereClauses.push(
        `${dateColumn}::date <= $${queryParams.length + 1}::date`,
      );
      queryParams.push(String(date_to).trim());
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
    let voyages = [];
    if (String(vessel_id).trim()) {
      const voyageRes = await pool.query(
        `SELECT DISTINCT btrim(voyage) AS voyage
         FROM consignments
         WHERE vessel::text = $1 AND btrim(COALESCE(voyage, '')) <> ''
         ORDER BY voyage`,
        [String(vessel_id).trim()],
      );
      voyages = voyageRes.rows.map((r) => r.voyage);
    }

    const remarkRes = await pool.query(
      `SELECT DISTINCT btrim(remarks) AS remarks
       FROM consignments
       WHERE (remarks ILIKE '%sno%' OR remarks ILIKE '%sr no%')
       ORDER BY remarks`,
    );
    const remark_options = remarkRes.rows.map((r) => r.remarks);

    res.json({ data, total, voyages, remark_options });
  } catch (err) {
    console.error("Error fetching consignments:", err);
    res.status(500).json({ error: "Failed to fetch consignments" });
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
