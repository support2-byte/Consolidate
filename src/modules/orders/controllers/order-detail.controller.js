import logger from "../../../lib/logger.js";
import pool from "../../../db/pool.js";
import { ASSIGNED_ROWS_SQL as assignedRows } from "../../../services/orders/assignedRows.js";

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
      "s.cnic AS sender_cnic, s.emirates_id AS sender_emirates_id, s.passport_number AS sender_passport_number",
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
        r.cnic, r.emirates_id, r.passport_number,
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
          } catch {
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
    } catch {}

    let parsedGatepass = [];
    try {
      parsedGatepass =
        typeof orderRow.gatepass === "string"
          ? JSON.parse(orderRow.gatepass)
          : orderRow.gatepass || [];
    } catch {}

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
        } catch {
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
