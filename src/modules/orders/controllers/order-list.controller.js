import pool from "../../../db/pool.js";
import {
  ASSIGNED_ROWS_SQL as assignedRows,
  assignedRowsSql,
  resolvedConsignmentSql,
} from "../../../services/orders/assignedRows.js";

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

    const { booking_ref, container_id, consignment_id, pol, pod } = req.query;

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
        r.cnic AS party_cnic,
        r.emirates_id AS party_emirates_id,
        r.passport_number AS party_passport,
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
        s.cnic AS sender_cnic,
        s.emirates_id AS sender_emirates_id,
        s.passport_number AS sender_passport,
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
        sender_ids: {
          cnic: row.sender_cnic || "",
          emiratesId: row.sender_emirates_id || "",
          passport: row.sender_passport || "",
        },
        rfd_date: row.rfd_date || null,
        receivers: receivers.map(
          ({ party_cnic, party_emirates_id, party_passport, ...rest }) => ({
            ...rest,
            partyIds: {
              cnic: party_cnic || "",
              emiratesId: party_emirates_id || "",
              passport: party_passport || "",
            },
          }),
        ),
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
