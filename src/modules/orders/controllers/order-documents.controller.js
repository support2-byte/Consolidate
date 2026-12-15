import pool from "../../../db/pool.js";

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
    partyIds: {
      cnic: row.receiver_cnic || "",
      emiratesId: row.receiver_order_emirates_id || "",
      passport: row.receiver_order_passport || "",
    },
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
        r.cnic AS receiver_cnic,
        r.emirates_id AS receiver_order_emirates_id,
        r.passport_number AS receiver_order_passport,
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
      s.cnic AS sender_cnic,
      s.emirates_id AS sender_order_emirates_id,
      s.passport_number AS sender_order_passport,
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
      partyIds: {
        cnic: orderRow.sender_cnic || "",
        emiratesId: orderRow.sender_order_emirates_id || "",
        passport: orderRow.sender_order_passport || "",
      },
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
