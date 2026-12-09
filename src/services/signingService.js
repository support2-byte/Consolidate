import crypto from "crypto";
import pool from "../db/pool.js";
import logger from "./logger.js";
import { sendSigningEmail } from "./sendSigningEmail.js";
import { SIGNING_TEMPLATE_VERSION } from "./signingDocuments.js";
import { renderSigningDocument } from "./signingDocs.js";
import { generateAndUploadBookingSnapshot } from "../utils/bookingDocSnapshot.js";

const FORM_BASE_URL = process.env.FORM_BASE_URL || "http://localhost:5174";

const ORDERS_CONTROLLER_PATH = "../modules/orders/order.controller.js";

export const sha256 = (v) =>
  crypto.createHash("sha256").update(String(v)).digest("hex");

export const newToken = () => crypto.randomBytes(32).toString("base64url");

export const newOtp = () =>
  String(crypto.randomInt(0, 1000000)).padStart(6, "0");

export const hashOtp = (otp, tokenHash) =>
  crypto
    .createHmac("sha256", process.env.SIGNING_SECRET || tokenHash)
    .update(String(otp))
    .digest("hex");

export const safeEqualHex = (a, b) => {
  const x = Buffer.from(String(a || ""), "hex");
  const y = Buffer.from(String(b || ""), "hex");
  return x.length > 0 && x.length === y.length && crypto.timingSafeEqual(x, y);
};

export const canonicalJson = (v) => {
  if (v === undefined || v === null) return "null";
  if (typeof v !== "object") return JSON.stringify(v);
  if (Array.isArray(v)) return `[${v.map(canonicalJson).join(",")}]`;
  return `{${Object.keys(v)
    .filter((k) => v[k] !== undefined)
    .sort()
    .map((k) => `${JSON.stringify(k)}:${canonicalJson(v[k])}`)
    .join(",")}}`;
};

export const logAudit = async (
  db,
  {
    requestId,
    partyId = null,
    event,
    actor = null,
    ip = null,
    userAgent = null,
    meta = {},
  },
) => {
  try {
    await db.query(
      `INSERT INTO signing_audit_log
         (request_id, party_id, event, actor, ip_address, user_agent, meta)
       VALUES ($1, $2, $3, $4, $5, $6, $7)`,
      [requestId, partyId, event, actor, ip, userAgent, JSON.stringify(meta)],
    );
  } catch (err) {
    logger.error("signing audit write failed", { event, error: err.message });
    throw err;
  }
};

export const formatAddress = (v) => {
  if (!v) return "";
  let obj = null;
  if (typeof v === "object") obj = v;
  else {
    const s = String(v).trim();
    if (!s.startsWith("{")) return s;
    try {
      obj = JSON.parse(s);
    } catch {
      return s;
    }
  }
  return [obj.address, obj.street2, obj.city, obj.state, obj.zip, obj.country]
    .map((x) => String(x ?? "").trim())
    .filter(Boolean)
    .join(", ");
};

export const captureOrderPdfData = async (orderId) => {
  const { getPdfData } = await import(ORDERS_CONTROLLER_PATH);
  const fake = {
    statusCode: 200,
    body: null,
    status(code) {
      this.statusCode = code;
      return this;
    },
    json(body) {
      this.body = body;
      return this;
    },
  };
  await getPdfData({ params: { orderId: String(orderId) } }, fake);
  if (fake.statusCode !== 200 || !fake.body) {
    const err = new Error(fake.body?.error || "Could not load order data");
    err.status = fake.statusCode === 404 ? 404 : 502;
    throw err;
  }
  return fake.body;
};

export const buildPartyView = (pdf, role, receiverId = null) => {
  const receivers = pdf.receivers || [];
  const ownReceiver =
    role === "receiver"
      ? receivers.find((r) => String(r.id) === String(receiverId)) || null
      : null;

  const party =
    role === "sender"
      ? {
          name: pdf.sender?.name,
          contact: pdf.sender?.contact,
          address: pdf.sender?.address,
          email: pdf.sender?.email,
          ref: pdf.sender?.ref,
        }
      : {
          name: ownReceiver?.receiverName,
          contact: ownReceiver?.receiverContact,
          address: ownReceiver?.receiverAddress,
          email: ownReceiver?.receiverEmail,
          ref: null,
        };

  const visibleReceivers =
    role === "receiver" ? [ownReceiver].filter(Boolean) : receivers;

  return {
    id: pdf.id,
    rgl_booking_number: pdf.rgl_booking_number,
    booking_ref: pdf.booking_ref,
    system_number: pdf.system_number ?? "",
    gd_number: pdf.gd_number ?? "",
    transport_type: pdf.transport_type,
    place_of_loading: pdf.place_of_loading,
    final_destination: pdf.final_destination,
    place_of_delivery: pdf.place_of_delivery,
    created_at: pdf.created_at,
    associated_container: pdf.associated_container ?? "",
    goods_description: pdf.goods_description ?? "",
    consignment: pdf.consignment || null,
    consignments: pdf.consignments || [],

    sender_name: party.name || "",
    sender_company: party.name || "",
    sender_contact: party.contact || "",
    sender_address: formatAddress(party.address),
    sender_email: party.email || "",
    sender_ref: party.ref || "",
    sender_cnic: "",
    sender_passport_number: "",
    sender_trade_license: "",
    sender_emirates_id: "",
    sender_kyc_approved: false,
    sender_signature_url: "",

    receivers: visibleReceivers.map((r) => ({
      id: r.id,
      receiverName: r.receiverName || "",
      receiverAddress: formatAddress(r.receiverAddress),
      shippingdetails: r.shippingdetails || [],
      containers: r.containers || [],
    })),
  };
};

export const buildDocumentSnapshot = ({ docKey, role, orderData }) => {
  const snapshot = JSON.parse(
    JSON.stringify({
      templateVersion: SIGNING_TEMPLATE_VERSION,
      docKey,
      role,
      capturedAt: new Date().toISOString(),
      orderData,
    }),
  );
  return { snapshot, hash: sha256(canonicalJson(snapshot)) };
};

export const recomputeRequestStatus = async (db, requestId) => {
  const { rows } = await db.query(
    `SELECT
       COUNT(*) FILTER (WHERE status <> 'revoked')::int  AS active,
       COUNT(*) FILTER (WHERE status = 'submitted')::int AS submitted
     FROM signing_request_parties WHERE request_id = $1`,
    [requestId],
  );
  const { active, submitted } = rows[0];
  const status =
    active > 0 && submitted === active
      ? "completed"
      : submitted > 0
        ? "partial"
        : "pending";
  await db.query(
    `UPDATE signing_requests
        SET status = $2,
            updated_at = NOW(),
            completed_at = CASE WHEN $2 = 'completed' THEN COALESCE(completed_at, NOW()) ELSE NULL END
      WHERE id = $1 AND status <> 'revoked'`,
    [requestId, status],
  );
  return status;
};

export const sendSigningById = async (partyId, { actor = "system" } = {}) => {
  const { rows } = await pool.query(
    `SELECT p.*,
            r.status       AS request_status,
            r.expires_at, r.subject, r.message, r.cc_emails, r.bcc_emails,
            r.request_no,  r.company_id, r.order_id,
            c.company      AS company_name,
            c.logo_url     AS company_logo_url,
            COALESCE(o.rgl_booking_number, bc.form_id) AS rgl_booking_number,
            COALESCE((
              SELECT json_agg(d.doc_title ORDER BY d.id)
                FROM signing_request_documents d WHERE d.party_id = p.id
            ), '[]'::json) AS doc_titles
       FROM signing_request_parties p
       JOIN signing_requests r ON r.id = p.request_id
       LEFT JOIN companies c   ON c.id = r.company_id
       LEFT JOIN orders o      ON o.id = r.order_id
       LEFT JOIN booking_confirmations bc ON bc.id = r.booking_form_id
      WHERE p.id = $1`,
    [partyId],
  );
  if (!rows.length) return { success: false, error: "Signing party not found" };

  const p = rows[0];
  const skip = (message) => ({ success: false, skipped: true, message });

  if (p.submitted_at) return skip("This party has already signed");
  if (p.request_status === "revoked" || p.status === "revoked")
    return skip("This request was revoked");
  if (new Date(p.expires_at) < new Date())
    return skip("This request has expired. Extend it before resending");

  const token = newToken();
  const tokenHash = sha256(token);
  const otp = newOtp();

  await pool.query(
    `UPDATE signing_request_parties
        SET token_hash = $2, otp_hash = $3, otp_attempts = 0, otp_verified_at = NULL
      WHERE id = $1`,
    [partyId, tokenHash, hashOtp(otp, tokenHash)],
  );

  const result = await sendSigningEmail({
    recipientEmail: p.email,
    recipientName: p.name,
    partyRole: p.role,
    subject: p.subject,
    message: p.message,
    companyName: p.company_name,
    companyLogo: p.company_logo_url,
    documents: p.doc_titles,
    requiredFields: p.required_fields,
    signLink: `${FORM_BASE_URL}/sign/${token}`,
    otp,
    expiresAt: p.expires_at,
    requestNo: p.request_no,
    orderNo: p.rgl_booking_number,
    ccEmails: p.cc_emails,
    bccEmails: p.bcc_emails,
  });

  if (!result.success) {
    await pool.query(
      `UPDATE signing_request_parties
          SET email_status = 'failed', email_attempts = email_attempts + 1,
              email_last_error = $2
        WHERE id = $1`,
      [partyId, result.error],
    );
    await logAudit(pool, {
      requestId: p.request_id,
      partyId,
      event: "email_failed",
      actor,
      meta: { error: result.error },
    });
    return result;
  }

  await pool.query(
    `UPDATE signing_request_parties
        SET email_status = 'sent', email_attempts = email_attempts + 1,
            email_last_error = NULL, sent_at = NOW(),
            status = CASE WHEN status = 'pending' THEN 'sent' ELSE status END
      WHERE id = $1`,
    [partyId],
  );
  await logAudit(pool, {
    requestId: p.request_id,
    partyId,
    event: "email_sent",
    actor,
    meta: { to: p.email, documents: p.doc_titles.length },
  });
  return { success: true };
};

export const enqueueSigningEmail = async (db, partyId) => {
  const { rows } = await db.query(
    `INSERT INTO signing_email_queue (request_id, party_id, recipient_email, recipient_name)
     SELECT p.request_id, p.id, p.email, p.name
       FROM signing_request_parties p
      WHERE p.id = $1
        AND NOT EXISTS (
          SELECT 1 FROM signing_email_queue q
           WHERE q.party_id = p.id AND q.status = 'pending'
        )
     RETURNING id, request_id`,
    [partyId],
  );
  if (rows.length) {
    await logAudit(db, {
      requestId: rows[0].request_id,
      partyId,
      event: "email_queued",
      meta: { queueId: rows[0].id },
    });
    return rows[0].id;
  }
  const { rows: existing } = await db.query(
    `SELECT id FROM signing_email_queue WHERE party_id = $1 AND status = 'pending' ORDER BY id DESC LIMIT 1`,
    [partyId],
  );
  return existing[0]?.id || null;
};

export const settleSigningQueue = async (queueId, result) => {
  const failed = !result.success && !result.skipped;
  const status = result.success
    ? "sent"
    : result.skipped
      ? "skipped"
      : "failed";
  const { rows } = await pool.query(
    `UPDATE signing_email_queue
        SET status = $2::varchar,
            attempts = attempts + CASE WHEN $3::boolean THEN 1 ELSE 0 END,
            sent_at = CASE WHEN $2::varchar = 'sent' THEN NOW() ELSE sent_at END,
            last_error = $4::text
      WHERE id = $1
    RETURNING id, recipient_email, status, attempts, last_error, created_at, sent_at`,
    [
      queueId,
      status,
      result.success || failed,
      result.success ? null : result.error || result.message || null,
    ],
  );
  return rows[0] || null;
};

export const sendSigningQueueById = async (queueId) => {
  const { rows } = await pool.query(
    `SELECT party_id FROM signing_email_queue WHERE id = $1`,
    [queueId],
  );
  if (!rows.length) return { success: false, error: "Queue entry not found" };
  return sendSigningById(rows[0].party_id, { actor: "system" });
};

export const sendSigningNow = async (partyId, { actor = "system" } = {}) => {
  const queueId = await enqueueSigningEmail(pool, partyId);
  const result = await sendSigningById(partyId, { actor });
  if (queueId) await settleSigningQueue(queueId, result);
  return result;
};

export const renderFinalForDocument = (row) =>
  renderSigningDocument({
    docKey: row.doc_key,
    snapshot: row.snapshot,
    companyName: row.company_name,
    issuedAt: row.submitted_at,
    submission: {
      idType: row.id_type,
      idNumber: row.id_number,
      tradeLicenseNumber: row.trade_license_number,
      signatureDataUrl: row.signature_data_url,
      expectedShipDate: row.expected_ship_date,
      record: {
        signerName: row.signer_name,
        signedAt: row.submitted_at,
        requestNo: row.request_no,
        signedHash: row.signed_hash,
      },
    },
  });

export const finalizeParty = async (partyId) => {
  const { rows } = await pool.query(
    `SELECT d.id, d.doc_key, d.snapshot, d.final_url, d.signed_hash, r.request_no,
            p.name AS signer_name, c.company AS company_name,
            p.submitted_at, p.id_type, p.id_number, p.trade_license_number,
            p.signature_data_url,
            to_char(p.expected_ship_date, 'YYYY-MM-DD') AS expected_ship_date
       FROM signing_request_documents d
       JOIN signing_request_parties p ON p.id = d.party_id
       JOIN signing_requests r        ON r.id = d.request_id
       LEFT JOIN companies c          ON c.id = r.company_id
      WHERE d.party_id = $1 AND d.signed_at IS NOT NULL AND d.final_url IS NULL
      ORDER BY d.id`,
    [partyId],
  );
  for (const row of rows) {
    try {
      await finalizeDocumentRow(row);
    } catch (err) {
      logger.error("signing finalize failed", {
        documentId: row.id,
        message: err?.message,
      });
    }
  }
};

export const finalizeDocumentRow = async (row) => {
  const html = renderFinalForDocument(row);
  const url = await generateAndUploadBookingSnapshot(
    html,
    `${row.request_no}_${row.doc_key}_${row.id}`,
  );
  if (!url) throw new Error("Snapshot upload returned no URL");
  await pool.query(
    `UPDATE signing_request_documents
        SET final_url = $2, final_html_sha256 = $3, finalized_at = NOW()
      WHERE id = $1 AND final_url IS NULL`,
    [row.id, url, sha256(html)],
  );
  return url;
};

export const buildBookingView = async (db, bookingFormId, role) => {
  const { rows: bcRows } = await db.query(
    `SELECT bc.id, bc.form_id, bc.mode, bc.total_qty, bc.total_weight, row_to_json(c.*) AS company
       FROM booking_confirmations bc JOIN companies c ON c.id = bc.company_id
      WHERE bc.id = $1`,
    [bookingFormId],
  );
  const bc = bcRows[0];
  if (!bc) throw new Error("Booking form not found");
  const [{ rows: items }, { rows: senders }, { rows: receivers }] =
    await Promise.all([
      db.query(
        `SELECT category, subcategory, type, qty, weight, place_of_loading, place_of_destination
         FROM booking_confirmation_items WHERE booking_form_id = $1 ORDER BY id`,
        [bookingFormId],
      ),
      db.query(
        `SELECT * FROM booking_confirmation_senders WHERE booking_form_id = $1`,
        [bookingFormId],
      ),
      db.query(
        `SELECT * FROM booking_confirmation_receivers WHERE booking_form_id = $1`,
        [bookingFormId],
      ),
    ]);
  const snd = senders[0] || {};
  const rcv = receivers[0] || {};
  const self = role === "sender" ? snd : rcv;
  const other = role === "sender" ? rcv : snd;
  const c = bc.company || {};
  return {
    kind: "booking",
    formId: bc.form_id,
    mode: bc.mode,
    totalQty: Number(bc.total_qty),
    totalWeight: Number(bc.total_weight),
    company: {
      company: c.company,
      address: c.address,
      phone: c.phone,
      email: c.email,
      logoUrl: c.logo_url || c.logoUrl || "",
      primaryColor: c.primary_color || c.primaryColor || "",
    },
    self: {
      role,
      name: self.name,
      company: role === "receiver" ? self.company_name : "",
      address: self.address,
      contact: self.phone,
      email: self.email,
    },
    other: { name: other.name, contact: other.phone },
    items: items.map((i) => ({
      qty: i.qty,
      weight: i.weight,
      category: i.category,
      subcategory: i.subcategory,
      type: i.type,
      portOfLoading: i.place_of_loading,
      portOfDestination: i.place_of_destination,
    })),
  };
};

export const findPriorEvidence = async (db, { orderId, role, email }) => {
  if (!orderId || !email) return null;
  const table =
    role === "sender"
      ? "booking_confirmation_senders"
      : "booking_confirmation_receivers";
  const { rows } = await db.query(
    `SELECT p.id, p.id_type, p.id_number, p.id_doc_url,
            p.trade_license_number, p.trade_license_doc_url
       FROM booking_confirmations bc
       JOIN ${table} b ON b.booking_form_id = bc.id
       JOIN signing_request_parties p
         ON p.booking_party_type = $2 AND p.booking_party_id = b.id AND p.submitted_at IS NOT NULL
       JOIN signing_request_documents d
         ON d.party_id = p.id AND d.doc_key = 'booking_confirmation' AND d.review_decision = 'approved'
      WHERE bc.imported_order_id = $1
        AND lower(b.email) = lower($3)
        AND p.id_number IS NOT NULL AND p.id_doc_url IS NOT NULL
        AND p.trade_license_number IS NOT NULL AND p.trade_license_doc_url IS NOT NULL
      ORDER BY d.reviewed_at DESC
      LIMIT 1`,
    [orderId, role, email],
  );
  return rows[0] || null;
};

export const submissionDigest = ({
  idType,
  idNumber,
  idDocUrl,
  tradeLicenseNumber,
  tradeLicenseDocUrl,
  expectedShipDate,
}) =>
  sha256(
    canonicalJson({
      idType: idType || null,
      idNumber: idNumber || null,
      idDocUrl: idDocUrl || null,
      tradeLicenseNumber: tradeLicenseNumber || null,
      tradeLicenseDocUrl: tradeLicenseDocUrl || null,
      expectedShipDate: expectedShipDate
        ? String(expectedShipDate).slice(0, 10)
        : null,
    }),
  );
