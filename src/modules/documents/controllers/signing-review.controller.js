import { logAudit } from "../../../services/signing/signingService.js";
import logger from "../../../lib/logger.js";
import pool from "../../../db/pool.js";
import { actorOf } from "./documents.shared.js";

const parseReview = (req) => {
  const decision = String(req.body?.decision || "");
  const note = String(req.body?.note || "")
    .trim()
    .slice(0, 500);
  if (!["approved", "rejected"].includes(decision))
    return { error: "decision must be approved or rejected" };
  if (decision === "rejected" && !note)
    return { error: "Please give a reason for rejecting" };
  return { decision, note };
};

export const reviewSigningDocument = async (req, res) => {
  const requestId = parseInt(req.params.id, 10);
  const docId = parseInt(req.params.docId, 10);
  const r = parseReview(req);
  if (r.error)
    return res.status(400).json({ success: false, message: r.error });
  try {
    const { rows } = await pool.query(
      `UPDATE signing_request_documents
          SET review_decision = $3, review_note = $4, reviewed_at = NOW(), reviewed_by = $5
        WHERE id = $1 AND request_id = $2 AND signed_at IS NOT NULL
        RETURNING party_id`,
      [docId, requestId, r.decision, r.note || null, String(actorOf(req))],
    );
    if (!rows.length)
      return res
        .status(409)
        .json({ success: false, message: "Nothing to review: not signed yet" });
    await logAudit(pool, {
      requestId,
      partyId: rows[0].party_id,
      event: `document_${r.decision}`,
      actor: actorOf(req),
      meta: { documentId: docId, note: r.note },
    });
    return res.json({ success: true });
  } catch (err) {
    logger.error("reviewSigningDocument failed", { error: err.message });
    return res
      .status(500)
      .json({ success: false, message: "Could not save the review" });
  }
};

export const reviewSigningParty = async (req, res) => {
  const requestId = parseInt(req.params.id, 10);
  const partyId = parseInt(req.params.partyId, 10);
  const r = parseReview(req);
  if (r.error)
    return res.status(400).json({ success: false, message: r.error });
  try {
    const { rowCount } = await pool.query(
      `UPDATE signing_request_documents
          SET review_decision = $3, review_note = $4, reviewed_at = NOW(), reviewed_by = $5
        WHERE party_id = $1 AND request_id = $2 AND signed_at IS NOT NULL
          AND review_decision IS NULL`,
      [partyId, requestId, r.decision, r.note || null, String(actorOf(req))],
    );
    if (!rowCount)
      return res
        .status(409)
        .json({ success: false, message: "No signed, unreviewed documents" });
    await logAudit(pool, {
      requestId,
      partyId,
      event: `party_${r.decision}`,
      actor: actorOf(req),
      meta: { documents: rowCount, note: r.note },
    });
    return res.json({ success: true, updated: rowCount });
  } catch (err) {
    logger.error("reviewSigningParty failed", { error: err.message });
    return res
      .status(500)
      .json({ success: false, message: "Could not save the review" });
  }
};

const overviewPartySql = (role) => {
  const table =
    role === "sender"
      ? "booking_confirmation_senders"
      : "booking_confirmation_receivers";
  const companyName = role === "receiver" ? "x.company_name" : "NULL::text";
  return `
    LEFT JOIN LATERAL (
      SELECT COALESCE(json_agg(pp.party ORDER BY pp.pid), '[]'::json) AS rows
        FROM (
          SELECT x.id AS pid,
                 json_build_object(
                   'id', x.id,
                   'name', x.name,
                   'email', x.email,
                   'phone', x.phone,
                   'address', x.address,
                   'companyName', ${companyName},
                   'state', CASE
                     WHEN sp.id IS NOT NULL THEN
                       CASE
                         WHEN d.signed_at IS NOT NULL THEN COALESCE(d.review_decision, 'review')
                         WHEN sp.status = 'revoked' THEN 'cancelled'
                         WHEN sp.opened_at IS NOT NULL THEN 'opened'
                         WHEN sp.sent_at IS NULL THEN 'queued'
                         ELSE 'waiting'
                       END
                     WHEN sub.id IS NOT NULL OR x.booking_submitted_at IS NOT NULL THEN 'submitted'
                     ELSE 'waiting'
                   END,
                   'managed', sp.id IS NOT NULL,
                   'submittedAt', COALESCE(sp.submitted_at, x.booking_submitted_at),
                   'viaKyc', sp.kyc_form_id IS NOT NULL,
                   'kycFormId', sp.kyc_form_id,
                   'kycAttachments', (SELECT COALESCE(json_agg(json_build_object('id', ka.id, 'url', ka.url, 'docType', ka.doc_type) ORDER BY ka.id), '[]'::json)
                                       FROM kyc_form_attachments ka WHERE ka.form_id = sp.kyc_form_id),
                   'kycCustomerRef', kf.customer_ref,
                   'evidenceSource', CASE
                     WHEN sp.kyc_form_id IS NOT NULL THEN 'kyc'
                     WHEN sp.reused_from_party_id IS NOT NULL THEN 'previous'
                     WHEN COALESCE(sp.id_number, sp.trade_license_number, NULLIF(sub.emirates_id, ''), NULLIF(sub.passport_number, ''), sub.trade_license_number) IS NOT NULL THEN 'submitted' END,
                   'idType', COALESCE(sp.id_type,
                     CASE WHEN NULLIF(kf.emirates_id, '') IS NOT NULL THEN 'emirates_id'
                          WHEN NULLIF(kf.passport_number, '') IS NOT NULL THEN 'passport' END,
                     CASE WHEN sub.emirates_id IS NOT NULL AND sub.emirates_id <> '' THEN 'emirates_id'
                          WHEN sub.passport_number IS NOT NULL AND sub.passport_number <> '' THEN 'passport' END),
                   'idNumber', COALESCE(sp.id_number, NULLIF(kf.emirates_id, ''), NULLIF(kf.passport_number, ''), NULLIF(sub.emirates_id, ''), NULLIF(sub.passport_number, '')),
                   'idDocUrl', COALESCE(sp.id_doc_url, att.emirates_doc_url, att.passport_doc_url),
                   'tradeLicenseNumber', COALESCE(sp.trade_license_number, NULLIF(kf.trade_license, ''), sub.trade_license_number),
                   'tradeLicenseDocUrl', COALESCE(sp.trade_license_doc_url, att.trade_license_doc_url),
                   'signatureUrl', COALESCE(sp.signature_data_url, sub.signature_url),
                   'formUrl', COALESCE(d.final_url, sub.form_url),
                   'reviewNote', d.review_note,
                   'reviewedAt', d.reviewed_at,
                   'requestId', sp.request_id,
                   'requestNo', sr.request_no,
                   'documentId', d.id
                 ) AS party
            FROM ${table} x
            LEFT JOIN LATERAL (
              SELECT p.* FROM signing_request_parties p
               WHERE p.booking_party_type = '${role}' AND p.booking_party_id = x.id
               ORDER BY p.id DESC LIMIT 1
            ) sp ON true
            LEFT JOIN kyc_form kf ON kf.id = sp.kyc_form_id
            LEFT JOIN signing_requests sr ON sr.id = sp.request_id
            LEFT JOIN signing_request_documents d
              ON d.party_id = sp.id AND d.doc_key = 'booking_confirmation'
            LEFT JOIN LATERAL (
              SELECT s2.* FROM booking_confirmation_submissions s2
               WHERE s2.participant_type = '${role}' AND s2.form_submitter_id = x.id
               ORDER BY s2.submitted_at DESC LIMIT 1
            ) sub ON true
            LEFT JOIN booking_confirmation_attachment att ON att.submission_id = sub.id
           WHERE x.booking_form_id = bc.id
        ) pp
    ) ${role}s ON true`;
};

export const getBookingOverview = async (req, res) => {
  try {
    const { rows } = await pool.query(`
      SELECT bc.id, bc.form_id, bc.mode, bc.subject, bc.total_qty, bc.total_weight,
             bc.created_at, bc.imported_order_id,
             to_char(bc.expected_ship_date, 'YYYY-MM-DD') AS expected_ship_date,
             o.rgl_booking_number AS imported_rgl_booking_number,
             c.company AS company_name,
             COALESCE(items.rows, '[]'::json) AS items,
             senders.rows AS senders,
             receivers.rows AS receivers
        FROM booking_confirmations bc
        JOIN companies c ON c.id = bc.company_id
        LEFT JOIN orders o ON o.id = bc.imported_order_id
        LEFT JOIN LATERAL (
          SELECT json_agg(json_build_object(
                   'category', i.category, 'subcategory', i.subcategory, 'type', i.type,
                   'qty', i.qty, 'weight', i.weight,
                   'portOfLoading', i.place_of_loading,
                   'portOfDestination', i.place_of_destination
                 ) ORDER BY i.id) AS rows
            FROM booking_confirmation_items i WHERE i.booking_form_id = bc.id
        ) items ON true
        ${overviewPartySql("sender")}
        ${overviewPartySql("receiver")}
       ORDER BY bc.created_at DESC
       LIMIT 500`);
    return res.json({ success: true, bookings: rows });
  } catch (err) {
    logger.error("getBookingOverview failed", { error: err.message });
    return res.status(500).json({
      success: false,
      message: "Failed to load booking confirmations",
    });
  }
};

export const getOrderDocuments = async (req, res) => {
  const orderId = Number(req.params.orderId);
  if (!Number.isInteger(orderId)) {
    return res.status(400).json({ success: false, message: "Invalid order" });
  }
  try {
    const { rows: signed } = await pool.query(
      `SELECT d.id AS document_id, d.request_id, d.doc_key, d.doc_title AS title,
              p.role, p.name AS party_name, p.status AS party_status,
              COALESCE(p.sent_at, r.created_at) AS sent_at,
              d.signed_at, d.review_decision, d.final_url
         FROM signing_request_documents d
         JOIN signing_request_parties p ON p.id = d.party_id
         JOIN signing_requests r ON r.id = d.request_id
         LEFT JOIN booking_confirmations bc ON bc.id = r.booking_form_id
        WHERE r.order_id = $1 OR bc.imported_order_id = $1`,
      [orderId],
    );
    const { rows: legacy } = await pool.query(
      `SELECT sub.id AS submission_id, sub.participant_type AS role,
              COALESCE(s.name, rc.name) AS party_name,
              bc.created_at AS sent_at, sub.submitted_at AS signed_at,
              sub.form_url AS final_url
         FROM booking_confirmation_submissions sub
         LEFT JOIN booking_confirmation_senders s
                ON sub.participant_type = 'sender' AND s.id = sub.form_submitter_id
         LEFT JOIN booking_confirmation_receivers rc
                ON sub.participant_type = 'receiver' AND rc.id = sub.form_submitter_id
         JOIN booking_confirmations bc
           ON bc.id = COALESCE(s.booking_form_id, rc.booking_form_id)
        WHERE bc.imported_order_id = $1
          AND NOT EXISTS (
            SELECT 1 FROM signing_request_parties sp
             WHERE sp.booking_party_type = sub.participant_type
               AND sp.booking_party_id = sub.form_submitter_id)`,
      [orderId],
    );
    const documents = [
      ...signed.map((d) => ({
        source: "signing",
        documentId: d.document_id,
        requestId: d.request_id,
        title: d.title,
        role: d.role,
        partyName: d.party_name,
        sentAt: d.sent_at,
        signedAt: d.signed_at,
        decision: d.review_decision,
        cancelled: d.party_status === "revoked",
        finalUrl: d.final_url,
      })),
      ...legacy.map((d) => ({
        source: "legacy",
        submissionId: d.submission_id,
        title: "Booking Confirmation",
        role: d.role,
        partyName: d.party_name,
        sentAt: d.sent_at,
        signedAt: d.signed_at,
        decision: null,
        cancelled: false,
        finalUrl: d.final_url,
      })),
    ].sort((a, b) => new Date(b.sentAt || 0) - new Date(a.sentAt || 0));
    return res.json({ success: true, documents });
  } catch (err) {
    logger.error("getOrderDocuments failed", { error: err.message });
    return res
      .status(500)
      .json({ success: false, message: "Failed to load documents" });
  }
};
