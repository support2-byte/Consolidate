import {
  BOOKING_DOCUMENT,
  FIELD_LABELS,
  REQUIRED_FIELDS,
  SIGNING_DOCUMENTS,
  SIGNING_TEMPLATE_VERSION,
  getDocumentByKey,
} from "../../../services/signing/signingDocuments.js";
import {
  buildBookingView,
  buildDocumentSnapshot,
  buildPartyView,
  captureOrderPdfData,
  enqueueSigningEmail,
  findPriorEvidence,
  formatAddress,
  logAudit,
  recomputeRequestStatus,
  renderFinalForDocument,
  sendSigningNow,
} from "../../../services/signing/signingService.js";
import crypto from "crypto";
import { findKycEvidence } from "../../../services/kyc/kycEvidence.js";
import logger from "../../../lib/logger.js";
import pool from "../../../db/pool.js";
import { renderSigningDocument } from "../../../services/signing/signingDocs.js";
import {
  CONSENT_TEXT,
  EMAIL_RE,
  actorOf,
  ipOf,
  normEmail,
  uaOf,
} from "./documents.shared.js";

export const getSigningRegistry = (req, res) =>
  res.json({
    templateVersion: SIGNING_TEMPLATE_VERSION,
    documents: SIGNING_DOCUMENTS,
    requiredFields: REQUIRED_FIELDS.map((key) => ({
      key,
      label: FIELD_LABELS[key],
    })),
    consentText: CONSENT_TEXT,
  });

export const createSigningRequest = async (req, res) => {
  const b = req.body || {};
  const orderId = parseInt(b.orderId, 10);
  const companyId = parseInt(b.companyId, 10);

  if (!orderId || !companyId) {
    return res
      .status(400)
      .json({ success: false, message: "orderId and companyId are required" });
  }

  const docKeys = [...new Set(Array.isArray(b.documents) ? b.documents : [])];
  if (!docKeys.length) {
    return res
      .status(400)
      .json({ success: false, message: "Select at least one document" });
  }
  const docs = docKeys.map(getDocumentByKey);
  if (docs.some((d) => !d)) {
    return res
      .status(400)
      .json({ success: false, message: "Unknown document selected" });
  }

  const cleanList = (v) =>
    [
      ...new Set(
        (Array.isArray(v) ? v : []).map((e) => String(e).trim().toLowerCase()),
      ),
    ].filter(Boolean);
  const cc = cleanList(b.cc);
  const bccAll = cleanList(b.bcc);
  const bcc = bccAll.filter((e) => !cc.includes(e));
  if (bccAll.length !== bcc.length) {
    return res.status(400).json({
      success: false,
      message: "The same address is in both Cc and Bcc. Keep it in one.",
    });
  }
  if ([...cc, ...bcc].some((e) => !EMAIL_RE.test(e))) {
    return res.status(400).json({
      success: false,
      message: "One or more Cc/Bcc emails are invalid",
    });
  }

  const days = Math.min(Math.max(parseInt(b.expiresInDays, 10) || 14, 1), 60);

  let pdf;
  try {
    pdf = await captureOrderPdfData(orderId);
  } catch (err) {
    logger.error("captureOrderPdfData failed", {
      orderId,
      error: err.message,
      stack: err.stack,
    });
    return res.status(err.status || 502).json({
      success: false,
      message:
        err.status === 404 ? "Order not found" : "Could not load order data",
    });
  }

  const emailOverrides = b.emails || {};
  const plans = [];
  const pickEmail = (key, fallback) =>
    String(emailOverrides[key] || fallback || "")
      .trim()
      .toLowerCase();

  if (docs.some((d) => d.role === "sender")) {
    plans.push({
      role: "sender",
      receiverId: null,
      name: pdf.sender?.name || "",
      email: pickEmail("sender", pdf.sender?.email),
      phone: pdf.sender?.contact || "",
      address: formatAddress(pdf.sender?.address),
      ref: pdf.sender?.ref || null,
      label: "Sender",
    });
  }
  if (docs.some((d) => d.role === "receiver")) {
    const wanted =
      Array.isArray(b.receiverIds) && b.receiverIds.length
        ? b.receiverIds.map(String)
        : null;
    const receivers = (pdf.receivers || []).filter(
      (r) => !wanted || wanted.includes(String(r.id)),
    );
    if (!receivers.length) {
      return res.status(400).json({
        success: false,
        message: "This order has no receiver to sign the selected documents",
      });
    }
    receivers.forEach((r) =>
      plans.push({
        role: "receiver",
        receiverId: r.id,
        name: r.receiverName || "",
        email: pickEmail(`receiver:${r.id}`, r.receiverEmail),
        phone: r.receiverContact || "",
        address: formatAddress(r.receiverAddress),
        ref: r.receiverRef || r.receiver_ref || r.ref || null,
        label: `Receiver ${r.receiverName || r.id}`,
      }),
    );
  }

  const missing = plans.filter((p) => !EMAIL_RE.test(p.email));
  if (missing.length) {
    return res.status(400).json({
      success: false,
      code: "EMAIL_REQUIRED",
      message: `A valid email is required for: ${missing.map((m) => m.label).join(", ")}`,
      parties: missing.map((m) => ({ role: m.role, receiverId: m.receiverId })),
    });
  }

  const reuseOn = b.reuseEvidence !== false;
  for (const plan of plans) {
    plan.prior = reuseOn
      ? await findPriorEvidence(pool, {
          orderId,
          role: plan.role,
          email: plan.email,
        })
      : null;
    plan.kyc =
      reuseOn && !plan.prior
        ? await findKycEvidence(pool, {
            customerRef: plan.ref,
            email: plan.email,
          })
        : null;
  }

  const client = await pool.connect();
  let requestId;
  let requestNo;
  const partyIds = [];
  try {
    await client.query("BEGIN");

    const { rows: reqRows } = await client.query(
      `INSERT INTO signing_requests
         (kind, order_id, company_id, subject, message, cc_emails, bcc_emails,
          expires_at, created_by)
       VALUES ('undertaking', $1, $2, $3, $4, $5, $6, NOW() + ($7 || ' days')::interval, $8)
       RETURNING id`,
      [
        orderId,
        companyId,
        String(b.subject || "").trim() || null,
        String(b.message || "").trim() || null,
        cc,
        bcc,
        String(days),
        actorOf(req),
      ],
    );
    requestId = reqRows[0].id;
    requestNo = `SGN-${String(requestId).padStart(6, "0")}`;
    await client.query(
      `UPDATE signing_requests SET request_no = $2 WHERE id = $1`,
      [requestId, requestNo],
    );

    for (const plan of plans) {
      const { rows: pRows } = await client.query(
        `INSERT INTO signing_request_parties
           (request_id, role, order_receiver_id, name, email, phone, address,
            party_ref, required_fields, reused_from_party_id, kyc_form_id)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
         RETURNING id`,
        [
          requestId,
          plan.role,
          plan.receiverId,
          plan.name,
          plan.email,
          plan.phone,
          plan.address,
          plan.ref,
          JSON.stringify(
            plan.prior || plan.kyc ? ["signature"] : REQUIRED_FIELDS,
          ),
          plan.prior?.id || null,
          plan.kyc?.id || null,
        ],
      );
      const partyId = pRows[0].id;
      partyIds.push(partyId);
      await enqueueSigningEmail(client, partyId);

      const orderData = buildPartyView(pdf, plan.role, plan.receiverId);
      for (const doc of docs.filter((d) => d.role === plan.role)) {
        const { snapshot, hash } = buildDocumentSnapshot({
          docKey: doc.key,
          role: plan.role,
          orderData,
        });
        await client.query(
          `INSERT INTO signing_request_documents
             (request_id, party_id, doc_key, doc_title, template_version,
              snapshot, snapshot_hash)
           VALUES ($1, $2, $3, $4, $5, $6, $7)`,
          [
            requestId,
            partyId,
            doc.key,
            doc.title,
            SIGNING_TEMPLATE_VERSION,
            JSON.stringify(snapshot),
            hash,
          ],
        );
      }
    }

    await logAudit(client, {
      requestId,
      event: "request_created",
      actor: actorOf(req),
      ip: ipOf(req),
      userAgent: uaOf(req),
      meta: { orderId, documents: docKeys, parties: plans.length },
    });

    await client.query("COMMIT");
  } catch (err) {
    await client.query("ROLLBACK").catch(() => {});
    logger.error("createSigningRequest failed", { error: err.message });
    return res
      .status(500)
      .json({ success: false, message: "Failed to create signing request" });
  } finally {
    client.release();
  }

  return res.status(201).json({
    success: true,
    requestId,
    requestNo,
    queued: partyIds.length,
    total: partyIds.length,
    parties: plans.map((p) => ({
      role: p.role,
      name: p.name,
      reused: !!(p.prior || p.kyc),
      reusedFrom: p.prior ? "signing" : p.kyc ? "kyc" : null,
    })),
  });
};

const generateFormId = () => `CONFIRMATION-${crypto.randomInt(100000, 999999)}`;

const validParty = (x) =>
  Boolean(x?.name?.trim() && x?.phone?.trim() && x?.address?.trim()) &&
  EMAIL_RE.test(normEmail(x?.email));

export const createBookingSigningRequest = async (req, res) => {
  const b = req.body || {};
  const { companyId, subject, message, mode, sender, receiver, items } = b;
  if (!companyId)
    return res.status(400).json({ message: "Company is required" });
  if (!validParty(sender))
    return res.status(400).json({
      message: "Sender name, a valid email, phone, and address are required",
    });
  if (!validParty(receiver))
    return res.status(400).json({
      message: "Receiver name, a valid email, phone, and address are required",
    });
  if (!subject?.trim() || !message?.trim() || !mode?.trim())
    return res
      .status(400)
      .json({ message: "Subject, message, and mode are required" });

  const senderEmail = normEmail(sender.email);
  const receiverEmail = normEmail(receiver.email);
  if (senderEmail === receiverEmail)
    return res.status(400).json({
      message: "Sender and receiver must use different email addresses",
    });

  const list = (v) => [
    ...new Set((Array.isArray(v) ? v : []).map(normEmail).filter(Boolean)),
  ];
  const cc = list(b.cc);
  const bcc = list(b.bcc).filter((e) => !cc.includes(e));
  if ([...cc, ...bcc].some((e) => !EMAIL_RE.test(e)))
    return res
      .status(400)
      .json({ message: "One or more Cc/Bcc addresses are invalid" });
  if ([...cc, ...bcc].some((e) => e === senderEmail || e === receiverEmail))
    return res.status(400).json({
      message: "Sender and receiver emails cannot be repeated in Cc/Bcc",
    });

  const itemList = Array.isArray(items) ? items : [];
  if (!itemList.length)
    return res.status(400).json({ message: "Add at least one item" });
  const badItem = itemList.find(
    (i) =>
      !i.category ||
      !i.subcategory ||
      !i.type ||
      !i.portOfLoading ||
      !i.portOfDestination ||
      !(Number(i.qty) > 0) ||
      !(Number(i.weight) > 0),
  );
  if (badItem)
    return res.status(400).json({
      message:
        "Every item needs category, subcategory, type, ports, qty and weight",
    });

  const days = Math.min(Math.max(parseInt(b.expiresInDays, 10) || 14, 1), 60);
  const client = await pool.connect();
  const partyIds = [];
  let formCode;
  let requestNo;
  try {
    await client.query("BEGIN");

    const totalQty = itemList.reduce((n, i) => n + Number(i.qty), 0);
    const totalWeight = itemList.reduce((n, i) => n + Number(i.weight), 0);
    let bc = null;
    for (let attempt = 0; attempt < 5 && !bc; attempt++) {
      await client.query("SAVEPOINT form_id");
      try {
        const r = await client.query(
          `INSERT INTO booking_confirmations
             (company_id, mode, subject, message, total_qty, total_weight, created_by, form_id)
           VALUES ($1,$2,$3,$4,$5,$6,$7,$8) RETURNING id, form_id`,
          [
            companyId,
            mode.trim(),
            subject.trim(),
            message.trim(),
            totalQty,
            totalWeight,
            req.user?.id,
            generateFormId(),
          ],
        );
        bc = r.rows[0];
      } catch (err) {
        await client.query("ROLLBACK TO SAVEPOINT form_id");
        if (err.code !== "23505") throw err;
      }
    }
    if (!bc) throw new Error("Could not generate a unique form id");
    formCode = bc.form_id;

    for (const i of itemList) {
      await client.query(
        `INSERT INTO booking_confirmation_items
           (booking_form_id, category, subcategory, type, qty, weight, place_of_loading, place_of_destination,
            place_of_loading_id, place_of_destination_id)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)`,
        [
          bc.id,
          i.category,
          i.subcategory,
          i.type,
          Number(i.qty),
          Number(i.weight),
          i.portOfLoading,
          i.portOfDestination,
          i.portOfLoadingId != null && i.portOfLoadingId !== ""
            ? String(i.portOfLoadingId)
            : null,
          i.portOfDestinationId != null && i.portOfDestinationId !== ""
            ? String(i.portOfDestinationId)
            : null,
        ],
      );
    }

    const { rows: sRows } = await client.query(
      `INSERT INTO booking_confirmation_senders (uuid, booking_form_id, name, email, phone, address)
       VALUES ($1,$2,$3,$4,$5,$6) RETURNING id`,
      [
        crypto.randomUUID(),
        bc.id,
        sender.name.trim(),
        senderEmail,
        sender.phone.trim(),
        sender.address.trim(),
      ],
    );
    const { rows: rRows } = await client.query(
      `INSERT INTO booking_confirmation_receivers
         (uuid, booking_form_id, name, email, phone, address, company_name, role)
       VALUES ($1,$2,$3,$4,$5,$6,$7,'to') RETURNING id`,
      [
        crypto.randomUUID(),
        bc.id,
        receiver.name.trim(),
        receiverEmail,
        receiver.phone.trim(),
        receiver.address.trim(),
        (receiver.company || "").trim(),
      ],
    );

    const { rows: reqRows } = await client.query(
      `INSERT INTO signing_requests
         (kind, booking_form_id, company_id, subject, message, cc_emails, bcc_emails, expires_at, created_by)
       VALUES ('booking', $1, $2, $3, $4, $5, $6, NOW() + ($7 || ' days')::interval, $8) RETURNING id`,
      [
        bc.id,
        companyId,
        subject.trim(),
        message.trim(),
        cc,
        bcc,
        String(days),
        actorOf(req),
      ],
    );
    const requestId = reqRows[0].id;
    requestNo = `SGN-${String(requestId).padStart(6, "0")}`;
    await client.query(
      `UPDATE signing_requests SET request_no = $2 WHERE id = $1`,
      [requestId, requestNo],
    );

    const parties = [
      {
        role: "sender",
        bookingId: sRows[0].id,
        name: sender.name,
        email: senderEmail,
        phone: sender.phone,
        address: sender.address,
      },
      {
        role: "receiver",
        bookingId: rRows[0].id,
        name: receiver.name,
        email: receiverEmail,
        phone: receiver.phone,
        address: receiver.address,
      },
    ];
    for (const pt of parties) {
      const kyc = await findKycEvidence(client, { email: pt.email });
      const { rows: pr } = await client.query(
        `INSERT INTO signing_request_parties
           (request_id, role, name, email, phone, address, required_fields,
            booking_party_type, booking_party_id, kyc_form_id)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$2,$8,$9) RETURNING id`,
        [
          requestId,
          pt.role,
          pt.name.trim(),
          pt.email,
          pt.phone.trim(),
          pt.address.trim(),
          JSON.stringify(kyc ? ["signature"] : REQUIRED_FIELDS),
          pt.bookingId,
          kyc?.id || null,
        ],
      );
      partyIds.push(pr[0].id);
      await enqueueSigningEmail(client, pr[0].id);
      const view = await buildBookingView(client, bc.id, pt.role);
      const { snapshot, hash } = buildDocumentSnapshot({
        docKey: BOOKING_DOCUMENT.key,
        role: pt.role,
        orderData: view,
      });
      await client.query(
        `INSERT INTO signing_request_documents
           (request_id, party_id, doc_key, doc_title, template_version, snapshot, snapshot_hash)
         VALUES ($1,$2,$3,$4,$5,$6,$7)`,
        [
          requestId,
          pr[0].id,
          BOOKING_DOCUMENT.key,
          BOOKING_DOCUMENT.title,
          SIGNING_TEMPLATE_VERSION,
          JSON.stringify(snapshot),
          hash,
        ],
      );
    }

    await logAudit(client, {
      requestId,
      event: "request_created",
      actor: actorOf(req),
      ip: ipOf(req),
      userAgent: uaOf(req),
      meta: { kind: "booking", formId: formCode },
    });
    await client.query("COMMIT");
  } catch (err) {
    await client.query("ROLLBACK").catch(() => {});
    logger.error("createBookingSigningRequest failed", { error: err.message });
    return res
      .status(500)
      .json({ message: "Failed to save booking confirmation" });
  } finally {
    client.release();
  }

  return res.status(201).json({
    success: true,
    formId: formCode,
    requestNo,
    queued: partyIds.length,
    total: partyIds.length,
  });
};

export const reissueBookingParty = async (req, res) => {
  const requestId = parseInt(req.params.id, 10);
  const partyId = parseInt(req.params.partyId, 10);
  const client = await pool.connect();
  let newPartyId;
  let requestNo;
  try {
    await client.query("BEGIN");
    const { rows } = await client.query(
      `SELECT p.*, r.booking_form_id, r.company_id, r.subject, r.message, r.cc_emails, r.bcc_emails, r.kind,
              d.review_decision
         FROM signing_request_parties p
         JOIN signing_requests r ON r.id = p.request_id
         JOIN signing_request_documents d ON d.party_id = p.id AND d.doc_key = 'booking_confirmation'
        WHERE p.id = $1 AND p.request_id = $2`,
      [partyId, requestId],
    );
    const old = rows[0];
    if (!old || old.kind !== "booking" || old.review_decision !== "rejected") {
      await client.query("ROLLBACK");
      return res.status(409).json({
        success: false,
        message: "Only a rejected booking confirmation can be reissued",
      });
    }
    const { rows: reqRows } = await client.query(
      `INSERT INTO signing_requests
         (kind, booking_form_id, company_id, subject, message, cc_emails, bcc_emails, expires_at, created_by)
       VALUES ('booking', $1, $2, $3, $4, $5, $6, NOW() + interval '14 days', $7) RETURNING id`,
      [
        old.booking_form_id,
        old.company_id,
        old.subject,
        old.message,
        old.cc_emails,
        old.bcc_emails,
        actorOf(req),
      ],
    );
    const newRequestId = reqRows[0].id;
    requestNo = `SGN-${String(newRequestId).padStart(6, "0")}`;
    await client.query(
      `UPDATE signing_requests SET request_no = $2 WHERE id = $1`,
      [newRequestId, requestNo],
    );
    const { rows: pr } = await client.query(
      `INSERT INTO signing_request_parties
         (request_id, role, name, email, phone, address, required_fields, booking_party_type, booking_party_id)
       VALUES ($1,$2,$3,$4,$5,$6,$7,$2,$8) RETURNING id`,
      [
        newRequestId,
        old.role,
        old.name,
        old.email,
        old.phone,
        old.address,
        JSON.stringify(REQUIRED_FIELDS),
        old.booking_party_id,
      ],
    );
    newPartyId = pr[0].id;
    await enqueueSigningEmail(client, newPartyId);
    const view = await buildBookingView(client, old.booking_form_id, old.role);
    const { snapshot, hash } = buildDocumentSnapshot({
      docKey: BOOKING_DOCUMENT.key,
      role: old.role,
      orderData: view,
    });
    await client.query(
      `INSERT INTO signing_request_documents
         (request_id, party_id, doc_key, doc_title, template_version, snapshot, snapshot_hash)
       VALUES ($1,$2,$3,$4,$5,$6,$7)`,
      [
        newRequestId,
        newPartyId,
        BOOKING_DOCUMENT.key,
        BOOKING_DOCUMENT.title,
        SIGNING_TEMPLATE_VERSION,
        JSON.stringify(snapshot),
        hash,
      ],
    );
    await logAudit(client, {
      requestId: newRequestId,
      partyId: newPartyId,
      event: "request_created",
      actor: actorOf(req),
      meta: { kind: "booking", reissuedFromParty: partyId },
    });
    await client.query("COMMIT");
  } catch (err) {
    await client.query("ROLLBACK").catch(() => {});
    logger.error("reissueBookingParty failed", { error: err.message });
    return res
      .status(500)
      .json({ success: false, message: "Could not reissue" });
  } finally {
    client.release();
  }
  return res.json({ success: true, requestNo, queued: true });
};

export const listSigningRequests = async (req, res) => {
  try {
    const orderId = parseInt(req.query.orderId, 10) || null;
    const status = String(req.query.status || "").trim() || null;
    const kind = ["undertaking", "booking"].includes(req.query.kind)
      ? req.query.kind
      : null;
    const { rows } = await pool.query(
      `SELECT r.id, r.request_no, r.kind, r.order_id, o.rgl_booking_number,
              bc.form_id AS booking_form_code, to_char(bc.expected_ship_date, 'YYYY-MM-DD') AS expected_ship_date,
              r.company_id, c.company AS company_name, r.status, r.subject,
              r.expires_at, r.created_by, r.created_at, r.completed_at,
              COALESCE(pp.parties, '[]'::json) AS parties
         FROM signing_requests r
         LEFT JOIN orders o    ON o.id = r.order_id
         LEFT JOIN booking_confirmations bc ON bc.id = r.booking_form_id
         LEFT JOIN companies c ON c.id = r.company_id
         LEFT JOIN LATERAL (
           SELECT json_agg(json_build_object(
                    'id', p.id, 'role', p.role, 'name', p.name, 'email', p.email,
                    'status', p.status, 'emailStatus', p.email_status,
                    'emailError', p.email_last_error,
                    'sentAt', p.sent_at, 'openedAt', p.opened_at,
                    'submittedAt', p.submitted_at,
                    'idType', COALESCE(p.id_type,
                      CASE WHEN NULLIF(kf.emirates_id, '') IS NOT NULL THEN 'emirates_id'
                           WHEN NULLIF(kf.passport_number, '') IS NOT NULL THEN 'passport' END),
                    'idNumber', COALESCE(p.id_number, NULLIF(kf.emirates_id, ''), NULLIF(kf.passport_number, '')),
                    'idDocUrl', p.id_doc_url,
                    'evidenceSource', CASE
                      WHEN p.kyc_form_id IS NOT NULL THEN 'kyc'
                      WHEN p.reused_from_party_id IS NOT NULL THEN 'previous'
                      WHEN p.id_number IS NOT NULL OR p.trade_license_number IS NOT NULL THEN 'submitted' END,
                    'kycFormId', p.kyc_form_id,
                    'kycAttachments', (SELECT COALESCE(json_agg(json_build_object('id', ka.id, 'url', ka.url, 'docType', ka.doc_type) ORDER BY ka.id), '[]'::json)
                                       FROM kyc_form_attachments ka WHERE ka.form_id = p.kyc_form_id),
                    'kycCustomerRef', kf.customer_ref,
                    'tradeLicenseNumber', COALESCE(p.trade_license_number, NULLIF(kf.trade_license, '')),
                    'tradeLicenseDocUrl', p.trade_license_doc_url,
                    'reviewDecision', p.review_decision, 'reviewNote', p.review_note,
                    'documents', (
                      SELECT COALESCE(json_agg(json_build_object(
                               'id', d.id, 'docKey', d.doc_key, 'title', d.doc_title,
                               'signedAt', d.signed_at, 'finalUrl', d.final_url,
                               'reviewDecision', d.review_decision, 'reviewNote', d.review_note, 'reviewedAt', d.reviewed_at) ORDER BY d.id), '[]'::json)
                        FROM signing_request_documents d WHERE d.party_id = p.id)
                  ) ORDER BY p.id) AS parties
             FROM signing_request_parties p
             LEFT JOIN kyc_form kf ON kf.id = p.kyc_form_id
            WHERE p.request_id = r.id
         ) pp ON true
        WHERE ($1::int  IS NULL OR r.order_id = $1)
          AND ($2::text IS NULL OR r.status   = $2)
          AND ($3::text IS NULL OR r.kind     = $3)
        ORDER BY r.created_at DESC
        LIMIT 200`,
      [orderId, status, kind],
    );
    return res.json({ success: true, requests: rows });
  } catch (err) {
    logger.error("listSigningRequests failed", { error: err.message });
    return res
      .status(500)
      .json({ success: false, message: "Failed to load signing requests" });
  }
};

export const getSigningRequest = async (req, res) => {
  const id = parseInt(req.params.id, 10);
  if (!id)
    return res.status(400).json({ success: false, message: "Invalid id" });
  try {
    const { rows } = await pool.query(
      `SELECT r.*, o.rgl_booking_number, c.company AS company_name
         FROM signing_requests r
         LEFT JOIN orders o    ON o.id = r.order_id
         LEFT JOIN companies c ON c.id = r.company_id
        WHERE r.id = $1`,
      [id],
    );
    if (!rows.length)
      return res.status(404).json({ success: false, message: "Not found" });

    const [parties, documents, audit] = await Promise.all([
      pool.query(
        `SELECT id, role, order_receiver_id, name, email, phone, address, status,
                email_status, email_attempts, email_last_error, sent_at, opened_at,
                otp_verified_at, required_fields, submitted_at, signature_data_url,
                id_type, id_number, id_doc_url, trade_license_number,
                trade_license_doc_url, consent_at, ip_address, user_agent,
                reviewed_at, reviewed_by, review_decision, review_note
           FROM signing_request_parties WHERE request_id = $1 ORDER BY id`,
        [id],
      ),
      pool.query(
        `SELECT id, party_id, doc_key, doc_title, template_version, snapshot_hash,
                signed_at, signed_hash, final_url, finalized_at
           FROM signing_request_documents WHERE request_id = $1 ORDER BY id`,
        [id],
      ),
      pool.query(
        `SELECT id, party_id, event, actor, ip_address, meta, created_at
           FROM signing_audit_log WHERE request_id = $1 ORDER BY id`,
        [id],
      ),
    ]);

    return res.json({
      success: true,
      request: rows[0],
      parties: parties.rows,
      documents: documents.rows,
      audit: audit.rows,
    });
  } catch (err) {
    logger.error("getSigningRequest failed", { id, error: err.message });
    return res
      .status(500)
      .json({ success: false, message: "Failed to load signing request" });
  }
};

export const getSigningDocument = async (req, res) => {
  const requestId = parseInt(req.params.id, 10);
  const docId = parseInt(req.params.docId, 10);
  if (!requestId || !docId)
    return res.status(400).json({ success: false, message: "Invalid id" });
  try {
    const { rows } = await pool.query(
      `SELECT d.id, d.doc_key, d.doc_title, d.template_version, d.snapshot,
              d.snapshot_hash, d.signed_at, d.signed_hash,
              d.final_url, d.final_html_sha256, d.finalized_at,
              p.id AS party_id, p.role, p.name, p.name AS signer_name, r.request_no, p.submitted_at, p.signature_data_url,
              p.id_type, p.id_number, p.trade_license_number,
              p.id_doc_url, p.trade_license_doc_url, c.company AS company_name,
              to_char(p.expected_ship_date, 'YYYY-MM-DD') AS expected_ship_date
         FROM signing_request_documents d
         JOIN signing_request_parties p ON p.id = d.party_id
         JOIN signing_requests r ON r.id = d.request_id
         LEFT JOIN companies c ON c.id = r.company_id
        WHERE d.id = $2 AND d.request_id = $1`,
      [requestId, docId],
    );
    if (!rows.length)
      return res.status(404).json({ success: false, message: "Not found" });
    const row = rows[0];
    const html = row.signed_at
      ? renderFinalForDocument(row)
      : renderSigningDocument({
          docKey: row.doc_key,
          snapshot: row.snapshot,
          companyName: row.company_name,
        });
    const { snapshot, ...rest } = row;
    return res.json({ success: true, document: { ...rest, html } });
  } catch (err) {
    logger.error("getSigningDocument failed", { error: err.message });
    return res
      .status(500)
      .json({ success: false, message: "Failed to load document" });
  }
};

export const resendSigningParty = async (req, res) => {
  const requestId = parseInt(req.params.id, 10);
  const partyId = parseInt(req.params.partyId, 10);
  const extendDays = parseInt(req.body?.extendDays, 10) || 0;
  try {
    const { rows } = await pool.query(
      `SELECT id FROM signing_request_parties WHERE id = $1 AND request_id = $2`,
      [partyId, requestId],
    );
    if (!rows.length)
      return res.status(404).json({ success: false, message: "Not found" });

    if (extendDays > 0) {
      await pool.query(
        `UPDATE signing_requests
            SET expires_at = GREATEST(expires_at, NOW()) + ($2 || ' days')::interval,
                updated_at = NOW()
          WHERE id = $1 AND status <> 'revoked'`,
        [requestId, String(Math.min(extendDays, 60))],
      );
      await logAudit(pool, {
        requestId,
        partyId,
        event: "expiry_extended",
        actor: actorOf(req),
        meta: { days: extendDays },
      });
    }

    const result = await sendSigningNow(partyId, { actor: actorOf(req) });
    if (result.skipped) {
      return res.status(409).json({ success: false, message: result.message });
    }
    if (!result.success) {
      return res.status(500).json({
        success: false,
        message: result.error || "Failed to send email",
      });
    }
    return res.json({ success: true });
  } catch (err) {
    logger.error("resendSigningParty failed", { error: err.message });
    return res
      .status(500)
      .json({ success: false, message: "Failed to resend" });
  }
};

export const revokeSigningRequest = async (req, res) => {
  const id = parseInt(req.params.id, 10);
  if (!id)
    return res.status(400).json({ success: false, message: "Invalid id" });
  const client = await pool.connect();
  try {
    await client.query("BEGIN");
    const { rows } = await client.query(
      `SELECT status FROM signing_requests WHERE id = $1 FOR UPDATE`,
      [id],
    );
    if (!rows.length) {
      await client.query("ROLLBACK");
      return res.status(404).json({ success: false, message: "Not found" });
    }
    if (rows[0].status === "completed" || rows[0].status === "revoked") {
      await client.query("ROLLBACK");
      return res.status(409).json({
        success: false,
        message: `Request is already ${rows[0].status}`,
      });
    }

    await client.query(
      `UPDATE signing_request_parties
          SET status = 'revoked', token_hash = NULL, otp_hash = NULL
        WHERE request_id = $1 AND submitted_at IS NULL`,
      [id],
    );
    const { rows: signed } = await client.query(
      `SELECT 1 FROM signing_request_parties WHERE request_id = $1 AND submitted_at IS NOT NULL LIMIT 1`,
      [id],
    );
    if (!signed.length) {
      await client.query(
        `UPDATE signing_requests
            SET status = 'revoked', revoked_at = NOW(), revoked_by = $2, updated_at = NOW()
          WHERE id = $1`,
        [id, actorOf(req)],
      );
    } else {
      await recomputeRequestStatus(client, id);
    }
    await logAudit(client, {
      requestId: id,
      event: "request_revoked",
      actor: actorOf(req),
      ip: ipOf(req),
      userAgent: uaOf(req),
      meta: { reason: String(req.body?.reason || "").slice(0, 300) },
    });
    await client.query("COMMIT");
    return res.json({ success: true });
  } catch (err) {
    await client.query("ROLLBACK").catch(() => {});
    logger.error("revokeSigningRequest failed", { id, error: err.message });
    return res
      .status(500)
      .json({ success: false, message: "Failed to revoke" });
  } finally {
    client.release();
  }
};
