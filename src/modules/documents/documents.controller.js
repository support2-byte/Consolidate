import crypto from "crypto";
import pool from "../../db/pool.js";
import logger from "../../services/logger.js";
import {
  SIGNING_DOCUMENTS,
  REQUIRED_FIELDS,
  FIELD_LABELS,
  ID_TYPES,
  SIGNING_TEMPLATE_VERSION,
  getDocumentByKey,
} from "../../services/signingDocuments.js";
import {
  sha256,
  hashOtp,
  safeEqualHex,
  logAudit,
  captureOrderPdfData,
  buildPartyView,
  buildDocumentSnapshot,
  formatAddress,
  recomputeRequestStatus,
  enqueueSigningEmail,
  sendSigningNow,
  finalizeParty,
  finalizeDocumentRow,
  renderFinalForDocument,
  buildBookingView,
  findPriorEvidence,
  submissionDigest,
} from "../../services/signingService.js";
import {
  findKycEvidence,
  resolveKycSource,
} from "../../services/kycEvidence.js";
import { BOOKING_DOCUMENT } from "../../services/signingDocuments.js";
import { renderSigningDocument } from "../../services/signingDocs.js";

const EMAIL_RE = /^[^\s@]+@[^\s@]+\.[^\s@]+$/;
const MAX_OTP_ATTEMPTS = 5;
const DATE_RE = /^\d{4}-\d{2}-\d{2}$/;
const BOOKING_TABLES = {
  sender: "booking_confirmation_senders",
  receiver: "booking_confirmation_receivers",
};

const cleanDate = (v) => {
  const s = String(v || "").trim();
  if (!DATE_RE.test(s) || isNaN(new Date(`${s}T00:00:00Z`).getTime()))
    return null;
  return s;
};
const todayUtc = () => new Date().toISOString().slice(0, 10);
const maskTail = (v) => {
  const t = String(v || "");
  return t.length <= 4 ? t : "\u2022".repeat(t.length - 4) + t.slice(-4);
};
const MAX_SIGNATURE_CHARS = 700_000;
const ALLOWED_FILE_TYPES = ["image/jpeg", "image/png", "application/pdf"];
const CONSENT_TEXT =
  "I confirm that the information I have provided is correct, that the goods are lawful and contain no contraband, narcotics or prohibited items, and that I agree to sign these documents electronically.";

const actorOf = (req) =>
  req.user?.email || req.user?.username || req.user?.id || "system";
const ipOf = (req) =>
  String(req.headers["x-forwarded-for"] || req.ip || "")
    .split(",")[0]
    .trim() || null;
const uaOf = (req) => String(req.headers["user-agent"] || "").slice(0, 400);
const fileUrl = (f) =>
  f?.path || f?.secure_url || f?.url || f?.location || null;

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
const normEmail = (v) =>
  String(v || "")
    .trim()
    .toLowerCase();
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

const loadByToken = async (req, res, { forUpdateClient = null } = {}) => {
  const token = String(req.params.token || "");
  if (token.length < 20 || token.length > 200) {
    res.status(404).json({
      success: false,
      code: "NOT_FOUND",
      message: "This link is not valid",
    });
    return null;
  }
  const db = forUpdateClient || pool;
  const { rows } = await db.query(
    `SELECT p.*, r.status AS request_status, r.expires_at, r.request_no,
            r.company_id, r.kind, r.booking_form_id,
            c.company AS company_name, c.logo_url AS company_logo_url,
            COALESCE(o.rgl_booking_number, bc.form_id) AS rgl_booking_number,
            to_char(bc.expected_ship_date, 'YYYY-MM-DD') AS bc_expected_ship_date
       FROM signing_request_parties p
       JOIN signing_requests r ON r.id = p.request_id
       LEFT JOIN companies c   ON c.id = r.company_id
       LEFT JOIN orders o      ON o.id = r.order_id
       LEFT JOIN booking_confirmations bc ON bc.id = r.booking_form_id
      WHERE p.token_hash = $1
      ${forUpdateClient ? "FOR UPDATE OF p" : ""}`,
    [sha256(token)],
  );
  if (!rows.length) {
    res.status(404).json({
      success: false,
      code: "NOT_FOUND",
      message: "This link is not valid",
    });
    return null;
  }
  const p = rows[0];
  if (p.request_status === "revoked" || p.status === "revoked") {
    res.status(410).json({
      success: false,
      code: "REVOKED",
      message: "This request was cancelled",
    });
    return null;
  }
  if (!p.submitted_at && new Date(p.expires_at) < new Date()) {
    res.status(410).json({
      success: false,
      code: "EXPIRED",
      message: "This link has expired. Please ask for a new one",
    });
    return null;
  }
  return p;
};

const reuseSource = async (db, p) => {
  if (!p.reused_from_party_id) {
    return p.kyc_form_id ? resolveKycSource(db, p.kyc_form_id) : null;
  }
  const { rows } = await db.query(
    `SELECT id_type, id_number, id_doc_url, trade_license_number, trade_license_doc_url
       FROM signing_request_parties WHERE id = $1 AND submitted_at IS NOT NULL`,
    [p.reused_from_party_id],
  );
  return rows[0] || null;
};

const documentsFor = async (
  partyId,
  withHtml,
  companyName = "",
  submission = null,
  issuedAt = null,
) => {
  const { rows } = await pool.query(
    `SELECT id, doc_key, doc_title, template_version, snapshot, snapshot_hash, signed_at
       FROM signing_request_documents WHERE party_id = $1 ORDER BY id`,
    [partyId],
  );
  return rows.map((d) => ({
    id: d.id,
    docKey: d.doc_key,
    title: d.doc_title,
    templateVersion: d.template_version,
    signedAt: d.signed_at,
    ...(withHtml
      ? {
          snapshotHash: d.snapshot_hash,
          html: renderSigningDocument({
            docKey: d.doc_key,
            snapshot: d.snapshot,
            companyName,
            issuedAt,
            submission,
          }),
        }
      : {}),
  }));
};

const contextFor = async (p) => {
  const src = await reuseSource(pool, p);
  return {
    isBooking: p.kind === "booking",
    expectedShipDate: p.bc_expected_ship_date || null,
    expectedShipDateLocked: !!p.bc_expected_ship_date,
    requiredFields: src ? ["signature"] : p.required_fields,
    reused: src
      ? {
          source: src.source || "signing",
          idType: src.id_type,
          idNumberMasked: maskTail(src.id_number),
          tradeLicenseMasked: maskTail(src.trade_license_number),
        }
      : null,
  };
};

const previewSubmission = async (p, body = {}) => {
  const src = await reuseSource(pool, p);
  const sig = String(body.signatureDataUrl || "");
  return {
    idType: src
      ? src.id_type
      : ID_TYPES.includes(body.idType)
        ? body.idType
        : "",
    idNumber: src
      ? src.id_number
      : String(body.idNumber || "")
          .trim()
          .slice(0, 60),
    tradeLicenseNumber: src
      ? src.trade_license_number
      : String(body.tradeLicenseNumber || "")
          .trim()
          .slice(0, 80),
    expectedShipDate:
      p.bc_expected_ship_date || cleanDate(body.expectedShipDate) || null,
    signatureDataUrl:
      /^data:image\/png;base64,[A-Za-z0-9+/=]+$/.test(sig) &&
      sig.length <= MAX_SIGNATURE_CHARS
        ? sig
        : "",
  };
};

export const publicGetSigning = async (req, res) => {
  try {
    const p = await loadByToken(req, res);
    if (!p) return;

    if (!p.opened_at && !p.submitted_at) {
      await pool.query(
        `UPDATE signing_request_parties
            SET opened_at = NOW(),
                status = CASE WHEN status IN ('pending', 'sent') THEN 'opened' ELSE status END
          WHERE id = $1`,
        [p.id],
      );
      await logAudit(pool, {
        requestId: p.request_id,
        partyId: p.id,
        event: "opened",
        ip: ipOf(req),
        userAgent: uaOf(req),
      });
    }

    return res.json({
      success: true,
      requestNo: p.request_no,
      orderNo: p.rgl_booking_number,
      company: { name: p.company_name, logoUrl: p.company_logo_url },
      kind: p.kind,
      party: { role: p.role, name: p.name },
      requiredFields: p.required_fields,
      idTypes: ID_TYPES,
      consentText: CONSENT_TEXT,
      expiresAt: p.expires_at,
      alreadySubmitted: !!p.submitted_at,
      submittedAt: p.submitted_at,
      otpRequired: !p.otp_verified_at,
      documents: p.submitted_at
        ? await documentsFor(p.id, false)
        : await documentsFor(
            p.id,
            true,
            p.company_name,
            await previewSubmission(p),
            new Date(),
          ),
      context: await contextFor(p),
    });
  } catch (err) {
    logger.error("publicGetSigning failed", { error: err.message });
    return res
      .status(500)
      .json({ success: false, message: "Something went wrong" });
  }
};

export const publicVerifyOtp = async (req, res) => {
  const client = await pool.connect();
  try {
    await client.query("BEGIN");
    const p = await loadByToken(req, res, { forUpdateClient: client });
    if (!p) {
      await client.query("ROLLBACK");
      return;
    }
    if (p.submitted_at) {
      await client.query("ROLLBACK");
      return res.status(409).json({
        success: false,
        code: "ALREADY_SUBMITTED",
        message: "Already signed",
      });
    }
    if (p.otp_attempts >= MAX_OTP_ATTEMPTS) {
      await client.query("ROLLBACK");
      return res.status(429).json({
        success: false,
        code: "LOCKED",
        message: "Too many wrong codes. Ask the sender to resend the email",
      });
    }

    const otp = String(req.body?.otp || "").trim();
    const ok =
      /^\d{6}$/.test(otp) &&
      safeEqualHex(hashOtp(otp, p.token_hash), p.otp_hash);

    if (!ok) {
      await client.query(
        `UPDATE signing_request_parties SET otp_attempts = otp_attempts + 1 WHERE id = $1`,
        [p.id],
      );
      await logAudit(client, {
        requestId: p.request_id,
        partyId: p.id,
        event: "otp_failed",
        ip: ipOf(req),
        userAgent: uaOf(req),
      });
      await client.query("COMMIT");
      return res.status(401).json({
        success: false,
        code: "BAD_OTP",
        message: "That code is not correct",
        attemptsLeft: Math.max(0, MAX_OTP_ATTEMPTS - (p.otp_attempts + 1)),
      });
    }

    await client.query(
      `UPDATE signing_request_parties SET otp_verified_at = NOW(), otp_attempts = 0 WHERE id = $1`,
      [p.id],
    );
    await logAudit(client, {
      requestId: p.request_id,
      partyId: p.id,
      event: "otp_verified",
      ip: ipOf(req),
      userAgent: uaOf(req),
    });
    await client.query("COMMIT");

    return res.json({
      success: true,
      documents: await documentsFor(
        p.id,
        true,
        p.company_name,
        await previewSubmission(p),
        new Date(),
      ),
      context: await contextFor(p),
    });
  } catch (err) {
    await client.query("ROLLBACK").catch(() => {});
    logger.error("publicVerifyOtp failed", { error: err.message });
    return res
      .status(500)
      .json({ success: false, message: "Something went wrong" });
  } finally {
    client.release();
  }
};

export const publicGetDocuments = async (req, res) => {
  try {
    const p = await loadByToken(req, res);
    if (!p) return;
    return res.json({
      success: true,
      documents: await documentsFor(
        p.id,
        true,
        p.company_name,
        await previewSubmission(p),
        new Date(),
      ),
      context: await contextFor(p),
    });
  } catch (err) {
    logger.error("publicGetDocuments failed", { error: err.message });
    return res
      .status(500)
      .json({ success: false, message: "Something went wrong" });
  }
};

export const publicPreviewSigning = async (req, res) => {
  try {
    const p = await loadByToken(req, res);
    if (!p) return;
    if (p.submitted_at)
      return res.status(409).json({
        success: false,
        code: "ALREADY_SUBMITTED",
        message: "Already signed",
      });
    const submission = await previewSubmission(p, req.body || {});
    return res.json({
      success: true,
      documents: await documentsFor(
        p.id,
        true,
        p.company_name,
        submission,
        new Date(),
      ),
    });
  } catch (err) {
    logger.error("publicPreviewSigning failed", { error: err.message });
    return res
      .status(500)
      .json({ success: false, message: "Something went wrong" });
  }
};

export const publicSubmitSigning = async (req, res) => {
  const body = req.body || {};
  const files = req.files || {};
  const idFile = files.passportDocument?.[0] || files.emiratesDocument?.[0];
  const tlFile = files.tradeLicenseDocument?.[0];

  const client = await pool.connect();
  try {
    await client.query("BEGIN");
    const p = await loadByToken(req, res, { forUpdateClient: client });
    if (!p) {
      await client.query("ROLLBACK");
      return;
    }
    const fail = async (status, code, message, extra = {}) => {
      await client.query("ROLLBACK");
      return res
        .status(status)
        .json({ success: false, code, message, ...extra });
    };

    if (p.submitted_at)
      return fail(
        409,
        "ALREADY_SUBMITTED",
        "You have already signed these documents",
      );
    if (!p.otp_verified_at)
      return fail(403, "OTP_REQUIRED", "Enter the verification code first");
    if (String(body.consent) !== "true") {
      return fail(
        400,
        "CONSENT_REQUIRED",
        "You must accept the declaration to sign",
      );
    }

    const src = await reuseSource(client, p);
    if ((p.reused_from_party_id || p.kyc_form_id) && !src) {
      return fail(
        409,
        "REUSE_SOURCE_MISSING",
        "Your saved details could not be found. Please ask for a new request.",
      );
    }
    const required = src
      ? ["signature"]
      : Array.isArray(p.required_fields)
        ? p.required_fields
        : [];

    let signature = null;
    if (required.includes("signature")) {
      signature = String(body.signatureDataUrl || "");
      if (
        !/^data:image\/png;base64,[A-Za-z0-9+/=]+$/.test(signature) ||
        signature.length > MAX_SIGNATURE_CHARS ||
        signature.length < 600
      ) {
        return fail(400, "SIGNATURE_INVALID", "Please draw your signature");
      }
    }

    let idType = null;
    let idNumber = null;
    let idDocUrl = null;
    let tlNumber = null;
    let tlDocUrl = null;

    if (src) {
      idType = src.id_type;
      idNumber = src.id_number;
      idDocUrl = src.id_doc_url;
      tlNumber = src.trade_license_number;
      tlDocUrl = src.trade_license_doc_url;
    } else {
      idType = String(body.idType || "").trim();
      idNumber = String(body.idNumber || "")
        .trim()
        .slice(0, 60);
      if (required.includes("id_document")) {
        if (!ID_TYPES.includes(idType) || !idNumber) {
          return fail(
            400,
            "ID_REQUIRED",
            "Choose the ID type and enter its number",
          );
        }
        if (!idFile)
          return fail(
            400,
            "ID_FILE_REQUIRED",
            "Upload a photo or scan of your ID",
          );
      }
      tlNumber = String(body.tradeLicenseNumber || "")
        .trim()
        .slice(0, 80);
      if (required.includes("trade_license")) {
        if (!tlNumber)
          return fail(400, "TL_REQUIRED", "Enter your trade license number");
        if (!tlFile)
          return fail(
            400,
            "TL_FILE_REQUIRED",
            "Upload a copy of your trade license",
          );
      }
      for (const f of [idFile, tlFile].filter(Boolean)) {
        if (!ALLOWED_FILE_TYPES.includes(f.mimetype)) {
          return fail(
            400,
            "FILE_TYPE",
            "Files must be JPG, PNG or PDF (max 5 MB)",
          );
        }
        if (!fileUrl(f))
          return fail(
            500,
            "UPLOAD_FAILED",
            "A file could not be stored. Please try again",
          );
      }
      idDocUrl = fileUrl(idFile);
      tlDocUrl = fileUrl(tlFile);
      if (!idNumber) idType = null;
    }

    let expectedShipDate = null;
    if (p.kind === "booking") {
      const {
        rows: [bc],
      } = await client.query(
        `SELECT to_char(expected_ship_date, 'YYYY-MM-DD') AS d
           FROM booking_confirmations WHERE id = $1 FOR UPDATE`,
        [p.booking_form_id],
      );
      const wanted = cleanDate(body.expectedShipDate);
      if (bc?.d) {
        if (wanted && wanted !== bc.d) {
          return fail(
            409,
            "EXPECTED_DATE_CHANGED",
            `The expected ship date has been set to ${bc.d}`,
            {
              expectedShipDate: bc.d,
            },
          );
        }
        expectedShipDate = bc.d;
      } else {
        if (!wanted)
          return fail(400, "DATE_REQUIRED", "Choose the expected ship date");
        if (wanted < todayUtc())
          return fail(
            400,
            "DATE_PAST",
            "The expected ship date cannot be in the past",
          );
        await client.query(
          `UPDATE booking_confirmations SET expected_ship_date = $2 WHERE id = $1`,
          [p.booking_form_id, wanted],
        );
        expectedShipDate = wanted;
        await logAudit(client, {
          requestId: p.request_id,
          partyId: p.id,
          event: "expected_ship_date_set",
          ip: ipOf(req),
          userAgent: uaOf(req),
          meta: { date: wanted },
        });
      }
    }

    const submittedAt = new Date();
    const sigHash = signature ? sha256(signature) : null;
    const digest = submissionDigest({
      idType,
      idNumber,
      idDocUrl,
      tradeLicenseNumber: tlNumber,
      tradeLicenseDocUrl: tlDocUrl,
      expectedShipDate,
    });

    await client.query(
      `UPDATE signing_request_parties
          SET submitted_at = $2, status = 'submitted',
              signature_data_url = $3, signature_sha256 = $4,
              id_type = $5, id_number = $6, id_doc_url = $7,
              trade_license_number = $8, trade_license_doc_url = $9,
              expected_ship_date = $10, submission_sha256 = $11,
              consent_text = $12, consent_at = $2,
              ip_address = $13, user_agent = $14
        WHERE id = $1`,
      [
        p.id,
        submittedAt,
        signature,
        sigHash,
        idNumber ? idType : null,
        idNumber || null,
        idDocUrl || null,
        tlNumber || null,
        tlDocUrl || null,
        expectedShipDate,
        digest,
        CONSENT_TEXT,
        ipOf(req),
        uaOf(req),
      ],
    );

    const { rows: docs } = await client.query(
      `SELECT id, snapshot_hash FROM signing_request_documents WHERE party_id = $1 ORDER BY id`,
      [p.id],
    );
    const receipt = [];
    for (const d of docs) {
      const signedHash = sha256(
        [
          d.snapshot_hash,
          sigHash || "",
          submittedAt.toISOString(),
          p.id,
          d.id,
          digest,
        ].join("|"),
      );
      await client.query(
        `UPDATE signing_request_documents SET signed_at = $2, signed_hash = $3 WHERE id = $1`,
        [d.id, submittedAt, signedHash],
      );
      receipt.push({ documentId: d.id, signedHash });
    }

    if (p.booking_party_type && BOOKING_TABLES[p.booking_party_type]) {
      await client.query(
        `UPDATE ${BOOKING_TABLES[p.booking_party_type]}
            SET booking_submitted_at = $2 WHERE id = $1 AND booking_submitted_at IS NULL`,
        [p.booking_party_id, submittedAt],
      );
    }

    const requestStatus = await recomputeRequestStatus(client, p.request_id);
    await logAudit(client, {
      requestId: p.request_id,
      partyId: p.id,
      event: "submitted",
      ip: ipOf(req),
      userAgent: uaOf(req),
      meta: {
        documents: docs.length,
        idType: idNumber ? idType : null,
        hasTradeLicense: !!tlNumber,
        evidenceReusedFromParty: src ? p.reused_from_party_id : null,
        evidenceReusedFromKyc: src && p.kyc_form_id ? p.kyc_form_id : null,
        expectedShipDate,
        requestStatus,
      },
    });

    await client.query("COMMIT");
    finalizeParty(p.id).catch((e) =>
      logger.error("finalizeParty failed", {
        partyId: p.id,
        error: e?.message,
      }),
    );
    return res.json({
      success: true,
      submittedAt,
      requestNo: p.request_no,
      receipt,
    });
  } catch (err) {
    await client.query("ROLLBACK").catch(() => {});
    logger.error("publicSubmitSigning failed", { error: err.message });
    return res.status(500).json({
      success: false,
      message: "Something went wrong. Please try again",
    });
  } finally {
    client.release();
  }
};

export const retryFinalizeDocument = async (req, res) => {
  const requestId = parseInt(req.params.id, 10);
  const docId = parseInt(req.params.docId, 10);
  if (!requestId || !docId)
    return res.status(400).json({ success: false, message: "Invalid id" });
  try {
    const { rows } = await pool.query(
      `SELECT d.id, d.doc_key, d.snapshot, d.final_url, d.signed_at, d.signed_hash, r.request_no,
              p.name AS signer_name, c.company AS company_name, p.submitted_at, p.id_type, p.id_number,
              p.trade_license_number, p.signature_data_url,
              to_char(p.expected_ship_date, 'YYYY-MM-DD') AS expected_ship_date
         FROM signing_request_documents d
         JOIN signing_request_parties p ON p.id = d.party_id
         JOIN signing_requests r ON r.id = d.request_id
         LEFT JOIN companies c ON c.id = r.company_id
        WHERE d.id = $2 AND d.request_id = $1`,
      [requestId, docId],
    );
    const row = rows[0];
    if (!row)
      return res.status(404).json({ success: false, message: "Not found" });
    if (!row.signed_at)
      return res
        .status(409)
        .json({ success: false, message: "Not signed yet" });
    if (row.final_url) return res.json({ success: true, url: row.final_url });
    const url = await finalizeDocumentRow(row);
    return res.json({ success: true, url });
  } catch (err) {
    logger.error("retryFinalizeDocument failed", { error: err.message });
    return res
      .status(500)
      .json({ success: false, message: "Could not store the signed copy" });
  }
};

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
    return res
      .status(500)
      .json({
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
