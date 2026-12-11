import { ID_TYPES } from "../../../services/signing/signingDocuments.js";
import {
  finalizeDocumentRow,
  finalizeParty,
  hashOtp,
  logAudit,
  recomputeRequestStatus,
  safeEqualHex,
  sha256,
  submissionDigest,
} from "../../../services/signing/signingService.js";
import logger from "../../../lib/logger.js";
import pool from "../../../db/pool.js";
import { renderSigningDocument } from "../../../services/signing/signingDocs.js";
import {
  CONSENT_TEXT,
  MAX_SIGNATURE_CHARS,
  cleanDate,
  ipOf,
  reuseSource,
  uaOf,
} from "./documents.shared.js";

const MAX_OTP_ATTEMPTS = 5;

const BOOKING_TABLES = {
  sender: "booking_confirmation_senders",
  receiver: "booking_confirmation_receivers",
};

const todayUtc = () => new Date().toISOString().slice(0, 10);

const maskTail = (v) => {
  const t = String(v || "");
  return t.length <= 4 ? t : "\u2022".repeat(t.length - 4) + t.slice(-4);
};

const ALLOWED_FILE_TYPES = ["image/jpeg", "image/png", "application/pdf"];

const fileUrl = (f) =>
  f?.path || f?.secure_url || f?.url || f?.location || null;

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
