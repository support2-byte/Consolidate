import { resolveKycSource } from "../../../services/kyc/kycEvidence.js";

export const EMAIL_RE = /^[^\s@]+@[^\s@]+\.[^\s@]+$/;

const DATE_RE = /^\d{4}-\d{2}-\d{2}$/;

export const cleanDate = (v) => {
  const s = String(v || "").trim();
  if (!DATE_RE.test(s) || isNaN(new Date(`${s}T00:00:00Z`).getTime()))
    return null;
  return s;
};

export const MAX_SIGNATURE_CHARS = 700_000;

export const CONSENT_TEXT =
  "I confirm that the information I have provided is correct, that the goods are lawful and contain no contraband, narcotics or prohibited items, and that I agree to sign these documents electronically.";

export const actorOf = (req) =>
  req.user?.email || req.user?.username || req.user?.id || "system";

export const ipOf = (req) =>
  String(req.headers["x-forwarded-for"] || req.ip || "")
    .split(",")[0]
    .trim() || null;

export const uaOf = (req) =>
  String(req.headers["user-agent"] || "").slice(0, 400);

export const normEmail = (v) =>
  String(v || "")
    .trim()
    .toLowerCase();

export const reuseSource = async (db, p) => {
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
