import pool from "../../db/pool.js";

const clean = (v) => String(v || "").trim();

const toEvidence = (f) => {
  if (!f || f.status !== "approved") return null;
  const emirates = clean(f.emirates_id);
  const passport = clean(f.passport_number);
  const tradeLicense = clean(f.trade_license);
  const idNumber = emirates || passport;
  if (!idNumber || !tradeLicense) return null;
  return {
    id: f.id,
    source: "kyc",
    id_type: emirates ? "emirates_id" : "passport",
    id_number: idNumber,
    id_doc_url: null,
    trade_license_number: tradeLicense,
    trade_license_doc_url: null,
  };
};

export const findKycEvidence = async (db, { customerRef, email } = {}) => {
  const client = db || pool;
  const ref = clean(customerRef);
  const mail = clean(email).toLowerCase();
  let form = null;

  if (ref) {
    const { rows } = await client.query(
      `SELECT id, status, emirates_id, passport_number, trade_license
         FROM kyc_form
        WHERE customer_ref = $1
        ORDER BY created_at DESC, id DESC
        LIMIT 1`,
      [ref],
    );
    form = rows[0] || null;
  } else if (mail) {
    const { rows } = await client.query(
      `SELECT id, status, emirates_id, passport_number, trade_license
         FROM kyc_form
        WHERE lower(email) = $1
        ORDER BY created_at DESC, id DESC
        LIMIT 1`,
      [mail],
    );
    form = rows[0] || null;
  }

  return toEvidence(form);
};

export const resolveKycSource = async (db, kycFormId) => {
  if (!kycFormId) return null;
  const { rows } = await (db || pool).query(
    `SELECT id, status, emirates_id, passport_number, trade_license
       FROM kyc_form WHERE id = $1`,
    [kycFormId],
  );
  return toEvidence(rows[0]);
};
