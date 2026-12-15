import axios from "axios";
import { getZohoAccessToken } from "../zoho/getZohoAccessToken.js";
import logger from "../../lib/logger.js";

export const CNIC_RE = /^[0-9]{5}-[0-9]{7}-[0-9]$/;
export const EMIRATES_ID_RE = /^784-\d{4}-\d{7}-\d$/;
export const PASSPORT_RE = /^[A-Za-z0-9]{1,30}$/;

const KEYS = ["cnic", "emiratesId", "passport"];

const FORMATS = {
  cnic: CNIC_RE,
  emiratesId: EMIRATES_ID_RE,
  passport: PASSPORT_RE,
};

const LABELS = {
  cnic: "CNIC",
  emiratesId: "Emirates ID",
  passport: "Passport",
};

const ZOHO_FIELDS = {
  cnic: "cf_cnic",
  emiratesId: "cf_emirates_id",
  passport: "cf_passport",
};

const CONTACTS_URL = "https://www.zohoapis.com/books/v3/contacts";

export const emptyPartyIds = () => ({ cnic: "", emiratesId: "", passport: "" });

const clean = (v) => String(v ?? "").trim();

export const cleanPartyIds = (raw = {}) => ({
  cnic: clean(raw.cnic),
  emiratesId: clean(raw.emiratesId),
  passport: clean(raw.passport).toUpperCase(),
});

export const readPartyIds = (src = {}, prefix) =>
  cleanPartyIds({
    cnic: src[`${prefix}_cnic`],
    emiratesId: src[`${prefix}_emirates_id`],
    passport: src[`${prefix}_passport`],
  });

export const validatePartyIds = (ids, label) => {
  const errors = KEYS.filter((k) => ids[k] && !FORMATS[k].test(ids[k])).map(
    (k) => `${label}: ${LABELS[k]} is not in the correct format`,
  );
  if (!KEYS.some((k) => ids[k])) {
    errors.push(
      `${label}: enter at least one of CNIC, Emirates ID or Passport`,
    );
  }
  return errors;
};

export const isZohoContactId = (id) => /^\d+$/.test(String(id ?? "").trim());

const authHeaders = (token) => ({
  Authorization: `Zoho-oauthtoken ${token}`,
  "Content-Type": "application/json",
});

const orgParams = () => ({ organization_id: process.env.ZOHO_BOOKS_ORG_ID });

const customValue = (contact, apiName) => {
  const hashed = contact?.custom_field_hash?.[apiName];
  if (hashed !== undefined && hashed !== null) return clean(hashed);
  const field = (contact?.custom_fields || []).find(
    (f) => f.api_name === apiName || f.placeholder === apiName,
  );
  return clean(field?.value);
};

const getContact = async (zohoId, token) => {
  const res = await axios.get(`${CONTACTS_URL}/${zohoId}`, {
    headers: authHeaders(token),
    params: orgParams(),
  });
  return res.data?.contact || null;
};

export const fetchZohoPartyDetails = async (zohoId) => {
  if (!isZohoContactId(zohoId)) return { ids: emptyPartyIds(), notes: "" };
  const contact = await getContact(zohoId, await getZohoAccessToken());
  const ids = emptyPartyIds();
  KEYS.forEach((k) => {
    const value = customValue(contact, ZOHO_FIELDS[k]);
    if (value && FORMATS[k].test(value)) ids[k] = value;
  });
  return { ids, notes: clean(contact?.notes) };
};

export const fetchZohoPartyIds = async (zohoId) =>
  (await fetchZohoPartyDetails(zohoId)).ids;

export const pushPartyIdsToZoho = async (zohoId, ids) => {
  if (!isZohoContactId(zohoId)) return { status: "skipped", fields: [] };

  const token = await getZohoAccessToken();
  const contact = await getContact(zohoId, token);
  const missing = KEYS.filter(
    (k) => ids[k] && !customValue(contact, ZOHO_FIELDS[k]),
  );
  if (!missing.length) return { status: "unchanged", fields: [] };

  const put = (payload) =>
    axios.put(`${CONTACTS_URL}/${zohoId}`, payload, {
      headers: authHeaders(token),
      params: orgParams(),
    });
  const stored = (c) =>
    missing.every((k) => customValue(c, ZOHO_FIELDS[k]) === ids[k]);

  await put({
    custom_field_hash: Object.fromEntries(
      missing.map((k) => [ZOHO_FIELDS[k], ids[k]]),
    ),
  });

  if (!stored(await getContact(zohoId, token))) {
    const entries = missing.map((k) => {
      const field = (contact.custom_fields || []).find(
        (f) =>
          f.api_name === ZOHO_FIELDS[k] || f.placeholder === ZOHO_FIELDS[k],
      );
      return field?.customfield_id
        ? { customfield_id: field.customfield_id, value: ids[k] }
        : null;
    });
    if (entries.every(Boolean)) await put({ custom_fields: entries });
    if (!stored(await getContact(zohoId, token))) {
      throw new Error("Zoho did not store the identity fields");
    }
  }

  return { status: "updated", fields: missing };
};

export const syncPartyIdsToZoho = async (parties) => {
  const byContact = new Map();
  parties.forEach(({ zohoId, ids, label }) => {
    const key = String(zohoId ?? "").trim();
    if (!isZohoContactId(key)) return;
    const cur = byContact.get(key) || { ids: emptyPartyIds(), label };
    KEYS.forEach((k) => {
      if (!cur.ids[k] && ids[k]) cur.ids[k] = ids[k];
    });
    byContact.set(key, cur);
  });

  const result = { updated: 0, failed: [] };
  for (const [zohoId, { ids, label }] of byContact) {
    try {
      const out = await pushPartyIdsToZoho(zohoId, ids);
      if (out.status === "updated") result.updated += 1;
    } catch (err) {
      logger.error("Failed to update party identity fields in Zoho", {
        zohoId,
        status: err.response?.status,
        message: err.response?.data?.message || err.message,
      });
      result.failed.push(label);
    }
  }
  return result;
};
