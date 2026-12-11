import { v2 as cloudinary } from "cloudinary";
import logger from "../../../lib/logger.js";
import pool from "../../../db/pool.js";
import { syncConsignmentFromZoho } from "../../zoho-invoices/zoho-bill.controller.js";

export const syncZohoOnInTransit = (consignmentNumber, userEmail = null) => {
  if (!consignmentNumber) return;
  syncConsignmentFromZoho(consignmentNumber, {
    force: true,
    syncedBy: userEmail,
  })
    .then((errors) => {
      logger.info("[In Transit] Zoho billing sync finished", {
        consignmentNumber,
        invoicesOk: !errors?.[0],
        billsOk: !errors?.[1],
      });
    })
    .catch((err) => {
      logger.error("[In Transit] Zoho billing sync failed", {
        consignmentNumber,
        err: err.response?.data || err.message,
      });
    });
};

const isAdminLevel = (user) =>
  ["admin", "super admin"].includes(String(user?.roleName || "").toLowerCase());

export const LOCK_FROM_STATUS = "In Transit";

const FALLBACK_LOCKED = [
  "In Transit",
  "Partially Delivered",
  "Delivered",
  "Cancelled",
];

let rankCache = { at: 0, map: null };

export const getConsignmentStatusRanks = async () => {
  if (rankCache.map && Date.now() - rankCache.at < 60 * 1000) {
    return rankCache.map;
  }
  const { rows } = await pool.query(
    `SELECT consignment_status, sorting_number
       FROM statuses
      WHERE status = true AND consignment_status IS NOT NULL`,
  );
  const map = new Map();
  rows.forEach((r) => {
    const key = String(r.consignment_status).trim();
    const rank = Number(r.sorting_number);
    if (key && !Number.isNaN(rank) && !map.has(key)) map.set(key, rank);
  });
  rankCache = { at: Date.now(), map };
  return map;
};

const isEditLockedByStatus = (ranks, status) => {
  const current = String(status ?? "").trim();
  if (!current) return false;
  const from = ranks.get(LOCK_FROM_STATUS);
  const rank = ranks.get(current);
  if (from != null && rank != null) return rank >= from;
  return FALLBACK_LOCKED.includes(current);
};

export const canEditConsignmentRow = (user, row, ranks) =>
  isAdminLevel(user) ||
  !isEditLockedByStatus(ranks, row?.status) ||
  (row?.edit_access_to != null &&
    String(row.edit_access_to) === String(user?.id));

export function withViewUrl(row) {
  const view_url =
    row.delivery_type === "authenticated"
      ? cloudinary.url(row.public_id, {
          resource_type: row.resource_type,
          type: "authenticated",
          sign_url: true,
          secure: true,
        })
      : row.url;
  return { ...row, view_url };
}

export function normalizeDate(dateStr) {
  if (!dateStr) return null;
  const date = new Date(dateStr);
  return date.toISOString();
}
