import { STORAGE_REMINDER_TEMPLATE } from "../../templates/storage_reminder_template.js";

const escapeText = (v) =>
  String(v ?? "")
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;");

const CHARGES_BLOCK =
  /<table width="100%" cellspacing="0" cellpadding="0" style="background:#fff0df;[^"]*">[\s\S]*?<\/table>/;

export const renderStorageReminderHtml = (
  values,
  { showCharges = true } = {},
) =>
  (showCharges
    ? STORAGE_REMINDER_TEMPLATE
    : STORAGE_REMINDER_TEMPLATE.replace(CHARGES_BLOCK, "")
  ).replace(/{{(\w+)}}/g, (_match, key) =>
    key === "Order_Number_URL"
      ? encodeURIComponent(values.Order_Number ?? "")
      : escapeText(values[key]),
  );

export const buildStorageReminderSubject = (orderNumber) =>
  `Cargo collection reminder - ${orderNumber} | Royal Gulf Shipping & Logistics`;
