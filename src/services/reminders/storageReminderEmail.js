import { STORAGE_REMINDER_TEMPLATE } from "../../templates/storage_reminder_template.js";

const escapeText = (v) =>
  String(v ?? "")
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;");

const CHARGES_BLOCK =
  /<table width="100%" cellspacing="0" cellpadding="0" style="background:#fff0df;[^"]*">[\s\S]*?<\/table>/;

const FREE_NOTICE_BLOCK =
  '<table width="100%" cellspacing="0" cellpadding="0" style="background:#fff8e1;border:1px solid #f3dc9a;border-radius:8px"><tr><td style="padding:14px 12px;color:#7a5200"><b style="font-size:16px;color:#5c3d00">Complimentary storage period</b><p style="font-size:13px;line-height:1.5;margin:6px 0 0"><b>{{Free_Days_Left_Text}}</b> Your free storage will end on <b>{{Free_End_Date}}</b>. Kindly make sure to collect your cargo before the free days are over to avoid additional storage charges.</p></td></tr></table>';

const ACCUMULATION_LINE =
  "We kindly request you to arrange collection at your earliest convenience to avoid further accumulation of storage charges.";
const COLLECTION_LINE =
  "We kindly request you to arrange collection at your earliest convenience.";

const pickTemplate = (showCharges, showFreeNotice) => {
  if (showCharges) return STORAGE_REMINDER_TEMPLATE;
  if (showFreeNotice) {
    return STORAGE_REMINDER_TEMPLATE.replace(
      CHARGES_BLOCK,
      () => FREE_NOTICE_BLOCK,
    ).replace(ACCUMULATION_LINE, COLLECTION_LINE);
  }
  return STORAGE_REMINDER_TEMPLATE.replace(CHARGES_BLOCK, "");
};

export const renderStorageReminderHtml = (
  values,
  { showCharges = true, showFreeNotice = false } = {},
) =>
  pickTemplate(showCharges, showFreeNotice).replace(
    /{{(\w+)}}/g,
    (_match, key) =>
      key === "Order_Number_URL"
        ? encodeURIComponent(values.Order_Number ?? "")
        : escapeText(values[key]),
  );

export const buildStorageReminderSubject = (orderNumber) =>
  `Cargo collection reminder - ${orderNumber} | Royal Gulf Shipping & Logistics`;
