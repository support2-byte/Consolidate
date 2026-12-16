import { transporter } from "../../services/email/nodeMailer.js";
import logger from "../../lib/logger.js";
import {
  buildEtaReachedEmailHtml,
  groupEtaReachedItems,
} from "./etaMonitor.email.template.js";

const getRecipients = () =>
  (process.env.ETA_NOTIFICATION_EMAILS || "")
    .split(",")
    .map((e) => e.trim())
    .filter(Boolean);

export const sendEtaReachedEmail = async (allItems) => {
  const recipients = getRecipients();
  if (!recipients.length) {
    logger.warn("ETA email skipped: ETA_NOTIFICATION_EMAILS is empty");
    return { sent: false, count: allItems.length };
  }

  const groups = groupEtaReachedItems(allItems);
  const overdue = groups.filter((g) => g.minDays < 0).length;
  const orders = `${groups.length} order${groups.length > 1 ? "s" : ""}`;
  const html = buildEtaReachedEmailHtml({
    items: allItems,
    adminUrl: process.env.ETA_ADMIN_PAGE_URL || "",
  });

  await transporter.sendMail({
    from: process.env.GMAIL_FROM_ADDRESS || process.env.GMAIL_USER,
    to: recipients,
    subject: `ETA Monitoring: ${orders} reaching ETA within 7 days${overdue ? `, ${overdue} overdue` : ""}`,
    html,
  });

  logger.info("ETA email sent", {
    recipients: recipients.length,
    orders: groups.length,
    items: allItems.length,
  });
  return { sent: true, count: groups.length };
};
