import logger from "./logger.js";
import { transporter } from "../middleware/nodeMailer.js";

export const getReportRecipients = () =>
  String(process.env.RFD_REPORT_RECIPIENTS || "")
    .split(/[,;\s]+/)
    .map((s) => s.trim())
    .filter(Boolean);

// extra daily recipient(s): only get the email when Dubai cargo is in it
export const getReportDubaiRecipients = () =>
  String(process.env.RFD_REPORT_DUBAI_RECIPIENTS || "")
    .split(/[,;\s]+/)
    .map((s) => s.trim())
    .filter(Boolean);

export const getReportCc = () =>
  String(process.env.RFD_REPORT_CC || "")
    .split(/[,;\s]+/)
    .map((s) => s.trim().toLowerCase())
    .filter(Boolean);

/**
 * to / cc / bcc are optional lists. Without `to` the configured daily
 * recipients (RFD_REPORT_RECIPIENTS) are used, which is what the cron does.
 */
export const sendReportEmail = async ({
  subject,
  html,
  text,
  attachments = [],
  to,
  cc = [],
  bcc = [],
}) => {
  const toList = to && to.length ? to : getReportRecipients();
  if (!toList.length)
    throw new Error("RFD_REPORT_RECIPIENTS is not configured");

  const from = process.env.GMAIL_FROM_ADDRESS || process.env.GMAIL_USER;
  const info = await transporter.sendMail({
    from,
    to: toList,
    ...(cc.length ? { cc } : {}),
    ...(bcc.length ? { bcc } : {}),
    subject,
    html,
    text,
    attachments,
  });
  logger.info("[REPORT] email sent", {
    to: toList,
    cc,
    bcc,
    messageId: info.messageId,
  });
  return { recipients: toList, cc, bcc, messageId: info.messageId };
};

// kept for existing imports
export const sendRfdReportEmail = sendReportEmail;
