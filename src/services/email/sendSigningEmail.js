import { transporter } from "./nodeMailer.js";
import logger from "../../lib/logger.js";
import { FIELD_LABELS } from "../signing/signingDocuments.js";

const esc = (v) =>
  String(v ?? "")
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;");

const DEFAULT_LOGO =
  "https://royalgulfshipping.com/wp-content/uploads/2025/09/royalgulflogo-1.jpeg";

const fmtDate = (d) =>
  d
    ? new Date(d)
        .toLocaleDateString("en-GB", {
          day: "2-digit",
          month: "short",
          year: "numeric",
        })
        .replace(/ /g, "-")
    : "";

export const buildSigningEmailHtml = ({
  recipientName,
  partyRole,
  companyName,
  companyLogo,
  message,
  documents = [],
  requiredFields = [],
  signLink,
  otp,
  expiresAt,
  requestNo,
  orderNo,
  isCopy = false,
}) => {
  const accent = "#F26B1D";
  const green = "#1E9E4A";
  const company = esc(companyName?.trim() || "Royal Gulf Shipping & Logistics");
  const logo = esc(companyLogo || DEFAULT_LOGO);
  const name = esc(recipientName?.trim() || "Customer");
  const isRgsl = /royal gulf/i.test(companyName || "") || !companyName;

  const intro = isCopy
    ? `This is a copy for your records. <strong>${company}</strong> has sent the documents below to <strong>${name}</strong> (${esc(partyRole)}) for signature.`
    : `<strong>${company}</strong> has prepared the documents below${orderNo ? ` for order <strong>${esc(orderNo)}</strong>` : ""}. Please review them, confirm that your goods are lawful, and sign online. It takes about two minutes.`;

  const rows = [
    ["Reference", `<strong>${esc(requestNo || "-")}</strong>`],
    ...(orderNo ? [["Order", esc(orderNo)]] : []),
    ["Documents", String(documents.length)],
    ...(expiresAt && !isCopy ? [["Valid until", esc(fmtDate(expiresAt))]] : []),
  ];
  const rowsHtml = rows
    .map(([l, v], i) => {
      const border =
        i === rows.length - 1 ? "" : "border-bottom:1px solid #e5e7eb;";
      return `<tr>
        <td width="38%" style="padding:12px 16px;font-size:13px;color:#64748b;${border}">${l}</td>
        <td style="padding:12px 16px;font-size:13px;color:#0f172a;${border}">${v}</td>
      </tr>`;
    })
    .join("");

  const docItems = documents
    .map((d) => `<li style="margin:0 0 6px;">${esc(d)}</li>`)
    .join("");
  const needItems = requiredFields
    .map((f) => `<li style="margin:0 0 6px;">${esc(FIELD_LABELS[f] || f)}</li>`)
    .join("");

  const box = (title, inner, color = accent) =>
    `<div style="background:#f8fafc;border:1px solid #e5e7eb;border-left:4px solid ${color};border-radius:8px;padding:14px 16px;margin:18px 0;">
      <div style="font-size:14px;font-weight:bold;color:${green};margin-bottom:8px;">${title}</div>
      ${inner}
    </div>`;

  const messageBox = message?.trim()
    ? `<div style="background:#f8fafc;border:1px solid #e5e7eb;border-left:4px solid ${accent};border-radius:8px;padding:14px 16px;margin:18px 0;font-size:13px;color:#334155;white-space:pre-line;">${esc(message.trim())}</div>`
    : "";

  const action = isCopy
    ? ""
    : `<p style="margin:18px 0;"><a href="${esc(signLink)}" target="_blank" rel="noopener noreferrer" style="display:inline-block;background:${accent};color:#ffffff;font-weight:bold;font-size:14px;padding:13px 26px;border-radius:4px;text-decoration:none;">Review &amp; Sign Documents</a></p>
      ${box(
        "Verification code",
        `<div style="font-size:26px;font-weight:bold;letter-spacing:6px;color:${green};">${esc(otp)}</div>
         <div style="font-size:12px;color:#64748b;margin-top:6px;">You will be asked for this code when you submit your signature. Do not share it or forward this email.</div>`,
        green,
      )}
      <p style="font-size:11px;color:#64748b;margin:0 0 12px;">If the button does not work, copy this link into your browser:<br><a href="${esc(signLink)}" style="color:#1d4ed8;word-break:break-all;">${esc(signLink)}</a></p>`;

  const helpContacts = isRgsl
    ? `<p style="margin:0 0 6px;font-size:13px;color:#475569;">&#128222; UAE Operations: <a href="tel:+971566817335" style="color:#1d4ed8;font-weight:bold;text-decoration:none;">+971 56 681 7335</a></p>
       <p style="margin:0 0 6px;font-size:13px;color:#475569;">&#128172; WhatsApp Support: <a href="https://wa.me/971566817335" style="color:${green};font-weight:bold;text-decoration:none;">Click here to chat</a></p>
       <p style="margin:0;font-size:13px;color:#475569;">&#128231; Email: <a href="mailto:sales@royalgulfshipping.com" style="color:#1d4ed8;font-weight:bold;text-decoration:none;">sales@royalgulfshipping.com</a></p>`
    : "";

  return `<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>Documents for your signature</title>
<style>
  body { margin:0; padding:0; background:#f1f5f9; font-family: Arial, Helvetica, sans-serif; color:#334155; }
  p { margin:0 0 12px; line-height:1.55; }
  @media (max-width:640px) { .wrap { width:100% !important; } }
</style>
</head>
<body>
<table role="presentation" width="100%" cellpadding="0" cellspacing="0" style="background:#f1f5f9;padding:16px 8px;">
<tr><td align="center">
<table role="presentation" class="wrap" width="600" cellpadding="0" cellspacing="0" style="max-width:600px;width:100%;background:#ffffff;">
  <tr><td style="padding:18px 24px 14px;border-bottom:2px solid ${accent};">
    <table role="presentation" width="100%" cellpadding="0" cellspacing="0"><tr>
      <td align="left" valign="middle">
        <span style="display:inline-block;background:#ffffff;border-radius:6px;">
          <img src="${logo}" alt="${company}" height="52" style="display:block;height:52px;">
        </span>
      </td>
      <td align="right" valign="middle" style="font-size:12px;color:#64748b;line-height:1.5;">
        <strong style="color:#0f172a;font-size:12px;">${company}</strong>
      </td>
    </tr></table>
  </td></tr>
  <tr><td style="padding:24px 24px 8px;">
    <h2 style="margin:0 0 8px;font-size:22px;color:${accent};">Documents for your signature</h2>
    <p style="font-size:12px;color:#64748b;margin:0 0 14px;">Review and sign securely online. No account needed.</p>
    <p style="font-size:13px;font-weight:bold;color:#0f172a;">Dear <span style="color:${green};">${name}</span>,</p>
    <p style="font-size:13px;color:#334155;">${intro}</p>
    ${messageBox}
    <table role="presentation" width="100%" cellpadding="0" cellspacing="0" style="border:1px solid #e5e7eb;margin:18px 0;border-collapse:collapse;">
      <tr><td colspan="2" style="background:${green};color:#ffffff;font-weight:bold;font-size:14px;padding:11px 16px;">Signing Summary</td></tr>
      ${rowsHtml}
    </table>
    ${box(`Documents (${documents.length})`, `<ul style="margin:0;padding-left:20px;font-size:13px;color:#334155;">${docItems}</ul>`)}
    ${needItems && !isCopy ? box("Please have ready", `<ul style="margin:0;padding-left:20px;font-size:13px;color:#334155;">${needItems}</ul>`, green) : ""}
    ${action}
  </td></tr>
  <tr><td style="background:#f8fafc;border-top:1px solid #e5e7eb;padding:20px 24px;">
    <h3 style="margin:0 0 8px;font-size:17px;color:${accent};">Need Help?</h3>
    <p style="margin:0 0 10px;font-size:13px;color:#475569;line-height:1.5;">Our support team is available to assist you with any questions.</p>
    ${helpContacts}
  </td></tr>
  <tr><td style="padding:18px 24px 22px;border-top:1px solid #e5e7eb;">
    <p style="margin:0;font-size:10.5px;color:#94a3b8;">This email was sent on behalf of ${company}. If the button above doesn't work, contact us directly.</p>
    <p style="margin:6px 0 0;font-size:10.5px;color:#94a3b8;">&copy; ${new Date().getFullYear()} ${company}. All rights reserved.</p>
  </td></tr>
</table>
</td></tr>
</table>
</body>
</html>`;
};

export const sendSigningEmail = async ({
  recipientEmail,
  recipientName,
  partyRole,
  subject,
  message,
  companyName,
  companyLogo,
  documents,
  requiredFields,
  signLink,
  otp,
  expiresAt,
  requestNo,
  orderNo,
  ccEmails,
  bccEmails,
}) => {
  const base = {
    recipientName,
    partyRole,
    companyName,
    companyLogo,
    message,
    documents,
    requiredFields,
    expiresAt,
    requestNo,
    orderNo,
  };
  const finalSubject = subject?.trim() || "Documents for your signature";

  try {
    await transporter.sendMail({
      from: "Royal Gulf Shipping & Logistics",
      to: recipientEmail,
      subject: finalSubject,
      html: buildSigningEmailHtml({ ...base, signLink, otp, isCopy: false }),
    });
  } catch (error) {
    logger.error("Failed to send signing email", {
      recipientEmail,
      error: error.message,
    });
    return { success: false, error: error.message };
  }

  const copyHtml = buildSigningEmailHtml({ ...base, isCopy: true });
  const copySubject = `[Copy] ${finalSubject}`;
  const cc = ccEmails?.length ? ccEmails : [];
  const bcc = bccEmails?.length ? bccEmails : [];
  try {
    if (cc.length) {
      await transporter.sendMail({
        from: "Royal Gulf Shipping & Logistics",
        to: cc,
        bcc: bcc.length ? bcc : undefined,
        subject: copySubject,
        html: copyHtml,
      });
    } else {
      for (const addr of bcc) {
        await transporter.sendMail({
          from: "Royal Gulf Shipping & Logistics",
          to: addr,
          subject: copySubject,
          html: copyHtml,
        });
      }
    }
  } catch (error) {
    logger.warn("Signing copy email failed", { error: error.message });
  }

  return { success: true };
};
