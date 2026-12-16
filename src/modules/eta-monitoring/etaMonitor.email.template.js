const MAX_ORDERS = 30;

const TEAL = "#097D76";

const TONES = {
  overdue: { bg: "#c62828", text: "#ffffff" },
  today: { bg: "#fbe9e7", text: "#bf360c" },
  soon: { bg: "#ffe0b2", text: "#e65100" },
  mid: { bg: "#ffecb3", text: "#a15c00" },
  later: { bg: "#fff9c4", text: "#7a6a00" },
};

const toneFor = (d) =>
  d < 0
    ? TONES.overdue
    : d === 0
      ? TONES.today
      : d <= 2
        ? TONES.soon
        : d <= 4
          ? TONES.mid
          : TONES.later;

const dueLabel = (d) =>
  d < 0
    ? `${-d}d overdue`
    : d === 0
      ? "Today"
      : d === 1
        ? "1 day"
        : `${d} days`;

const esc = (v) =>
  String(v ?? "-")
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;");

const fmtDate = (v) => {
  if (!v) return "-";
  const d = new Date(v);
  const p = (n) => String(n).padStart(2, "0");
  return `${p(d.getDate())}/${p(d.getMonth() + 1)}/${d.getFullYear()}`;
};

export const groupEtaReachedItems = (items) => {
  const groups = new Map();
  items.forEach((it) => {
    const key = `${it.rgl_booking_number || ""}`;
    const days = Number(it.days_left);
    if (!groups.has(key)) {
      groups.set(key, {
        formNo: it.rgl_booking_number,
        receiver: it.receiver_name,
        minDays: days,
        eta: it.eta,
        count: 0,
      });
    }
    const g = groups.get(key);
    g.count += 1;
    if (days < g.minDays) {
      g.minDays = days;
      g.eta = it.eta;
    }
  });
  return [...groups.values()].sort((a, b) => a.minDays - b.minDays);
};

const stat = (value, label, tone) => `
  <td align="center" style="padding:14px 6px;background:${tone.bg};border:4px solid #ffffff;">
    <div style="font-size:26px;font-weight:700;color:${tone.text};line-height:1.1;">${value}</div>
    <div style="font-size:11px;color:${tone.text};text-transform:uppercase;letter-spacing:0.5px;margin-top:4px;">${label}</div>
  </td>`;

const cell =
  "padding:10px 12px;border-bottom:1px solid #eef2f6;font-size:13px;";

const row = (g) => {
  const tone = toneFor(g.minDays);
  return `
    <tr>
      <td style="${cell}font-weight:700;color:${TEAL};">${esc(g.formNo)}</td>
      <td style="${cell}color:#334155;">${esc(g.receiver)}</td>
      <td style="${cell}color:#334155;" align="center">${g.count}</td>
      <td style="${cell}color:#334155;white-space:nowrap;">${fmtDate(g.eta)}</td>
      <td style="${cell}" align="right">
        <span style="display:inline-block;background:${tone.bg};color:${tone.text};font-size:12px;font-weight:700;padding:3px 10px;border-radius:12px;white-space:nowrap;">${dueLabel(g.minDays)}</span>
      </td>
    </tr>`;
};

const th = (label, align = "left") =>
  `<td align="${align}" style="padding:8px 12px;background:#f1f5f9;font-size:11px;font-weight:700;color:#64748b;letter-spacing:0.5px;text-transform:uppercase;">${label}</td>`;

export const buildEtaReachedEmailHtml = ({ items, adminUrl }) => {
  const groups = groupEtaReachedItems(items);
  const shown = groups.slice(0, MAX_ORDERS);
  const hidden = groups.length - shown.length;
  const count = (fn) => groups.filter((g) => fn(g.minDays)).length;
  const today = new Date().toLocaleDateString("en-GB", {
    day: "2-digit",
    month: "short",
    year: "numeric",
  });

  return `<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>ETA Monitoring · RGSL</title>
<style>
  body { font-family: 'Segoe UI', Arial, sans-serif; background: #f4f7fc; margin: 0; padding: 32px 16px; color: #1f2937; }
  .card { max-width: 720px; margin: 0 auto; background: #ffffff; border-radius: 16px; overflow: hidden; border: 1px solid #e2e8f0; }
  .header { background: ${TEAL}; color: white; padding: 24px 28px; border-bottom: 4px solid #F38120; }
  .header-title { font-size: 20px; font-weight: 700; margin: 0; }
  .header-subtitle { font-size: 13px; margin: 4px 0 0; color: rgba(255,255,255,0.85); }
  .content { padding: 24px 28px; font-size: 14px; line-height: 1.6; color: #334155; }
  .footer { padding: 16px 28px; background: #f8fafc; font-size: 12px; color: #94a3b8; text-align: center; }
  @media (max-width: 640px) { body { padding: 12px; } .header, .content { padding: 18px; } }
</style>
</head>
<body>
<div class="card">
  <div class="header">
    <h2 class="header-title">Orders reaching ETA</h2>
    <p class="header-subtitle">Royal Gulf Shipping &amp; Logistics · ${today}</p>
  </div>

  <div class="content">
    <p style="margin:0 0 16px;">
      These orders reach their ETA within 7 days or have already passed it.
      If an ETA has changed, please update it in ETA Monitoring.
    </p>

    <table role="presentation" width="100%" cellpadding="0" cellspacing="0" style="margin:0 -4px 16px;width:calc(100% + 8px);">
      <tr>
        ${stat(
          count((d) => d < 0),
          "Overdue",
          TONES.overdue,
        )}
        ${stat(
          count((d) => d === 0),
          "Today",
          TONES.today,
        )}
        ${stat(
          count((d) => d >= 1 && d <= 3),
          "1-3 days",
          TONES.soon,
        )}
        ${stat(
          count((d) => d >= 4),
          "4-7 days",
          TONES.later,
        )}
      </tr>
    </table>

    <table role="presentation" width="100%" cellpadding="0" cellspacing="0" style="border-collapse:collapse;border:1px solid #eef2f6;">
      <tr>
        ${th("Form No")}
        ${th("Receiver")}
        ${th("Items", "center")}
        ${th("ETA")}
        ${th("Due", "right")}
      </tr>
      ${shown.map(row).join("")}
    </table>

    ${
      hidden > 0
        ? `<p style="margin:12px 0 0;font-size:13px;color:#92400e;">+ ${hidden} more order${hidden === 1 ? "" : "s"}. Open ETA Monitoring to see all.</p>`
        : ""
    }

    ${
      adminUrl
        ? `<div style="text-align:center;margin:24px 0 0;">
      <a href="${esc(adminUrl)}" style="display:inline-block;background:${TEAL};color:#ffffff;text-decoration:none;padding:11px 28px;border-radius:40px;font-weight:600;font-size:14px;">Open ETA Monitoring</a>
    </div>`
        : ""
    }
  </div>

  <div class="footer">
    Ready for Delivery and Shipment Delivered orders are not included.<br>
    Automated message. Please do not reply.
  </div>
</div>
</body>
</html>`;
};
