export const RGSL_LOGO =
  "https://royalgulfshipping.com/wp-content/uploads/2025/11/RGSL-LOGO.png";
const SITE = "https://royalgulfshipping.com";

const esc = (v) =>
  String(v ?? "")
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;");

export const money = (n) =>
  Number(n || 0).toLocaleString("en-US", {
    minimumFractionDigits: 2,
    maximumFractionDigits: 2,
  });

export const int = (n) => Number(n || 0).toLocaleString("en-US");
export const plural = (n, one, many) => `${int(n)} ${n === 1 ? one : many}`;

const MONTHS = [
  "Jan",
  "Feb",
  "Mar",
  "Apr",
  "May",
  "Jun",
  "Jul",
  "Aug",
  "Sep",
  "Oct",
  "Nov",
  "Dec",
];

export const fmtDay = (iso) => {
  if (!iso) return "-";
  const [y, m, d] = iso.split("-");
  return `${d}-${MONTHS[Number(m) - 1]}-${y.slice(2)}`;
};

export const fmtStamp = (iso) => {
  const d = new Date(iso);
  const date = new Intl.DateTimeFormat("en-GB", {
    timeZone: "Asia/Dubai",
    day: "2-digit",
    month: "short",
    year: "numeric",
  }).format(d);
  const time = new Intl.DateTimeFormat("en-US", {
    timeZone: "Asia/Dubai",
    hour: "2-digit",
    minute: "2-digit",
    hour12: true,
  }).format(d);
  return `${date} · ${time} UAE`;
};

const CSS = `*{box-sizing:border-box}body{margin:0;background:#f5f7f3;font:14px Arial,sans-serif;color:#263c30}main{max-width:1200px;margin:24px auto;background:#fff;border:1px solid #e1e9df;border-top:6px solid #f7b777;padding:26px;border-radius:12px}h1{font-size:26px;color:#287b52;margin:22px 0 6px}small,.sub{color:#65746a;font-size:12px;line-height:1.5}.top{display:flex;justify-content:space-between;align-items:center;gap:16px;padding-bottom:14px;border-bottom:1px solid #e1e9df}.tiles{display:grid;grid-template-columns:repeat(var(--n,6),1fr);gap:10px;margin:24px 0}.tile{background:#eaf5e9;border:1px solid #dce9dc;border-radius:7px;padding:14px 12px}.tile.warn{background:#fff0df;border-color:#f5d8b9}.tile b{display:block;font-size:22px;color:#287b52;margin-top:7px}.scroll{overflow-x:auto}table{width:100%;border-collapse:collapse;min-width:940px}th{background:#e3f3e7;color:#286343;font-size:12px;text-align:left;padding:13px 9px;border-bottom:2px solid #b9d9bf}td{padding:15px 9px;border-bottom:1px solid #e5ebe4;vertical-align:middle;font-size:13px;line-height:1.5}tbody tr:nth-child(even){background:#fafcf9}.num{text-align:right;white-space:nowrap}.center{text-align:center}.late{background:#fff0df;color:#995319;padding:5px 9px;border-radius:5px;font-weight:bold;white-space:nowrap}.free{color:#287b52;font-weight:bold}.red{color:#c62828;font-weight:bold}.red{color:#c62828;font-weight:bold}tfoot td{background:#e3f3e7;font-weight:bold}.totals{margin:20px 0 0 auto;max-width:430px;border:1px solid #d8e7d9;border-radius:8px;overflow:hidden}.totals div{display:flex;justify-content:space-between;padding:10px 16px;gap:12px}.totals .heading{background:#fff0df;font-weight:bold}.totals .grand{background:#e3f3e7;color:#21633e;font-size:19px;font-weight:bold}.empty{padding:34px;text-align:center;color:#65746a;border:1px solid #e1e9df;border-radius:8px}footer{border-top:1px solid #e1e9df;margin-top:24px;padding-top:14px;color:#65746a;font-size:12px;text-align:center}.cons{color:#287b52;font-size:15px}.order{color:#263c30;font-size:14px}td:first-child{white-space:nowrap}td.last{font-weight:700;color:#286343}.blk{border:1px solid #e1e9df;border-radius:8px;margin:0 0 12px;overflow:hidden;break-inside:avoid}.blk .hd{display:grid;grid-template-columns:24fr 20fr 22fr 18fr 16fr;background:#e3f3e7;padding:10px 12px;gap:10px}.blk .hd small{display:block;font-size:10px;font-weight:bold;color:#286343;text-transform:uppercase;letter-spacing:.3px;margin-bottom:4px}.blk .pt{display:grid;grid-template-columns:1fr 1fr;gap:8px;padding:10px 10px 0}.blk .bx{background:#fafcf9;border:1px solid #e1e9df;border-radius:6px;padding:8px 10px}.blk .bx h4{margin:0 0 5px;font-size:10px;color:#287b52;text-transform:uppercase;letter-spacing:.3px}.blk .bx hr{border:0;border-top:1px solid #e1e9df;margin:7px 0}.blk .nm{font-weight:bold;font-size:14px}.blk .kv{display:grid;grid-template-columns:86px 1fr;gap:6px;font-size:13px;line-height:1.5}.blk .kv span:first-child{color:#65746a;font-size:10px;text-transform:uppercase;padding-top:2px}.blk .ft{display:grid;grid-template-columns:1fr 1fr;gap:2px 8px;padding:8px 12px 10px}.sumh{margin:22px 0 8px;font-size:15px;color:#287b52}table.sum{min-width:0;margin-bottom:20px}table.sum td:first-child{font-weight:bold;white-space:normal}table.sum td,table.sum th{padding:9px 10px}table.sum tfoot td{background:#e3f3e7;font-weight:bold}.tot{background:#e3f3e7;font-weight:bold;padding:12px;border-radius:6px;display:flex;justify-content:space-between;margin:4px 0 8px}@media(max-width:800px){main{margin:0;padding:15px}.tiles{grid-template-columns:repeat(2,1fr)}.top{flex-wrap:wrap}}@media print{.blk .kv,.blk .nm{font-size:10px}main{margin:0;padding:8px;border:0}table{min-width:0}td,th{font-size:10px;padding:7px 4px}.tile b{font-size:16px}.tiles{grid-template-columns:repeat(var(--n,6),1fr)}@page{size:A4 landscape;margin:10mm}}`;

const lineHtml = (l) => {
  const t = esc(l.t);
  if (l.cls === "small") return `<small>${t}</small>`;
  if (l.cls === "cons") return `<b class="cons">${t}</b>`;
  if (l.cls === "order") return `<b class="order">${t}</b>`;
  if (l.cls === "late") return `<span class="late">${t}</span>`;
  if (l.cls === "free") return `<span class="free">${t}</span>`;
  if (l.cls === "red") return `<span class="red">${t}</span>`;
  if (l.bold) return `<b>${t}</b>`;
  return t;
};

const kvHtml = (list) =>
  list
    .map(
      (l) =>
        `<div class="kv"><span>${esc(l.k)}</span><span>${esc(l.v)}</span></div>`,
    )
    .join("");

const sumHtml = (sm) =>
  `<h3 class="sumh">${esc(sm.title)}</h3><table class="sum"><thead><tr>${sm.columns
    .map((c, i) => `<th${i ? ' class="num"' : ""}>${esc(c)}</th>`)
    .join("")}</tr></thead><tbody>${sm.rows
    .map(
      (r) =>
        `<tr>${r
          .map(
            (c, i) =>
              `<td${i ? ` class="num${i === 6 && c !== "0" ? " red" : ""}"` : ""}>${esc(c)}</td>`,
          )
          .join("")}</tr>`,
    )
    .join("")}</tbody><tfoot><tr>${sm.total
    .map((c, i) => `<td${i ? ' class="num"' : ""}>${esc(c)}</td>`)
    .join("")}</tr></tfoot></table>`;

const blocksHtml = (spec) =>
  spec.blocks
    .map(
      (b) =>
        `<div class="blk"><div class="hd">${b.head
          .map(
            (h) =>
              `<div><small>${esc(h.label)}</small>${h.lines.map(lineHtml).join("<br>")}</div>`,
          )
          .join("")}</div><div class="pt">${b.parties
          .map(
            (p) =>
              `<div class="bx"><h4>${esc(p.title)}</h4>${p.people
                .map(
                  (q) =>
                    `<div class="nm">${esc(q.name)}</div>${kvHtml(q.lines)}`,
                )
                .join("<hr>")}</div>`,
          )
          .join("")}</div><div class="ft">${kvHtml(
          b.facts.map(([k, v]) => ({ k, v })),
        )}</div></div>`,
    )
    .join("") +
  (spec.totalCells
    ? `<div class="tot"><span>${esc(spec.totalLabel)}</span><span>${esc(spec.totalCells.join("   "))}</span></div>`
    : "") +
  `<p class="sub">${esc(spec.footnote)}</p>`;

export const renderReportHtml = (spec, { logoUrl = RGSL_LOGO } = {}) => {
  const isBlocks = spec.layout === "blocks";
  const head = (spec.columns || [])
    .map(
      (c) =>
        `<th class="${c.align || ""}">${esc(c.label).replace(/\n/g, "<br>")}</th>`,
    )
    .join("");

  const body = (spec.rows || [])
    .map(
      (cells) =>
        `<tr>${cells
          .map(
            (lines, i) =>
              `<td class="${spec.columns[i].align || ""}${i === cells.length - 1 ? " last" : ""}">${lines
                .map(lineHtml)
                .join("<br>")}</td>`,
          )
          .join("")}</tr>`,
    )
    .join("");

  const foot =
    spec.totalCells && !isBlocks
      ? `<tfoot><tr><td colspan="${spec.totalSpan}">${esc(spec.totalLabel)}</td>${spec.columns
          .slice(spec.totalSpan)
          .map(
            (c, i) =>
              `<td class="${c.align === "num" ? "num" : ""}">${esc(spec.totalCells[i + spec.totalSpan] ?? "")}</td>`,
          )
          .join("")}</tr></tfoot>`
      : "";

  const table = isBlocks
    ? spec.blocks.length
      ? blocksHtml(spec)
      : `<div class="empty">${esc(spec.emptyText)}</div><p class="sub">${esc(spec.footnote)}</p>`
    : spec.rows.length
      ? `<div class="scroll"><table><thead><tr>${head}</tr></thead><tbody>${body}</tbody>${foot}</table></div>
<div class="totals"><div class="heading">${esc(spec.box.heading)}</div>${spec.box.lines
          .map(([a, b]) => `<div><span>${esc(a)}</span><b>${esc(b)}</b></div>`)
          .join(
            "",
          )}<div class="grand"><span>${esc(spec.box.grandLabel)}</span><span>${esc(spec.box.grandValue)}</span></div></div>
<p class="sub">${esc(spec.footnote)}</p>`
      : `<div class="empty">${esc(spec.emptyText)}</div><p class="sub">${esc(spec.footnote)}</p>`;

  return `<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>${esc(spec.title)} | Royal Gulf</title><style>${CSS}</style></head><body><main><div class="top"><img src="${esc(logoUrl)}" width="250" style="max-width:100%;height:auto" alt="Royal Gulf Shipping &amp; Logistics LLC"><div style="text-align:right"><b style="color:#287b52">DAILY MANAGEMENT REPORT</b><br>${esc(fmtStamp(spec.generatedAt))}<br><small>${esc(spec.warehouseLabel)}</small></div></div><h1>${esc(spec.title)}</h1><div class="sub">${esc(spec.subtitle)}</div>${spec.summary ? sumHtml(spec.summary) : ""}${spec.tiles.length ? `<div class="tiles" style="--n:${spec.tiles.length}">` : ""}${spec.tiles
    .map(
      (t) =>
        `<div class="tile${t.warn ? " warn" : ""}"><small>${esc(t.label)}</small><b>${esc(t.value)}</b></div>`,
    )
    .join(
      "",
    )}${spec.tiles.length ? "</div>" : ""}${table}<footer>Royal Gulf Shipping &amp; Logistics LLC · <a style="color:#287b52" href="${SITE}">royalgulfshipping.com</a> · Internal management report</footer></main></body></html>`;
};
