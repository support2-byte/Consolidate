const BLANK = "_________________";
const SHORT_BLANK = "________";

export const esc = (v) =>
  String(v ?? "")
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;")
    .replace(/'/g, "&#39;");

const val = (v, fallback = BLANK) => {
  const s = v === null || v === undefined ? "" : String(v).trim();
  return s ? esc(s) : fallback;
};

const fmtDate = (d) =>
  new Date(d || Date.now())
    .toLocaleDateString("en-GB", {
      day: "2-digit",
      month: "short",
      year: "numeric",
      timeZone: "UTC",
    })
    .replace(/ /g, "-");

const DOCS = {
  third_party_shipper_indemnity: {
    title: "3rd Party Shipper Indemnity for each order format",
    header: true,
    to: ["3rd Party Shipper", "Address,", "Karachi - Pakistan."],
    mode: "EXPORT",
    partyLabel: "Co-Loader",
    clause2: "plain",
    idLabel: "CNIC ID #",
  },
  dubai_letter_of_indemnity: {
    title: "Dubai Letter of Indemnity for Customs",
    header: true,
    to: [
      "Anti Narcotics Force,",
      "Dubai, Sharjah Customs,",
      "United Arab Emirates.",
    ],
    mode: "EXPORT",
    partyLabel: "EXPORTER :",
    clause2: "plain",
    idLabel: "Emirates ID #",
  },
  karachi_stamp_paper_undertaking: {
    title: "Karachi Govt. Customs Stamp Paper Undertaking",
    header: false,
    stamp: true,
    to: [
      "Anti Narcotics Force,",
      "Dubai, Sharjah Customs,",
      "United Arab Emirates.",
    ],
    mode: "EXPORT",
    partyLabel: "EXPORTER :",
    clause2: "agents",
    idLabel: "CNIC ID #",
  },
  karachi_customs_undertaking: {
    title: "Karachi Undertaking for Customs",
    header: false,
    to: [
      "Anti Narcotics Force,",
      "Port Qasim / Karachi,",
      "The Deputy Collector of Customs Exports,",
      "West Wharf / East Wharf / KICT / PICT / PORT QASIM,",
      "Karachi,",
    ],
    mode: "EXPORT",
    partyLabel: "EXPORTER :",
    clause2: "agents",
    idLabel: "CNIC ID #",
  },
  receiver_undertaking_dubai_customs: {
    title: "Receiver Undertaking for Dubai Customs",
    header: true,
    to: ["3rd Party Consignee", "Address,", "Dubai UAE."],
    mode: "IMPORT",
    partyLabel: "Co-Loader :",
    clause2: "plain",
    idLabel: "Emirates ID #",
  },
  receiver_undertaking_dubai_anf: {
    title: "Receiver Undertaking Dubai ANF",
    header: true,
    to: [
      "Anti Narcotics Force,",
      "Dubai, Sharjah Customs,",
      "United Arab Emirates.",
    ],
    mode: "IMPORT",
    partyLabel: "Co-Loader :",
    clause2: "plain",
    idLabel: "Emirates ID #",
  },
  sender_undertaking_third_party: {
    title: "Sender Undertaking for 3rd Party Shipper",
    header: true,
    to: ["3rd Party Shipper", "Address,", "Karachi - Pakistan."],
    mode: "EXPORT",
    partyLabel: "Co-Loader :",
    clause2: "plain",
    idLabel: "Emirates ID #",
  },
};

const totalPackages = (o) => {
  let total = 0;
  for (const r of o.receivers || [])
    for (const d of r.shippingdetails || [])
      total += parseInt(d.totalNumber) || 0;
  return total;
};

const goodsDescription = (o) => {
  if (o.goods_description) return o.goods_description;
  const set = new Set();
  for (const r of o.receivers || [])
    for (const d of r.shippingdetails || []) {
      const label = [d.category, d.subcategory]
        .filter(Boolean)
        .join(" ")
        .trim();
      if (label) set.add(label);
    }
  return [...set].join(", ");
};

const idLines = (submission) => {
  const sub = submission || {};
  const n = sub.idNumber || "";
  return {
    passport: sub.idType === "passport" ? n : "",
    cnic: sub.idType === "cnic" ? n : "",
    emirates: sub.idType === "emirates_id" ? n : "",
    anyId: n,
  };
};

const SIG_RE = /^data:image\/png;base64,[A-Za-z0-9+/=]+$/;
const SIG_IMG =
  "display:block;max-height:38px;max-width:170px;width:auto;height:auto;filter:grayscale(100%) contrast(110%);mix-blend-mode:multiply";

const signatureCell = (submission) =>
  SIG_RE.test(submission?.signatureDataUrl || "")
    ? `<div style="display:inline-block;min-width:170px;border-bottom:1px solid #000;padding:0 6px 2px 0"><img src="${submission.signatureDataUrl}" alt="signature" style="${SIG_IMG}" /></div>`
    : `: <span style="display:inline-block;min-width:160px;border-bottom:1px solid #000;">&nbsp;</span>`;

const fmtStamp = (d) => {
  const t = new Date(d);
  if (isNaN(t.getTime())) return "";
  return `${t.toISOString().slice(0, 10)} ${t.toISOString().slice(11, 19)} UTC`;
};

const recordBlock = (submission) => {
  const r = submission?.record;
  if (!r || !r.signedAt) return "";
  const rows = [
    ["Signed by", esc(r.signerName || "")],
    ["Signed on", esc(fmtStamp(r.signedAt))],
    ["Request", esc(r.requestNo || "")],
    ["Document reference", esc(String(r.signedHash || "").slice(0, 32))],
  ]
    .filter(([, v]) => v)
    .map(
      ([k, v]) =>
        `<tr><td style="padding:1px 14px 1px 0;color:#555;white-space:nowrap">${k}</td><td style="padding:1px 0;font-family:Consolas,monospace">${v}</td></tr>`,
    )
    .join("");
  return `<div style="width:850px;max-width:100%;margin:14px auto 0;padding:10px 14px;border:1px solid #cfd6dd;border-left:4px solid #1a7a6e;background:#f8fafb;font-family:Arial,sans-serif;font-size:11px;color:#222"><div style="font-weight:bold;letter-spacing:.04em;text-transform:uppercase;font-size:10px;color:#1a7a6e;margin-bottom:4px">Electronic signature record</div><table style="border-collapse:collapse">${rows}</table><div style="margin-top:4px;color:#666">Signed electronically after one-time code verification. Any change to this document after signing alters its reference.</div></div>`;
};

const BASE_CSS = `
*{margin:0;padding:0;box-sizing:border-box}
body{font-family:Arial,sans-serif;background:#f5f5f5;padding:20px;color:#000}
.document{width:850px;max-width:100%;margin:0 auto;background:#fff;padding:50px;box-shadow:0 0 10px rgba(0,0,0,.1)}
.right{text-align:right;margin-bottom:40px;font-size:14px}
.right div{margin-bottom:5px}
.dated{font-style:italic;font-size:14px;margin-bottom:10px}
.to{margin-bottom:10px;font-size:15px}.to div{margin-bottom:5px}
.heading{font-weight:bold;font-size:15px;text-align:center;margin-bottom:10px}
.subject{margin-bottom:20px;font-size:15px}
.subject .ind{margin-left:99px;margin-top:5px}
.clause{font-size:15px;line-height:1.6;margin-bottom:20px;text-align:justify}
.goods{font-weight:bold;text-decoration:underline}
table.sig{width:100%;border-collapse:collapse;margin-bottom:30px;font-size:15px}
table.sig td{padding:2px 0;vertical-align:top}
table.sig td:first-child{width:150px}
.footer{text-align:center;font-size:12px;margin-top:10px;line-height:1.6}
.stamp{height:385px;border:1px dashed #999;margin-bottom:20px;display:flex;align-items:center;justify-content:center;color:#777;font-size:13px}
table.items{width:100%;border-collapse:collapse;font-size:14px}
table.items th,table.items td{border:1px solid #000;padding:6px;text-align:left}
.page{page-break-after:always}
.page:last-child{page-break-after:auto}
@media print{@page{size:A4;margin:0}body{background:#fff;padding:0}.document{box-shadow:none;width:100%;padding:15mm}}
`;

const wrap = (title, body) =>
  `<!DOCTYPE html><html lang="en"><head><meta charset="UTF-8"><meta name="viewport" content="width=device-width, initial-scale=1.0"><title>${esc(
    title,
  )}</title><style>${BASE_CSS}</style></head><body>${body}</body></html>`;

const renderConfigDoc = (cfg, data, { companyName, issuedAt, submission }) => {
  const o = data;
  const co = esc(companyName || "Royal Gulf Shipping & Logistics LLC");
  const ids = idLines(submission);
  const senderCompany = o.sender_company || o.sender_name;
  const receiver0 = (o.receivers || [])[0] || {};
  const deliveryAddress = receiver0.receiverAddress || "";
  const tradeLicense = submission?.tradeLicenseNumber || "";

  const header = cfg.header
    ? `<div class="right">
        <div>${val(senderCompany)}</div>
        <div>${val(o.sender_address)}</div>
        <div>Trade License #: ${val(tradeLicense, SHORT_BLANK)}</div>
        <div>Passport No: ${val(ids.passport, SHORT_BLANK)}</div>
        <div>${esc(cfg.idLabel)} ${val(ids.cnic || ids.emirates, SHORT_BLANK)}</div>
        <div>Tel #: ${val(o.sender_contact, SHORT_BLANK)}</div>
      </div>`
    : "";

  const stamp = cfg.stamp ? `<div class="stamp">Stamp paper area</div>` : "";

  const clause2 =
    cfg.clause2 === "agents"
      ? `2. We hereby agree that "<b>${val(senderCompany)}</b> &amp; their agents" ${co}, are only a Warehousing &amp; Distribution agents on behalf our ourselves to arrange the transport and clearance of the subject shipment and holds no responsibility in event of any prohibited goods, drugs or narcotics found in the consignment at any point of inspection/examination by ports/customs authorities while in process of shipping and clearance.`
      : `2. We hereby agree that ${co}, are only a Warehousing &amp; Distribution agent on behalf our ourselves to arrange the transport and clearance of the subject shipment and holds no responsibility in event of any prohibited goods, drugs or narcotics found in the consignment at any point of inspection/examination by ports/customs authorities while in process of shipping and clearance.`;

  const body = `<div class="document">
    ${stamp}${header}
    <div class="dated">Dated: ${fmtDate(issuedAt)}</div>
    <div class="to"><div>To,</div>${cfg.to.map((l) => `<div>${esc(l)}</div>`).join("")}</div>
    <div class="heading">Letter of Indemnity, Agreement</div>
    <div class="subject">
      <div><b>SUBJECT:</b> ${cfg.mode} OF <b>${totalPackages(o)} Pkgs</b>, Order Number: <b>${val(o.rgl_booking_number)}</b></div>
      <div class="ind">${esc(cfg.partyLabel)} <b>${val(o.sender_name)}</b></div>
      <div class="ind">Passport No : <b>${val(ids.passport, SHORT_BLANK)}</b></div>
      <div class="ind">CNIC / Emirates ID : <b>${val(ids.cnic || ids.emirates, SHORT_BLANK)}</b></div>
    </div>
    <div class="clause">WE, THE UNDERSIGNED, DO HEREBY UNDERTAKE, AND AGREE AS FOLLOWS,</div>
    <div class="clause">1. BOUND AND UNDERTAKE OURSELVES THAT IF ANY CONTRABAND DRUG OR NARCOTICS ARE FOUND OR REPORTED IN THE GOODS, ITS PACKING OR CONCEALED IN THE SUBJECT QTY AT ANY STAGE UNDER RULES AND REGULATION MADE THEREUNDER.</div>
    <div class="clause">${clause2}</div>
    <div class="clause">3. FURTHER UNDERTAKE THAT THIS CONSIGNMENT CONTAIN ONLY <span class="goods">${val(goodsDescription(o))}</span> AND DOES NOT CONTAIN ANY CONTRABAND NARCOTIC / DRUGS ETC., AND UNDERTAKE TO BE FULLY HELD GOOD OWNER RESPONSIBLE IF FOUND IN THE CONSIGNMENT AT ANY STAGE.</div>
    <div class="clause">4. IF IS THEREFORE, REQUEST TO ACCEPT OUR UNDERTAKING FOR ALLOWING SHIPMENT OF GOODS.</div>
    <table class="sig">
      <tr><td>GOODS OWNER</td><td>: <b>${val(o.sender_name)}</b></td></tr>
      <tr><td>Company Name</td><td>: ${val(senderCompany)}</td></tr>
      <tr><td>Delivery Address</td><td>: ${val(deliveryAddress)}</td></tr>
      <tr><td>${esc(cfg.idLabel)}</td><td>: ${val(ids.anyId, SHORT_BLANK)}</td></tr>
      <tr><td>Trade License #</td><td>: ${val(tradeLicense, SHORT_BLANK)}</td></tr>
      <tr><td>Signature</td><td>${signatureCell(submission)}</td></tr>
      <tr><td>Name</td><td>: ${val(o.sender_name)}</td></tr>
    </table>
    <div class="footer">We hereby understand and confirm the document is digitally signed and is fully authorized to use if needed in event of any clearance process.</div>
  </div>`;
  return wrap(cfg.title, body);
};

const extractContainers = (o) => {
  const list = [];
  for (const r of o.receivers || []) {
    for (const d of r.shippingdetails || [])
      for (const a of d.containerAssignments || [])
        if (a.container_number && !list.includes(a.container_number))
          list.push(a.container_number);
    if (!list.length && r.containers?.length)
      for (const c of r.containers) if (!list.includes(c)) list.push(c);
  }
  if (!list.length) list.push(o.associated_container || "");
  return list;
};

const ordersForContainer = (o, container) => {
  const rows = [];
  for (const r of o.receivers || [])
    for (const d of r.shippingdetails || [])
      for (const a of (d.containerAssignments || []).filter(
        (x) => x.container_number === container,
      ))
        rows.push({
          orderRef: o.rgl_booking_number,
          itemName: d.itemName,
          quantity: a.assigned_qty,
          weight: a.assigned_weight_kg,
        });
  if (!rows.length) {
    const d = o.receivers?.[0]?.shippingdetails?.[0];
    rows.push({
      orderRef: o.rgl_booking_number,
      itemName: d?.itemName,
      quantity: d?.totalNumber,
      weight: d?.weight,
    });
  }
  return rows;
};

const categoryForContainer = (o, container) => {
  for (const r of o.receivers || [])
    for (const d of r.shippingdetails || [])
      for (const a of d.containerAssignments || [])
        if (a.container_number === container) return d.itemName || "";
  return "";
};

const renderAnf = (data, { issuedAt, submission }) => {
  const o = data;
  const ids = idLines(submission);
  const pages = extractContainers(o).map((container) => {
    const rows = ordersForContainer(o, container)
      .map(
        (r) =>
          `<tr><td>${val(r.orderRef, SHORT_BLANK)}</td><td>${val(r.itemName, SHORT_BLANK)}</td><td>${val(r.quantity, SHORT_BLANK)}</td><td>${val(r.weight, SHORT_BLANK)}</td></tr>`,
      )
      .join("");
    return `<div class="document page">
      <div class="stamp">Stamp paper area</div>
      <div class="dated">Dated: ${fmtDate(issuedAt)}</div>
      <div class="to">
        <div>To,</div><div>Anti Narcotics Force,</div><div>Port Qasim / Karachi,</div>
        <div>The Deputy Collector of Customs Exports,</div>
        <div>West Wharf / East Wharf / KICT / PICT / PORT QASIM,</div><div>Karachi,</div>
      </div>
      <div class="heading">Letter of Indemnity, Undertaking</div>
      <div class="subject">
        <b>SUBJECT:</b> Container No <b>${val(container, SHORT_BLANK)}</b>,
        Vide GD No : <b>${val(o.gd_number, SHORT_BLANK)}</b>
        ${o.system_number ? ` Order Form # <b>${val(o.system_number)}</b>` : ""}
      </div>
      <div class="subject"><b>EXPORTER:</b> ${val(o.sender_name)}</div>
      <div class="subject">CNIC : ${val(ids.cnic || ids.anyId, "_____-_______-_")}</div>
      <div class="clause">WE, THE UNDERSIGNED, DO HEREBY UNDERTAKE, AND AGREE AS FOLLOWS, BOUND AND UNDERTAKE OURSELVES THAT IF ANY CONTRABAND DRUG OR NARCOTICS ARE FOUND OR REPORTED IN THE GOODS, ITS PACKING OR CONCEALED IN THE SUBJECT QTY AT ANY STAGE UNDER RULES AND REGULATION MADE THEREUNDER.</div>
      <div class="clause">1. FURTHER UNDERTAKE THAT THIS CONSIGNMENT CONTAIN ONLY <span class="goods">${val(categoryForContainer(o, container) || goodsDescription(o))}</span> AND DOES NOT CONTAIN ANY CONTRABAND NARCOTIC / DRUGS ETC. AND UNDERTAKE TO BE FULLY HELD GOOD OWNER RESPONSIBLE IF FOUND IN THE CONSIGNMENT AT ANY STAGE.</div>
      <div class="clause">2. WE FURTHER LIKE TO BRING IN YOUR KNOWLEDGE THE SAID CONSIGNMENT CONTAINERS THE BELOW ORDERS FOR EXPORT (CONTAINER ${val(container, SHORT_BLANK)}).</div>
      <table class="items"><thead><tr><th>Order No</th><th>Item Name</th><th>Qty / Pkgs</th><th>Weight (kg)</th></tr></thead><tbody>${rows}</tbody></table>
      <div class="clause" style="margin-top:20px">3. IT IS THEREFORE, REQUESTED TO ACCEPT OUR UNDERTAKING FOR ALLOWING SHIPMENT OF GOODS.</div>
      <table class="sig">
        <tr><td>Signature</td><td>${signatureCell(submission)}</td></tr>
        <tr><td>Name</td><td>: ${val(o.sender_name)}</td></tr>
        <tr><td>Trade License #</td><td>: ${val(submission?.tradeLicenseNumber, SHORT_BLANK)}</td></tr>
      </table>
    </div>`;
  });
  return wrap("3rd Party Shipper Undertaking for ANF", pages.join(""));
};

const fmtLong = (d) => {
  if (!d) return SHORT_BLANK;
  const dt = new Date(d);
  if (isNaN(dt.getTime())) return esc(d);
  return dt.toLocaleDateString("en-GB", {
    day: "2-digit",
    month: "short",
    year: "numeric",
    timeZone: "UTC",
  });
};

const renderBooking = (data, { issuedAt, submission }) => {
  const o = data || {};
  const co = o.company || {};
  const self = o.self || {};
  const other = o.other || {};
  const primary = /^#[0-9a-fA-F]{3,8}$/.test(co.primaryColor || "")
    ? co.primaryColor
    : "#e67e22";
  const isSender = self.role === "sender";
  const items = Array.isArray(o.items) ? o.items : [];
  const ids = idLines(submission);
  const dated = new Date(issuedAt || Date.now()).toLocaleDateString("en-GB", {
    day: "2-digit",
    month: "2-digit",
    year: "numeric",
    timeZone: "UTC",
  });
  const stamp = submission
    ? new Date(issuedAt || Date.now()).toUTCString()
    : "";
  const addr = (v) => esc(v || "").replace(/, /g, ",<br>");

  const BK_CSS = `
.bkc{font-family:Arial,sans-serif;font-size:11px;color:#333;line-height:1.35}
.bkc.container{width:800px;max-width:100%;margin:0 auto;border:1px solid #ccc;padding:6px;background:#fff;box-shadow:0 0 10px rgba(0,0,0,.1)}
.bkc table{width:100%;border-collapse:collapse;margin-bottom:0}
.bkc th,.bkc td{padding:3px 4px;vertical-align:top}
.bkc .header-table{margin-bottom:8px}
.bkc .logo-text{color:${primary};font-weight:bold;font-size:18px}
.bkc .main-title{font-size:18px;font-weight:bold}
.bkc .red-text{color:#000;font-weight:500}
.bkc .golden-text{font-weight:500}
.bkc .label-cell{font-weight:bold;background:#f9f9f9;width:15%}
.bkc .pt tr:nth-child(3) td{line-height:2.1;padding:4px 6px}
.bkc .section-header{font-weight:bold;text-align:center;background:#fff;padding:4px;font-size:15px;margin:14px 0 10px}
.bkc .disclaimer{font-size:10px;color:#b8860b;padding:4px;margin:10px 0;line-height:1.3}
.bkc .logo-img{max-width:180px;max-height:60px}
.bkc .signature-img{display:block;max-width:160px;max-height:50px;object-fit:contain}
.bkc .bki td{padding:5px 4px}
@media print{.bkc.container{box-shadow:none}}
`;
  const cell = (v) => val(v, SHORT_BLANK);
  const senderName = isSender ? self.name : other.name;
  const logoHtml = /^https?:\/\//.test(co.logoUrl || "")
    ? `<img src="${esc(co.logoUrl)}" alt="${esc(co.company || "")} Logo" class="logo-img"><br>`
    : `<span class="logo-text">${esc(co.company || "")}</span><br>`;
  const itemRows = items.length
    ? items
        .map(
          (i) => `<tr style="text-align:center;border:1px solid #aaa;">
            <td class="red-text">${val(i.qty, "")}</td>
            <td class="red-text" style="word-break:break-word;">${val([i.category, i.subcategory].filter(Boolean).join(" - "), "")}</td>
            <td class="red-text">${val(i.type, "")}</td>
            <td class="red-text">${val(i.weight, "")}</td>
            <td class="red-text" style="word-break:break-word;">${val(i.portOfLoading, "")}</td>
            <td class="red-text" style="word-break:break-word;">${val(i.portOfDestination, "")}</td></tr>`,
        )
        .join("")
    : `<tr style="height:60px;text-align:center;border:1px solid #aaa;">${`<td class="red-text">${SHORT_BLANK}</td>`.repeat(6)}</tr>`;
  const body = `<style>${BK_CSS}</style><div class="bkc container">
    <table class="header-table" style="border:none;">
      <tr style="border:none;display:flex;align-items:center;gap:125px;">
        <td style="border:none;">${logoHtml}</td>
        <td style="border:none;"><div class="main-title">ORDER CONFIRMATION</div></td>
      </tr>
    </table>
    <table class="pt">
      <tr><td class="label-cell">Dated</td><td class="red-text" colspan="2">${dated}</td></tr>
      <tr style="background:#eee;font-weight:bold;border:1px solid #aaa;"><td style="width:50%;">FROM</td><td colspan="2">TO</td></tr>
      <tr>
        <td class="red-text" style="border:1px solid #aaa;">
          ${esc(co.company || "")}<br>
          Address: ${addr(co.address)}<br>
          Contact Person: ${val(senderName, "")}<br>
          Tel: ${esc(co.phone || "")}<br>
          E-Mail: ${esc(co.email || "")}
        </td>
        <td class="red-text" colspan="2" style="border:1px solid #aaa;color:#000;">
          ${val(self.name, "")}<br>
          ${!isSender && self.company ? `Company: ${esc(self.company)}<br>` : ""}
          Address: ${addr(self.address)}<br>
          Contact Person: ${val(self.name, "")}<br>
          Passport No: <span class="golden-text">${cell(ids.passport)}</span><br>
          Emirates ID / CNIC #: <span class="golden-text">${cell(ids.cnic || ids.emirates)}</span><br>
          Trade License No: <span class="golden-text">${cell(submission?.tradeLicenseNumber)}</span><br>
          Tel: ${cell(self.contact)}<br>
          E-Mail: ${val(self.email, "")}
        </td>
      </tr>
    </table>
    <div class="disclaimer golden-text">This paper serves as an legal responsibility of sender &amp; receiver for the contents of the cargo being shipped through the company ${esc(co.company || "")}. The Sender and Receiver will be only responsible for any loss / damages which results in case of any prohibited items attempted to be shipped through this order.</div>
    <div class="section-header">ACKNOWLEDGMENT AND ACCEPTANCE OF BOOKING</div>
    <table class="bki">
      <tr style="text-align:center;font-weight:bold;background:#eee;border:1px solid #aaa;">
        <td style="width:8%;">QTY</td><td style="width:20%;">CATEGORY / SUBCATEGORY</td><td style="width:10%;">TYPE</td><td style="width:10%;">WEIGHT</td><td style="width:26%;">Port of Loading</td><td style="width:26%;">Port of Destination</td>
      </tr>
      ${itemRows}
      <tr>
        <td colspan="4" rowspan="2"><b>Mode:</b> <span class="red-text">${val(o.mode, SHORT_BLANK)}</span></td>
        <td style="text-align:right;"><b>TOTAL QTY:</b></td>
        <td class="red-text" style="text-align:center;">${val(o.totalQty, "0")}</td>
      </tr>
      <tr>
        <td style="text-align:right;"><b>TOTAL WEIGHT:</b></td>
        <td class="red-text" style="text-align:center;">${val(o.totalWeight, "0")}</td>
      </tr>
      <tr>
        <td colspan="4"><b>EXPECTED SHIP DATE:</b> <span class="red-text">${fmtLong(submission?.expectedShipDate)}</span></td>
        <td colspan="2"></td>
      </tr>
    </table>
    <table>
      <tr class="red-text">
        <td style="border:1px solid #aaa;">Either of the Party from<br>sender or receiver paying the Invoice<br><span style="color:black;">Attn: ${cell(isSender ? self.name : other.name)}</span><br>Tel: ${cell(isSender ? self.contact : other.contact)}</td>
        <td style="border:1px solid #aaa;">Individual or company suppose to be the<br>recipient of the consignment<br><span style="color:black;">Attn: ${cell(isSender ? other.name : self.name)}</span><br>Tel: ${cell(isSender ? other.contact : self.contact)}</td>
      </tr>
    </table>
    <div style="text-align:center;font-weight:bold;padding:5px;margin:10px 0;">We confirm acceptance of said booking, with terms as stated above.</div>
    <table style="margin-top:18px;">
      <tr>
        <td style="width:50%;vertical-align:bottom;padding-bottom:0;">${
          SIG_RE.test(submission?.signatureDataUrl || "")
            ? `<img src="${submission.signatureDataUrl}" class="signature-img" alt="Signature" />`
            : `<div style="height:60px;"></div>`
        }<div style="border-bottom:1px solid #000;height:2px;margin-top:2px;"></div><b>Signature</b></td>
        <td style="width:50%;text-align:center;vertical-align:bottom;"><span>${stamp ? `Time &amp; Date Stamp: ${esc(stamp)}` : ""}</span></td>
      </tr>
      <tr>
        <td style="vertical-align:top;padding-top:8px;"><div style="border-bottom:1px solid #000;height:24px;color:#000;">${val(self.name, "")}</div><b>Name</b></td>
        <td></td>
      </tr>
    </table>
  </div>`;
  return wrap("Booking Confirmation", body);
};

export const renderSigningDocument = ({
  docKey,
  snapshot,
  companyName,
  issuedAt,
  submission = null,
}) => {
  const data = snapshot?.orderData || {};
  const ctx = {
    companyName,
    issuedAt: issuedAt || snapshot?.capturedAt,
    submission,
  };
  let html;
  if (docKey === "booking_confirmation") html = renderBooking(data, ctx);
  else if (docKey === "anf_third_party_undertaking")
    html = renderAnf(data, ctx);
  else {
    const cfg = DOCS[docKey];
    if (!cfg) throw new Error(`Unknown signing document: ${docKey}`);
    html = renderConfigDoc(cfg, data, ctx);
  }
  const record = recordBlock(submission);
  return record ? html.replace("</body>", `${record}</body>`) : html;
};
