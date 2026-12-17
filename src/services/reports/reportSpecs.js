import { fmtDay, fmtStamp, int, money, plural } from "./reportTemplate.js";
import { dayNumber } from "./reportBuilder.js";

const consLabel = (c) =>
  c
    ? String(c)
        .split(", ")
        .map((x) => `C${x.replace(/^c(?=\d)/i, "")}`)
        .join(", ")
    : "Unassigned";

const party = (r, from = "Sender", to = "Receiver") => [
  { cls: "small", t: from },
  { t: r.sender || "-" },
  { cls: "small", t: to },
  { bold: true, t: r.receiver || r.consignee || "-" },
];

const consCell = (r, withPay = false) => [
  { cls: "cons", t: consLabel(r.consignment) },
  { cls: "order", t: `#${r.formNo}` },
  { cls: "small", t: `Created: ${fmtDay(r.orderCreated)}` },
  ...(withPay && r.payStatus
    ? [
        {
          cls:
            r.payStatus === "Paid"
              ? "free"
              : r.payStatus === "No invoice"
                ? "small"
                : "red",
          t: r.payStatus,
        },
      ]
    : []),
];

const containerCell = (r) =>
  r.containers.length ? r.containers.map((c) => ({ t: c })) : [{ t: "-" }];

const rfdCell = (r, colored = false) => [
  { t: fmtDay(r.rfdDate) },
  ...(r.days == null
    ? []
    : [
        colored
          ? {
              cls: r.days > 3 ? "red" : "free",
              t: plural(r.days, "day", "days"),
            }
          : { bold: true, t: plural(r.days, "day", "days") },
      ]),
];

const storageCell = (r) => [
  r.billableDays == null
    ? { t: "-" }
    : r.billableDays > 0
      ? { cls: "late", t: plural(r.billableDays, "day", "days") }
      : { cls: "free", t: "0 · Free" },
];

const amountsCell = (list, extra) => {
  if (!list.length) return [{ t: "-" }];
  const out = [];
  for (const f of list) {
    out.push(
      { cls: "small", t: f.currency },
      { bold: true, t: money(f.amount) },
    );
  }
  if (extra) out.push({ cls: "small", t: extra });
  return out;
};

const aedCell = (r, value) => [
  { t: r.hasInvoice ? `${money(value)}${r.rateMissing ? " *" : ""}` : "-" },
];

const missingRateNote = (report) =>
  report.rateMissing
    ? " * Some invoices have no exchange rate and are left out of the AED figures."
    : "";

const balanceCell = (r) =>
  amountsCell([
    ...r.fcy,
    ...(r.aedBalanceDirect > 0
      ? [{ currency: "AED", amount: r.aedBalanceDirect }]
      : []),
  ]);

export const rfdSpec = (
  report,
  { warehouseLabel = "Dubai warehouse" } = {},
) => ({
  kind: "rfd",
  title: "Daily Warehouse Outstanding Report",
  subtitle: "Cargo ready for delivery and awaiting collection or delivery",
  generatedAt: report.generatedAt,
  warehouseLabel,
  tiles: [
    { label: "Pending orders", value: int(report.tiles.orders) },
    { label: "Consignments", value: int(report.tiles.consignments) },
    { label: "Pending packages", value: int(report.tiles.packages) },
    {
      label: "Pending weight (KG)",
      value: int(Math.round(report.tiles.weightKg)),
    },
    {
      label: "Orders in billable storage",
      value: int(report.tiles.billableOrders),
      warn: true,
    },
    {
      label: "Outstanding AED",
      value: money(report.tiles.outstandingAed),
      warn: true,
    },
  ],
  columns: [
    { label: "Consignment / Order\nCreated Date", w: 100 },
    { label: "Container No.", w: 84 },
    { label: "Shipper /\nConsignee", w: 150 },
    { label: "Pkgs", align: "num", w: 38 },
    { label: "Kgs", align: "num", w: 48 },
    { label: "RFD Date /\nDays", w: 74 },
    { label: "Billable\nDays", align: "center", w: 62 },
    { label: "FCY /\nAmount", align: "num", w: 114 },
    { label: "Amount\n(AED)", align: "num", w: 115 },
  ],
  rows: report.rows.map((r) => [
    consCell(r, true),
    containerCell(r),
    party(r, "Shipper", "Consignee"),
    [{ t: int(r.pkgs) }],
    [{ t: int(Math.round(r.kgs)) }],
    rfdCell(r, true),
    storageCell(r),
    balanceCell(r),
    aedCell(r, r.balanceAed),
  ]),
  totalLabel: `TOTAL · ${plural(report.tiles.orders, "ORDER", "ORDERS")}`,
  totalSpan: 3,
  totalCells: {
    3: int(report.tiles.packages),
    4: int(Math.round(report.tiles.weightKg)),
    8: money(report.tiles.outstandingAed),
  },
  box: {
    heading: "Outstanding payment totals",
    lines: [
      ...report.totals.fcy.map((f) => [`FCY – ${f.currency}`, money(f.amount)]),
      ["AED balances", money(report.totals.aedBalances)],
    ],
    grandLabel: "Total AED",
    grandValue: money(report.totals.totalAed),
  },
  footnote: `Storage: first ${report.freeDays} calendar days free; billable from day ${report.freeDays + 1}. RFD date is day 0. Amounts are unpaid balances; unbilled storage fees excluded.${missingRateNote(report)}`,
  emptyText: "No cargo is ready for delivery.",
  subject: `Daily Warehouse Outstanding Report - ${fmtStamp(report.generatedAt).split(" · ")[0]} (${plural(report.tiles.orders, "order", "orders")}, AED ${money(report.tiles.outstandingAed)})`,
  fileName: `Warehouse-Outstanding-${report.reportDate}.pdf`,
});

const ARRIVED_LABELS = {
  "Ready for Delivery": "RFD",
  "Shipment Delivered": "Delivered",
};

const statusCell = (r) => [
  ...(r.statuses.length
    ? r.statuses.map((s) => ({ bold: true, t: s }))
    : [{ t: "-" }]),
  ...(r.rfdDate ? [{ cls: "small", t: `Since ${fmtDay(r.rfdDate)}` }] : []),
];

const etaCell = (r, today) => {
  if (!r.eta) return [{ cls: "small", t: "No ETA" }];
  const line = { bold: true, t: fmtDay(r.eta) };
  if (r.statuses.length && r.statuses.every((s) => ARRIVED_LABELS[s])) {
    return [
      line,
      {
        cls: "small",
        t: r.statuses.map((s) => ARRIVED_LABELS[s]).join(" / "),
      },
    ];
  }
  const d = dayNumber(r.eta) - dayNumber(today);
  if (d < 0)
    return [line, { cls: "red", t: `${plural(-d, "day", "days")} past` }];
  if (d === 0) return [line, { cls: "late", t: "Today" }];
  return [line, { cls: "small", t: `in ${plural(d, "day", "days")}` }];
};

const statusFilterText = (list) => {
  if (!list.length) return "All statuses";
  const text = list.join(", ");
  return text.length > 110 ? `${list.length} statuses selected` : text;
};

const personLines = (p) => [
  ...(p.contact ? [{ k: "Contact", v: p.contact }] : []),
  ...(p.email ? [{ k: "Email", v: p.email }] : []),
  ...(p.address ? [{ k: "Address", v: p.address }] : []),
  ...p.ids.map(([k, v]) => ({ k, v })),
];

const partyBox = (title, list) => ({
  title,
  people: (list.length ? list : [{ name: "", ids: [] }]).map((p) => ({
    name: p.name || "-",
    lines: personLines(p),
  })),
});

const factList = (r) => {
  const more = r.goods.length > 4 ? ` (+${r.goods.length - 4} more)` : "";
  return [
    ["Route", r.routeParts.join(" → "), r.routeParts],
    ["Goods", r.goods.slice(0, 4).join("; ") + (r.goods.length ? more : "")],
    ["Vessel", r.vessel.join(", ")],
    ["Voyage", r.voyage.join(", ")],
    ["Shipping line", r.shippingLine.join(", ")],
    ["Seal no.", r.seals.join(", ")],
    ["Container", r.containerKinds.join(", ")],
    ["Booking ref", r.bookingRef],
    ["Marks", r.marks.join("; ")],
    ["Remarks", r.remarks.join("; ")],
  ].filter(([, v]) => v);
};

const statusTitle = () => "Status Report";

const dateRangeText = (from, to) => {
  if (from && to) return `${fmtDay(from)} to ${fmtDay(to)}`;
  if (from) return `from ${fmtDay(from)}`;
  if (to) return `up to ${fmtDay(to)}`;
  return "any date";
};

export const statusSpec = (
  report,
  { warehouseLabel = "Dubai warehouse" } = {},
) => {
  const filter = report.statusFilter || [];
  const t = report.tiles;
  const numbers = (a) => [
    int(a.orders),
    int(a.consignments),
    int(a.containers),
    int(a.packages),
    int(Math.round(a.weightKg)),
    int(a.overdueOrders),
  ];
  const byName = new Map(
    (report.statusSummary || []).map((x) => [x.status, x]),
  );
  const names = filter.length ? filter : [...byName.keys()];
  const zero = {
    orders: 0,
    consignments: 0,
    containers: 0,
    packages: 0,
    weightKg: 0,
    overdueOrders: 0,
  };
  const multi = filter.length !== 1;

  return {
    kind: "status",
    layout: "blocks",
    title: statusTitle(filter),
    subtitle: [
      `Status: ${statusFilterText(filter)}`,
      (report.createdFrom || report.createdTo) &&
        `Order created: ${dateRangeText(report.createdFrom, report.createdTo)}`,
    ]
      .filter(Boolean)
      .join("  ·  "),
    generatedAt: report.generatedAt,
    warehouseLabel,
    tiles: multi
      ? []
      : [
          { label: "Orders", value: int(t.orders) },
          { label: "Consignments", value: int(t.consignments) },
          { label: "Containers", value: int(t.containers) },
          { label: "Packages", value: int(t.packages) },
          { label: "Weight (KG)", value: int(Math.round(t.weightKg)) },
          { label: "Orders past ETA", value: int(t.overdueOrders), warn: true },
        ],
    summary: multi
      ? {
          title: "Summary by status",
          columns: [
            "Status",
            "Orders",
            "Consignments",
            "Containers",
            "Packages",
            "Weight (KG)",
            "Past ETA",
          ],
          rows: names.map((n) => [n, ...numbers(byName.get(n) || zero)]),
          total: ["Total", ...numbers(t)],
        }
      : null,
    blocks: report.rows.map((r) => ({
      head: [
        { label: "Consignment / Order", lines: consCell(r) },
        { label: "Container", lines: containerCell(r) },
        { label: "Status", lines: statusCell(r) },
        { label: "ETA", lines: etaCell(r, report.reportDate) },
        {
          label: "Packages / Weight",
          lines: [
            { bold: true, t: plural(r.pkgs, "pkg", "pkgs") },
            { t: `${int(Math.round(r.kgs))} kg` },
          ],
        },
      ],
      parties: [
        partyBox("Shipper", r.shippers),
        partyBox("Consignee", r.consignees),
      ],
      facts: factList(r),
    })),
    totalLabel: `TOTAL · ${plural(t.orders, "ORDER", "ORDERS")}`,
    totalCells: [
      `${int(t.packages)} pkgs`,
      `${int(Math.round(t.weightKg))} kg`,
    ],
    footnote:
      "Each order is listed under its current status. Status date is when the item entered that status; ETA is the tracking ETA recorded for it (the RFD or Delivered date for those statuses). Packages and weight are the full order quantities. Party details show only what is recorded.",
    emptyText: "No orders match the selected statuses and date ranges.",
    subject: `${statusTitle(filter)} - ${fmtDay(report.reportDate)} (${plural(t.orders, "order", "orders")})`,
    fileName: `Status-Report-${report.reportDate}.pdf`,
  };
};

const collectionsSpec = (
  report,
  { warehouseLabel = "Dubai warehouse" } = {},
) => ({
  kind: "collections",
  title: "Daily Warehouse Delivery & Collection Report",
  subtitle: `Cargo released today · ${String(fmtDay(report.reportDate)).replace(/ /g, "-")} · 00:00–${new Date(report.generatedAt).toLocaleTimeString("en-GB", { hour: "2-digit", minute: "2-digit", hour12: false, timeZone: "Asia/Dubai" })} UAE time${report.tiles.carried ? ` · plus ${report.tiles.carried} earlier ${report.tiles.carried === 1 ? "order" : "orders"} with payment still due` : ""}`,
  generatedAt: report.generatedAt,
  warehouseLabel,
  tiles: [
    { label: "Orders released", value: int(report.tiles.orders) },
    { label: "Consignments", value: int(report.tiles.consignments) },
    { label: "Packages released", value: int(report.tiles.packages) },
    {
      label: "Weight released (KG)",
      value: int(Math.round(report.tiles.weightKg)),
    },
    {
      label: "Partially delivered",
      value: int(report.tiles.partial),
      warn: true,
    },
    {
      label: "Collected (AED)",
      value: money(report.tiles.collectedAed),
      warn: true,
    },
  ],
  columns: [
    { label: "Consignment / Order\nCreated Date", w: 90 },
    { label: "Container No.", w: 78 },
    { label: "Shipper /\nConsignee", w: 102 },
    { label: "Pkgs", align: "num", w: 38 },
    { label: "Kgs", align: "num", w: 44 },
    { label: "RFD Date /\nDays", w: 64 },
    { label: "Billable\nStorage Days", align: "center", w: 62 },
    { label: "Collection Date & Time /\nMethod & Status", w: 94 },
    { label: "Total\n(AED)", align: "num", w: 66 },
    { label: "Collected FCY /\nPayment Method", align: "num", w: 88 },
    { label: "Collected\n(AED)", align: "num", w: 58 },
  ],
  rows: report.rows.map((r) => [
    consCell(r),
    containerCell(r),
    party(r, "Shipper", "Consignee"),
    [{ t: int(r.pkgs) }],
    [{ t: int(Math.round(r.kgs)) }],
    rfdCell(r, true),
    storageCell(r),
    [
      { bold: true, t: fmtDay(r.releaseDate) },
      { cls: "small", t: `${r.releaseTime} · ${r.method}` },
      r.carried
        ? { cls: "red", t: "Carried over · Due" }
        : r.scope === "Partial"
          ? { cls: "late", t: "Partial" }
          : { cls: "free", t: "Full" },
    ],
    r.hasInvoice
      ? [
          {
            bold: true,
            t: `${money(r.invoicedAed)}${r.rateMissing ? " *" : ""}`,
          },
          {
            cls: r.balanceAed > 0 ? "late" : "free",
            t: `Due: ${money(r.balanceAed)}`,
          },
        ]
      : [{ t: "-" }],
    amountsCell(r.fcy, r.payMode),
    [
      {
        t: r.fcy.length
          ? `${money(r.amountAed)}${r.rateMissing ? " *" : ""}`
          : "-",
      },
    ],
  ]),
  totalLabel: `TOTAL · ${plural(report.tiles.orders, "ORDER", "ORDERS")}`,
  totalSpan: 3,
  totalCells: {
    3: int(report.tiles.packages),
    4: int(Math.round(report.tiles.weightKg)),
    8: money(report.rows.reduce((s, x) => s + (x.invoicedAed || 0), 0)),
    10: money(report.tiles.collectedAed),
  },
  box: {
    heading: "Payment collected today",
    lines: [
      ...report.totals.fcy.map((f) => [`FCY – ${f.currency}`, money(f.amount)]),
      ["Direct AED", money(report.totals.directAed)],
    ],
    grandLabel: "Total AED",
    grandValue: money(report.totals.totalAed),
  },
  footnote: `Collected amounts are the payments received to date on the listed orders. Orders released on earlier days that still have a balance due stay in this report (marked "Carried over") until they are paid. Rows are sorted by collection date and time, latest first (UAE time). Quantities reflect cargo actually collected on the collection date shown. First ${report.freeDays} calendar days free; RFD date is day 0. Storage days stop at release.${missingRateNote(report)}`,
  emptyText: "No cargo was released or collected today.",
  subject: `Daily Warehouse Delivery & Collection Report - ${fmtStamp(report.generatedAt).split(" · ")[0]} (${plural(report.tiles.orders, "order", "orders")}, AED ${money(report.tiles.collectedAed)})`,
  fileName: `Delivery-Collection-${report.reportDate}.pdf`,
});

const collectionsVariant = (report, o, v) => {
  const base = collectionsSpec(report, o);
  const day = fmtStamp(report.generatedAt).split(" · ")[0];
  const n = plural(report.tiles.orders, "order", "orders");
  return { ...base, ...v(base, day, n) };
};

export const collectedSpec = (report, o) =>
  collectionsVariant(report, o, (base, day, n) => ({
    kind: "collected",
    title: "Daily Warehouse Collection Report",
    subtitle: `Collections created today · ${String(fmtDay(report.reportDate)).replace(/ /g, "-")}`,
    emptyText: "No collection was created today.",
    subject: `Daily Warehouse Collection Report - ${day} (${n}, AED ${money(report.tiles.collectedAed)})`,
    fileName: `Daily-Collection-${report.reportDate}.pdf`,
  }));

export const dueSpec = (report, o) =>
  collectionsVariant(report, o, (base, day, n) => ({
    kind: "due",
    title: "Collection Report with Due Payments",
    subtitle: `Collected orders with a balance still to collect from the client · ${String(fmtDay(report.reportDate)).replace(/ /g, "-")}`,
    emptyText: "No collected order has a balance due.",
    subject: `Collection Report with Due Payments - ${day} (${n}, AED ${money(report.rows.reduce((s, x) => s + (x.balanceAed || 0), 0))} due)`,
    fileName: `Collection-Due-Payments-${report.reportDate}.pdf`,
  }));
