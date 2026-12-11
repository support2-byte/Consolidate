import { fmtDay, fmtStamp, int, money } from "./reportTemplate.js";

const karachiToday = () =>
  new Intl.DateTimeFormat("en-CA", { timeZone: "Asia/Karachi" }).format(
    new Date(),
  );

export const GAP_FILTERS = {
  all: () => true,
  neither: (r) => !r.invoiceCount && !r.billCount,
  noInvoice: (r) => !r.invoiceCount,
  noBill: (r) => !r.billCount,
  complete: (r) => r.invoiceCount > 0 && r.billCount > 0,
};

export const SYNC_FILTERS = {
  all: () => true,
  pending: (r) => r.syncState === "pending",
  partial: (r) => r.syncState === "partial",
  synced: (r) => r.syncState === "synced",
};

const GAP_LABELS = {
  all: "All",
  neither: "No invoice and no bill",
  noInvoice: "No invoice",
  noBill: "No bill",
  complete: "Invoice and bill present",
};

const SYNC_LABELS = {
  all: "All",
  pending: "Not synced",
  partial: "Partly synced",
  synced: "Fully synced",
};

const SYNC_TEXT = {
  pending: { t: "Not synced", cls: "red" },
  partial: { t: "Partly synced", cls: "late" },
  synced: { t: "Fully synced", cls: "free" },
};

const periodText = (f) => {
  const parts = [];
  if (f.from || f.to)
    parts.push(
      `Consignments created ${f.from ? fmtDay(f.from) : "start"} to ${f.to ? fmtDay(f.to) : "today"}`,
    );
  if (f.numberFrom || f.numberTo)
    parts.push(`Numbers ${f.numberFrom || "first"} to ${f.numberTo || "last"}`);
  return parts.join("  |  ");
};

const range = (a, b) =>
  !a ? "" : a === b ? fmtDay(a) : `${fmtDay(a)} to ${fmtDay(b)}`;

const describeSync = (r) =>
  r.syncState === "synced"
    ? "Invoices and bills found in Zoho."
    : r.syncState === "partial"
      ? r.invoiceCount
        ? "Invoices found. No bill in Zoho."
        : "Bills found. No invoice in Zoho."
      : "Nothing pulled from Zoho yet.";

const draftText = (n) => (n ? ` (${n} draft)` : "");

const syncLines = (count, drafts, first, last, by, at, empty) =>
  count
    ? [
        { t: range(first, last), bold: true },
        {
          t: `${count} document${count > 1 ? "s" : ""}${draftText(drafts)}`,
          cls: "small",
        },
        {
          t: `Synced by ${by || "system"}${at ? ` - ${fmtStamp(at)}` : ""}`,
          cls: "small",
        },
      ]
    : [{ t: empty, cls: "small" }];

const docLines = (count, drafts, total, noun) =>
  count
    ? [
        {
          t: `${count} ${noun}${count > 1 ? "s" : ""}${draftText(drafts)}`,
          cls: "free",
        },
        { t: `AED ${money(total)}`, cls: "small" },
      ]
    : [{ t: "Missing", cls: "red" }];

const containerLines = (list) =>
  list.length
    ? list.map((c) => ({
        t: `${c.containerNumber} - ${c.orders} order${c.orders === 1 ? "" : "s"}`,
      }))
    : [{ t: "No containers", cls: "small" }];

export const buildConsignmentReportSpec = ({
  tab,
  chip,
  report,
  generatedAt,
}) => {
  const isGaps = tab === "gaps";
  const filters = isGaps ? GAP_FILTERS : SYNC_FILTERS;
  const labels = isGaps ? GAP_LABELS : SYNC_LABELS;
  const key = Object.hasOwn(filters, chip) ? chip : "all";
  const rows = report.rows.filter(filters[key]);
  const s = report.summary;

  const base = {
    kicker: "FINANCE REPORT",
    generatedAt,
    subtitle: `${periodText(report.filters) || "All consignments"}  |  Filter: ${labels[key]}  |  ${int(rows.length)} of ${int(s.total)} consignments`,
    tiles: [
      { label: "Consignments", value: int(s.total) },
      { label: "Invoice and bill present", value: int(s.complete) },
      { label: "No invoice", value: int(s.noInvoice), warn: s.noInvoice > 0 },
      { label: "No vendor bill", value: int(s.noBill), warn: s.noBill > 0 },
      {
        label: "Neither invoice nor bill",
        value: int(s.neither),
        warn: s.neither > 0,
      },
      {
        label: "Not synced with Zoho",
        value: int(s.pending),
        warn: s.pending > 0,
      },
    ],
    emptyText: "No consignments match this filter.",
  };

  if (isGaps) {
    return {
      ...base,
      title: "Consignments without Invoices or Bills",
      fileName: `Billing-gaps-${karachiToday()}.pdf`,
      columns: [
        { label: "Consignment", w: 80 },
        { label: "Containers", w: 145 },
        { label: "Status", w: 90 },
        { label: "Created", w: 70 },
        { label: "Customer invoices", w: 135 },
        { label: "Vendor bills", w: 135 },
        { label: "Result", w: 130 },
      ],
      rows: rows.map((r) => [
        [{ t: r.consignmentNumber, cls: "cons" }],
        containerLines(r.containers),
        [{ t: r.status || "-" }],
        [{ t: fmtDay(r.createdDate) }],
        docLines(
          r.invoiceCount,
          r.invoiceDraftCount,
          r.invoiceTotalAed,
          "invoice",
        ),
        docLines(r.billCount, r.billDraftCount, r.billTotalAed, "bill"),
        [
          !r.invoiceCount && !r.billCount
            ? { t: "No invoice and no bill", cls: "red" }
            : !r.invoiceCount
              ? { t: "No invoice", cls: "late" }
              : !r.billCount
                ? { t: "No bill", cls: "late" }
                : { t: "Complete", cls: "free" },
        ],
      ]),
      footnote:
        "Amounts in AED. Draft documents are included; void documents are not counted. Invoices and bills are matched to a consignment by the consignment number on the Zoho document.",
    };
  }

  return {
    ...base,
    title: "Zoho Sync Status by Consignment",
    fileName: `Zoho-sync-status-${karachiToday()}.pdf`,
    columns: [
      { label: "Consignment", w: 90 },
      { label: "Containers", w: 145 },
      { label: "Sync status", w: 150 },
      { label: "Zoho invoices", w: 200 },
      { label: "Zoho bills", w: 200 },
    ],
    rows: rows.map((r) => [
      [
        { t: r.consignmentNumber, cls: "cons" },
        { t: r.status || "-", cls: "small" },
      ],
      containerLines(r.containers),
      [SYNC_TEXT[r.syncState], { t: describeSync(r), cls: "small" }],
      syncLines(
        r.invoiceCount,
        r.invoiceDraftCount,
        r.invoiceFirstDate,
        r.invoiceLastDate,
        r.invoiceSyncedBy,
        r.invoiceSyncedAt,
        r.syncState === "pending"
          ? "Not pulled yet"
          : "No invoice found in Zoho",
      ),
      syncLines(
        r.billCount,
        r.billDraftCount,
        r.billFirstDate,
        r.billLastDate,
        r.billSyncedBy,
        r.billSyncedAt,
        r.syncState === "pending" ? "Not pulled yet" : "No bill found in Zoho",
      ),
    ]),
    footnote:
      "Partly synced means only one of invoices or bills was found; the other may not be raised yet, or is not linked to the consignment number in Zoho. Not synced means nothing has been pulled yet. Draft documents are included; void documents are not counted.",
  };
};
