import { fmtDay, int } from "./reportTemplate.js";

export const latin = (v) =>
  String(v ?? "")
    .replace(/[^ -ÿ]/g, "")
    .replace(/\s+/g, " ")
    .replace(/\s+,/g, ",")
    .replace(/,\s*,/g, ",")
    .replace(/^[\s,]+|[\s,]+$/g, "");

const karachiToday = () =>
  new Intl.DateTimeFormat("en-CA", { timeZone: "Asia/Karachi" }).format(
    new Date(),
  );

const daysFrom = (iso) =>
  Math.round(
    (Date.parse(`${iso}T00:00:00Z`) -
      Date.parse(`${karachiToday()}T00:00:00Z`)) /
      86400000,
  );

const etaNote = (eta) => {
  if (!eta) return null;
  const d = daysFrom(eta);
  if (d === 0) return { t: "Today", cls: "late" };
  if (d > 0) return { t: `in ${d} day${d > 1 ? "s" : ""}`, cls: "small" };
  return { t: `${-d} day${d < -1 ? "s" : ""} past`, cls: "red" };
};

export const readContainerFilters = (q = {}) => ({
  statuses: String(q.status ?? "")
    .split("|")
    .map((s) => s.trim())
    .filter(Boolean),
  pol: String(q.pol ?? "").trim(),
  pod: String(q.pod ?? "").trim(),
  assignedFrom: /^\d{4}-\d{2}-\d{2}$/.test(q.assignedFrom)
    ? q.assignedFrom
    : "",
  assignedTo: /^\d{4}-\d{2}-\d{2}$/.test(q.assignedTo) ? q.assignedTo : "",
  search: String(q.search ?? "")
    .trim()
    .toLowerCase(),
});

export const filterContainerRows = (rows, f) =>
  rows.filter((r) => {
    if (f.statuses.length && !f.statuses.includes(r.status)) return false;
    if (f.pol && !r.routes.some((x) => x.pol === f.pol)) return false;
    if (f.pod && !r.routes.some((x) => x.pod === f.pod)) return false;
    if (
      (f.assignedFrom || f.assignedTo) &&
      !r.assignedDates.some(
        (d) =>
          d &&
          (!f.assignedFrom || d >= f.assignedFrom) &&
          (!f.assignedTo || d <= f.assignedTo),
      )
    )
      return false;
    if (f.search && !r.containerNumber.toLowerCase().includes(f.search))
      return false;
    return true;
  });

export const buildContainerEtaSpec = ({
  rows,
  statusOrder,
  filters,
  generatedAt,
}) => {
  const counts = new Map();
  rows.forEach((r) => counts.set(r.status, (counts.get(r.status) || 0) + 1));
  const ordered = [
    ...statusOrder.filter((s) => counts.has(s)),
    ...[...counts.keys()].filter((s) => !statusOrder.includes(s)).sort(),
  ];
  const shown = ordered.slice(0, 4);
  const rest = ordered.slice(4).reduce((a, s) => a + counts.get(s), 0);
  const tiles = [
    { label: "Containers", value: int(rows.length) },
    ...shown.map((s) => ({ label: latin(s), value: int(counts.get(s)) })),
  ];
  if (rest) tiles.push({ label: "Other statuses", value: int(rest) });

  const parts = [
    filters.statuses.length ? `Status: ${filters.statuses.join(", ")}` : null,
    filters.pol ? `POL: ${latin(filters.pol)}` : null,
    filters.pod ? `POD: ${latin(filters.pod)}` : null,
    filters.assignedFrom || filters.assignedTo
      ? `Assigned ${filters.assignedFrom ? fmtDay(filters.assignedFrom) : "start"} to ${filters.assignedTo ? fmtDay(filters.assignedTo) : "end"}`
      : null,
    filters.search ? `Container: ${filters.search.toUpperCase()}` : null,
  ].filter(Boolean);

  const totalOrders = rows.reduce((a, r) => a + r.orders, 0);
  const totalBoxes = rows.reduce((a, r) => a + r.boxes, 0);

  return {
    title: "Container ETA Report",
    kicker: "CONTAINER REPORT",
    subtitle: `${parts.length ? parts.join("  |  ") : "All containers with active assignments"}  |  ${int(rows.length)} container${rows.length === 1 ? "" : "s"}`,
    generatedAt,
    fileName: `Container-ETA-report-${karachiToday()}.pdf`,
    tiles,
    columns: [
      { label: "Container", w: 120 },
      { label: "Status", w: 105 },
      { label: "ETA", w: 100 },
      { label: "Route, boxes and consignment", w: 325 },
      { label: "Orders", w: 55, align: "num" },
      { label: "Boxes", w: 80, align: "num" },
    ],
    rows: rows.map((r) => [
      [
        { t: r.containerNumber, cls: "cons" },
        ...(r.size || r.type
          ? [{ t: [r.size, r.type].filter(Boolean).join(" - "), cls: "small" }]
          : []),
      ],
      [{ t: latin(r.status), bold: true }],
      [
        { t: r.eta ? fmtDay(r.eta) : "No ETA", bold: !!r.eta },
        ...(etaNote(r.eta) ? [etaNote(r.eta)] : []),
      ],
      r.routes.map((x) => ({
        t: `${latin(x.pol)} to ${latin(x.pod)} (${int(x.boxes)} box${x.boxes === 1 ? "" : "es"})${x.consignment ? `  |  Consignment ${x.consignment}` : ""}`,
      })),
      [{ t: int(r.orders) }],
      [{ t: int(r.boxes), bold: true }],
    ]),
    totalLabel: "Total",
    totalCells: [null, null, null, null, int(totalOrders), int(totalBoxes)],
    emptyText: "No containers match the selected filters.",
    footnote:
      "Only containers with boxes currently assigned are listed. Each route shows its boxes and the consignment they belong to.",
  };
};
