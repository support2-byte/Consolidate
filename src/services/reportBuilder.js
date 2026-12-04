// Pure logic: turns raw DB rows into the report model. No DB / no I/O here,
// so it can be unit-tested.

export const FREE_STORAGE_DAYS = 3;
export const REPORT_TZ = "Asia/Dubai";

const ymd = (v) => {
  if (!v) return null;
  const d = v instanceof Date ? v : new Date(v);
  if (isNaN(d.getTime())) return null;
  // YYYY-MM-DD in UAE time
  return new Intl.DateTimeFormat("en-CA", {
    timeZone: REPORT_TZ,
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
  }).format(d);
};

const dayNumber = (isoDate) => {
  const [y, m, d] = isoDate.split("-").map(Number);
  return Math.round(Date.UTC(y, m - 1, d) / 86400000);
};

const stripC = (v) =>
  String(v ?? "")
    .trim()
    .replace(/^c(?=\d)/i, "");
const consKey = (v) => stripC(v).toLowerCase();
// same name rule as the portal's payment status (receiver / sender match)
const normName = (v) =>
  String(v ?? "")
    .toLowerCase()
    .replace(/[.,]/g, " ")
    .replace(/\s+/g, " ")
    .trim()
    .replace(/^(mr|mrs|ms|miss|dr|eng|sir|madam)\b\s*/, "")
    .trim();

/**
 * An order can carry invoices of other customers (a transport company, the
 * other party ...). A release is about the receiver, so only the invoices of
 * the receiver (or the order's sender, as in the portal) count. If none of the
 * invoices carries those names the list is returned unchanged.
 * c: { receiver, sender }   invoice: { customer }
 */
export const partyInvoices = (list, c) => {
  const keys = new Set([normName(c.receiver), normName(c.sender)]);
  keys.delete("");
  if (!keys.size) return list;
  const mine = list.filter((i) => keys.has(normName(i.customer)));
  return mine.length ? mine : list;
};

const round2 = (n) => Number(Number(n || 0).toFixed(2));
const curOf = (inv) => String(inv.currency || "AED").toUpperCase();
const add = (map, key, n) => map.set(key, (map.get(key) || 0) + n);
const toList = (map) =>
  [...map.entries()]
    .sort(([a], [b]) => a.localeCompare(b))
    .map(([currency, amount]) => ({ currency, amount: round2(amount) }));

// split `total` across weights, whole numbers, last/biggest takes the remainder
const allocate = (total, weights) => {
  const sum = weights.reduce((a, b) => a + b, 0) || 1;
  const parts = weights.map((w) => Math.floor((total * w) / sum));
  let left = total - parts.reduce((a, b) => a + b, 0);
  let i = weights.indexOf(Math.max(...weights));
  while (left > 0) {
    parts[i % parts.length] += 1;
    left -= 1;
    i += 1;
  }
  return parts;
};

/**
 * Money summary of a list of invoices, same rules as the Finance page:
 *  - FCA      = invoice totals in the invoice's own currency (non-AED only)
 *  - balance  = unpaid part, in own currency (FCY) and converted to AED
 *  - AED      = amount * the invoice's exchange rate (AED invoices at 1)
 * An invoice with a foreign currency and no exchange rate is left out of the
 * AED figures and flagged (rateMissing).
 *
 * invoice: { currency, total, balance, rate, mode?, paidToday? }
 */
const summarise = (invoices) => {
  const fca = new Map(); // total, own currency, non-AED
  const fcyBalance = new Map(); // unpaid, own currency, non-AED
  let aedBalanceDirect = 0; // unpaid on AED invoices
  let totalAed = 0;
  let balanceAed = 0;
  let rateMissing = false;

  for (const inv of invoices) {
    const cur = curOf(inv);
    const total = Number(inv.total || 0);
    const bal = Math.max(0, Number(inv.balance || 0));
    if (cur === "AED") {
      aedBalanceDirect += bal;
    } else {
      add(fca, cur, total);
      if (bal > 0) add(fcyBalance, cur, bal);
    }
    const rate = cur === "AED" ? 1 : Number(inv.rate) || null;
    if (rate) {
      totalAed += total * rate;
      balanceAed += bal * rate;
    } else {
      rateMissing = true;
    }
  }

  return {
    fca: toList(fca),
    fcyBalance: toList(fcyBalance),
    aedBalanceDirect: round2(aedBalanceDirect),
    totalAed: round2(totalAed),
    balanceAed: round2(balanceAed),
    rateMissing,
  };
};

/**
 * items:    one per order item that is at RFD / Delivered with qty left
 *           { itemId, orderId, formNo, createdAt, senderName, receiverName,
 *             remaining, totalQty, weight, rfdTime }
 * assigns:  latest ASSIGN rows { detailId, consignmentNumber, containerNumber, assignedQty }
 * invoices: non-void { formKey, cons, currency, total, balance, rate }
 * now:      Date
 */
// Paid / Partially paid / Unpaid / No invoice, from the order's invoices
const payStatusOf = (invoices) => {
  const list = invoices.filter((i) => Number(i.total) > 0);
  if (!list.length) return "No invoice";
  const paid = list.filter((i) => Number(i.balance) <= 0).length;
  const part = list.some(
    (i) => Number(i.balance) > 0 && Number(i.balance) < Number(i.total),
  );
  if (paid === list.length) return "Paid";
  return paid > 0 || part ? "Partially paid" : "Unpaid";
};

export const buildRfdReport = ({
  items,
  assigns,
  invoices,
  now = new Date(),
}) => {
  const today = ymd(now);
  const todayNo = dayNumber(today);
  const windowDay = today;

  const assignsByItem = new Map();
  for (const a of assigns) {
    if (!assignsByItem.has(a.detailId)) assignsByItem.set(a.detailId, []);
    assignsByItem.get(a.detailId).push(a);
  }

  const rows = new Map(); // key = consKey|orderId

  for (const it of items) {
    const list = assignsByItem.get(it.itemId) || [];

    // group the item's containers by consignment
    const groups = new Map();
    if (!list.length) {
      groups.set("", { consignment: null, containers: new Set(), qty: 1 });
    }
    for (const a of list) {
      const k = consKey(a.consignmentNumber);
      if (!groups.has(k)) {
        groups.set(k, {
          consignment: a.consignmentNumber ? stripC(a.consignmentNumber) : null,
          containers: new Set(),
          qty: 0,
        });
      }
      const g = groups.get(k);
      if (a.containerNumber) g.containers.add(String(a.containerNumber).trim());
      g.qty += Number(a.assignedQty) || 0;
    }

    const glist = [...groups.values()];
    const shares = allocate(
      it.remaining,
      glist.map((g) => g.qty || 1),
    );
    const perUnit = it.totalQty > 0 ? it.weight / it.totalQty : it.weight;

    glist.forEach((g, i) => {
      if (!shares[i]) return;
      const key = `${consKey(g.consignment)}|${it.orderId}`;
      if (!rows.has(key)) {
        rows.set(key, {
          key,
          orderId: it.orderId,
          formNo: it.formNo,
          formKey: String(it.formNo ?? "")
            .trim()
            .toLowerCase()
            .replace(/[a-z]+$/, ""),
          orderCreated: ymd(it.createdAt),
          consignment: g.consignment,
          containers: new Set(),
          sender: it.senderName || "",
          consignees: new Set(),
          pkgs: 0,
          kgs: 0,
          rfdDates: [],
          invoices: [],
        });
      }
      const r = rows.get(key);
      g.containers.forEach((c) => r.containers.add(c));
      if (it.receiverName) r.consignees.add(it.receiverName);
      r.pkgs += shares[i];
      r.kgs += perUnit * shares[i];
      const d = ymd(it.rfdTime);
      if (d) r.rfdDates.push(d);
    });
  }

  // invoices -> rows. An invoice goes to the row of its own consignment when
  // the order is split over several consignments, otherwise to the order's
  // first row, so nothing is counted twice.
  const rowsByForm = new Map();
  for (const r of rows.values()) {
    if (!rowsByForm.has(r.formKey)) rowsByForm.set(r.formKey, []);
    rowsByForm.get(r.formKey).push(r);
  }
  for (const list of rowsByForm.values()) {
    list.sort((a, b) =>
      String(a.consignment).localeCompare(String(b.consignment)),
    );
  }
  for (const inv of invoices) {
    const list = rowsByForm.get(inv.formKey);
    if (!list) continue;
    const target =
      (inv.cons &&
        list.find((r) => consKey(r.consignment) === consKey(inv.cons))) ||
      list[0];
    target.invoices.push(inv);
  }

  let rateMissing = false;
  const out = [...rows.values()].map((r) => {
    // RFD: latest of the row's items (same rule as the order RFD in the portal)
    const rfd = r.rfdDates.length ? [...r.rfdDates].sort().pop() : null;
    const days = rfd ? Math.max(0, todayNo - dayNumber(rfd)) : null;
    const billable =
      days == null ? null : Math.max(0, days - FREE_STORAGE_DAYS);

    const s = summarise(r.invoices);
    if (s.rateMissing) rateMissing = true;

    return {
      orderId: r.orderId,
      formNo: r.formNo,
      consignment: r.consignment,
      orderCreated: r.orderCreated,
      containers: [...r.containers],
      sender: r.sender,
      consignee: [...r.consignees].join(", "),
      pkgs: r.pkgs,
      kgs: round2(r.kgs),
      rfdDate: rfd,
      days,
      billableDays: billable,
      fca: s.fca, // invoice total, invoice currency (foreign only)
      fcy: s.fcyBalance, // unpaid balance, invoice currency (foreign only)
      aedBalanceDirect: s.aedBalanceDirect, // unpaid on AED invoices
      invoicedAed: s.totalAed, // invoice total in AED
      balanceAed: s.balanceAed, // unpaid balance in AED
      hasInvoice: r.invoices.length > 0,
      payStatus: payStatusOf(r.invoices),
      rateMissing: s.rateMissing,
    };
  });

  out.sort(
    (a, b) =>
      (b.days ?? -1) - (a.days ?? -1) ||
      String(a.consignment).localeCompare(String(b.consignment)) ||
      String(a.formNo).localeCompare(String(b.formNo)),
  );

  const orderIds = new Set(out.map((r) => r.orderId));
  const consignments = new Set(
    out.map((r) => consKey(r.consignment)).filter(Boolean),
  );
  const billableOrders = new Set(
    out.filter((r) => (r.billableDays || 0) > 0).map((r) => r.orderId),
  );

  const fcyTotals = new Map();
  let aedBalances = 0;
  for (const r of out) {
    for (const f of r.fcy) add(fcyTotals, f.currency, f.amount);
    aedBalances += r.aedBalanceDirect;
  }

  return {
    generatedAt: now.toISOString(),
    reportDate: today,
    windowDate: windowDay,
    freeDays: FREE_STORAGE_DAYS,
    rows: out,
    tiles: {
      orders: orderIds.size,
      consignments: consignments.size,
      packages: out.reduce((s, r) => s + r.pkgs, 0),
      weightKg: round2(out.reduce((s, r) => s + r.kgs, 0)),
      billableOrders: billableOrders.size,
      outstandingAed: round2(out.reduce((s, r) => s + r.balanceAed, 0)),
      invoicedAed: round2(out.reduce((s, r) => s + r.invoicedAed, 0)),
    },
    totals: {
      fcy: toList(fcyTotals),
      aedBalances: round2(aedBalances),
      totalAed: round2(out.reduce((s, r) => s + r.balanceAed, 0)),
    },
    rateMissing,
  };
};

const timeOf = (v) =>
  new Intl.DateTimeFormat("en-US", {
    timeZone: REPORT_TZ,
    hour: "2-digit",
    minute: "2-digit",
    hour12: true,
  }).format(v instanceof Date ? v : new Date(v));

/**
 * collections: { collectionId, orderId, formNo, orderCreated, sender, receiver,
 *                method, scope, createdAt }
 * items:       { collectionId, itemId, qty, totalQty, weight, rfdTime }
 * assigns:     { detailId, consignmentNumber, containerNumber }
 * invoices:    every non-void invoice of the listed orders
 *              { formKey, currency, total, balance, rate, mode, paidToday }
 *              paidToday = the invoice's last payment is dated today
 */
export const buildCollectionsReport = ({
  collections,
  items,
  assigns,
  invoices,
  now = new Date(),
  view = "all",
}) => {
  const today = ymd(now);

  const assignsByItem = new Map();
  for (const a of assigns) {
    if (!assignsByItem.has(a.detailId)) assignsByItem.set(a.detailId, []);
    assignsByItem.get(a.detailId).push(a);
  }
  const itemsByCol = new Map();
  for (const it of items) {
    if (!itemsByCol.has(it.collectionId)) itemsByCol.set(it.collectionId, []);
    itemsByCol.get(it.collectionId).push(it);
  }

  // latest release first (date and time), oldest last
  const sorted = [...collections].sort(
    (a, b) => new Date(b.createdAt) - new Date(a.createdAt),
  );

  const invByForm = new Map();
  for (const inv of invoices) {
    if (!invByForm.has(inv.formKey)) invByForm.set(inv.formKey, []);
    invByForm.get(inv.formKey).push(inv);
  }
  // each invoice is shown once (on the first release it belongs to)
  const invoiceTaken = new Set();

  let rateMissing = false;
  // one row per collection AND consignment (an order in several
  // consignments is listed once per consignment)
  const entries = sorted.flatMap((c) => {
    const its = itemsByCol.get(c.collectionId) || [];
    const groups = new Map();
    const grp = (k, label) => {
      if (!groups.has(k)) {
        groups.set(k, {
          consignment: label,
          containers: new Set(),
          pkgs: 0,
          kgs: 0,
          rfdDates: [],
          invoices: [],
        });
      }
      return groups.get(k);
    };

    for (const it of its) {
      const perUnit = it.totalQty > 0 ? it.weight / it.totalQty : it.weight;
      const d = ymd(it.rfdTime);
      const list = assignsByItem.get(it.itemId) || [];
      // this item's consignments, with their assigned quantities as weights
      const parts = new Map();
      for (const a of list) {
        const k = consKey(a.consignmentNumber);
        if (!parts.has(k)) {
          parts.set(k, {
            label: a.consignmentNumber ? stripC(a.consignmentNumber) : null,
            containers: new Set(),
            w: 0,
          });
        }
        const p = parts.get(k);
        if (a.containerNumber)
          p.containers.add(String(a.containerNumber).trim());
        p.w += Number(a.assignedQty) || 0;
      }
      if (!parts.size)
        parts.set("", { label: null, containers: new Set(), w: 1 });
      const keys = [...parts.keys()];
      // a collection whose qty equals one consignment's assigned qty belongs
      // entirely to that consignment (e.g. 73 + 75 boxes in two containers);
      // otherwise split by the assigned quantities
      const exact = keys.findIndex((k) => parts.get(k).w === it.qty);
      const shares =
        exact >= 0 && keys.length > 1
          ? keys.map((_, n) => (n === exact ? it.qty : 0))
          : allocate(
              it.qty,
              keys.map((k) => parts.get(k).w || 1),
            );
      keys.forEach((k, n) => {
        if (!shares[n]) return;
        const p = parts.get(k);
        const g = grp(k, p.label);
        g.pkgs += shares[n];
        g.kgs += perUnit * shares[n];
        p.containers.forEach((x) => g.containers.add(x));
        if (d) g.rfdDates.push(d);
      });
    }

    const glist = [...groups.values()].sort((a, b) =>
      String(a.consignment).localeCompare(String(b.consignment)),
    );
    if (!glist.length) return [];

    return [{ c, glist }];
  });

  // invoices: each one goes to the row of its own consignment among all the
  // listed collections of the same order and receiver, otherwise to the
  // latest row, so nothing is counted twice
  const fkOf = (c) =>
    String(c.formNo ?? "")
      .trim()
      .toLowerCase()
      .replace(/[a-z]+$/, "");
  for (const entry of entries) {
    const { c } = entry;
    const fk = fkOf(c);
    const mine = partyInvoices(
      (invByForm.get(fk) || []).filter((i) => !invoiceTaken.has(i)),
      { receiver: c.receiver, sender: c.sender },
    );
    mine.forEach((i) => invoiceTaken.add(i));
    const pool = entries.filter(
      (x) =>
        fkOf(x.c) === fk && normName(x.c.receiver) === normName(c.receiver),
    );
    const poolGroups = pool.flatMap((x) => x.glist);
    for (const inv of mine) {
      const target =
        (inv.cons &&
          poolGroups.find(
            (g) => consKey(g.consignment) === consKey(inv.cons),
          )) ||
        poolGroups[0];
      target.invoices.push(inv);
    }
  }

  let rows = entries.flatMap(({ c, glist }) => {
    return glist.map((g) => {
      const rfd = g.rfdDates.length ? [...g.rfdDates].sort().pop() : null;
      const days = rfd
        ? Math.max(0, dayNumber(ymd(c.createdAt)) - dayNumber(rfd))
        : null;
      const billable =
        days == null ? null : Math.max(0, days - FREE_STORAGE_DAYS);

      const s = summarise(g.invoices);

      // payments received on these invoices (any date)
      const paidByCur = new Map();
      const modes = new Set();
      let paidAed = 0;
      let paidMissing = false;
      for (const inv of g.invoices) {
        const paid = Math.max(
          0,
          Number(inv.total || 0) - Number(inv.balance || 0),
        );
        if (!paid) continue;
        const cur = curOf(inv);
        add(paidByCur, cur, paid);
        if (inv.mode) modes.add(String(inv.mode).trim());
        const rate = cur === "AED" ? 1 : Number(inv.rate) || null;
        if (rate) paidAed += paid * rate;
        else paidMissing = true;
      }
      if (s.rateMissing || paidMissing) rateMissing = true;

      return {
        collectionId: c.collectionId,
        orderId: c.orderId,
        formNo: c.formNo,
        orderCreated: ymd(c.orderCreated),
        sender: c.sender || "",
        receiver: c.receiver || "",
        consignment: g.consignment,
        containers: [...g.containers],
        pkgs: g.pkgs,
        kgs: round2(g.kgs),
        rfdDate: rfd,
        days,
        billableDays: billable,
        carried: !!c.carried,
        collectedToday: ymd(c.createdAt) === today,
        releaseDate: ymd(c.createdAt),
        releaseTime: timeOf(c.createdAt),
        method: c.method || "-",
        scope: /partial/i.test(c.scope || "") ? "Partial" : "Full",
        fca: s.fca,
        fcy: toList(paidByCur),
        payMode: [...modes].join(", "),
        amountAed: round2(paidAed),
        invoicedAed: s.totalAed,
        balanceAed: s.balanceAed,
        hasInvoice: g.invoices.length > 0,
        rateMissing: s.rateMissing || paidMissing,
      };
    });
  });

  // split views: "collected" = collections created today, "due" = rows that
  // still have a balance to collect (today's and carried-over)
  if (view === "collected") rows = rows.filter((r) => r.collectedToday);
  else if (view === "due") rows = rows.filter((r) => r.balanceAed > 0);

  const fcyTotals = new Map();
  let directAed = 0;
  for (const r of rows) {
    for (const f of r.fcy) {
      if (f.currency === "AED") directAed += f.amount;
      else add(fcyTotals, f.currency, f.amount);
    }
  }
  const consSet = new Set(
    rows
      .flatMap((r) => (r.consignment ? r.consignment.split(", ") : []))
      .map(consKey),
  );

  return {
    generatedAt: now.toISOString(),
    reportDate: today,
    freeDays: FREE_STORAGE_DAYS,
    rows,
    tiles: {
      orders: new Set(rows.map((r) => r.orderId)).size,
      consignments: consSet.size,
      packages: rows.reduce((s, r) => s + r.pkgs, 0),
      weightKg: round2(rows.reduce((s, r) => s + r.kgs, 0)),
      partial: new Set(
        rows.filter((r) => r.scope === "Partial").map((r) => r.collectionId),
      ).size,
      carried: new Set(rows.filter((r) => r.carried).map((r) => r.orderId))
        .size,
      collectedAed: round2(rows.reduce((s, r) => s + r.amountAed, 0)),
      balanceAed: round2(rows.reduce((s, r) => s + r.balanceAed, 0)),
    },
    totals: {
      fcy: toList(fcyTotals),
      directAed: round2(directAed),
      totalAed: round2(rows.reduce((s, r) => s + r.amountAed, 0)),
    },
    rateMissing,
  };
};
