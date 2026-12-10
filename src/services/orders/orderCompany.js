import pool from "../../db/pool.js";
import { cache } from "../../lib/cache/index.js";

const toPayload = (row) =>
  row
    ? {
        id: row.id,
        company: row.company,
        logoUrl: row.logo_url,
        primaryColor: row.primary_color,
        secondaryColor: row.secondary_color,
        address: row.address,
        phone: row.phone,
        email: row.email,
      }
    : null;

const loadDefaultCompany = async () => {
  const { rows } = await pool.query(
    `SELECT * FROM public.companies
      WHERE status = true
      ORDER BY (company ILIKE '%royal gulf%') DESC, id
      LIMIT 1`,
  );
  return toPayload(rows[0]);
};

export const getDefaultCompany = () =>
  cache.wrap(
    "order-company:default",
    300,
    async () => (await loadDefaultCompany()) ?? null,
  );

const loadCompanyForOrder = async (orderId) => {
  if (orderId) {
    const { rows } = await pool.query(
      `SELECT c.*
         FROM public.booking_confirmations bc
         JOIN public.companies c ON c.id = bc.company_id
        WHERE bc.imported_order_id = $1
        ORDER BY bc.created_at DESC
        LIMIT 1`,
      [orderId],
    );
    if (rows.length) return toPayload(rows[0]);
  }
  return getDefaultCompany();
};

export const getCompanyForOrder = (orderId) =>
  orderId
    ? cache.wrap(
        `order-company:order:${orderId}`,
        120,
        async () => (await loadCompanyForOrder(orderId)) ?? null,
      )
    : getDefaultCompany();

export const getCompanyForItemRef = async (itemRef) => {
  const { rows } = await pool.query(
    `SELECT order_id FROM public.order_items WHERE item_ref = $1 LIMIT 1`,
    [itemRef],
  );
  return getCompanyForOrder(rows[0]?.order_id);
};
