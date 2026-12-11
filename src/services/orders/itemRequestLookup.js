import pool from "../../db/pool.js";
import { getCompanyForItemRef } from "./orderCompany.js";

export const createItemRequestLookup = ({
  label,
  requestTable,
  partyIdColumn,
  partyTable,
  partyAlias,
  partyColumns,
  mapParty,
}) => {
  const partyFields = partyColumns
    .map((c) => `${partyAlias}.${c}`)
    .join(",\n         ");
  return async (req, res) => {
    try {
      const { itemRef } = req.params;

      const { rows: existing } = await pool.query(
        `SELECT 1 FROM ${requestTable} WHERE shipment_ref = $1 LIMIT 1`,
        [itemRef],
      );

      if (existing.length) {
        return res.json({
          success: true,
          alreadySubmitted: true,
          company: await getCompanyForItemRef(itemRef),
        });
      }

      const { rows } = await pool.query(
        `SELECT
         oi.item_ref,
         oi.category,
         oi.subcategory,
         oi.total_number,
         oi.weight,
         oi.${partyIdColumn},
         ${partyFields}
       FROM order_items oi
       LEFT JOIN ${partyTable} ${partyAlias} ON ${partyAlias}.id = oi.${partyIdColumn}
       WHERE oi.item_ref = $1`,
        [itemRef],
      );

      if (!rows.length) {
        return res
          .status(404)
          .json({ success: false, message: "Item not found." });
      }

      const row = rows[0];

      return res.json({
        success: true,
        company: await getCompanyForItemRef(itemRef),
        item: {
          itemRef: row.item_ref,
          category: row.category,
          subcategory: row.subcategory,
          totalNumber: row.total_number,
          weight: row.weight !== null ? Number(row.weight) : null,
          ...mapParty(row),
        },
      });
    } catch (error) {
      console.error(`${label} error:`, error);
      return res
        .status(500)
        .json({ success: false, message: "Unable to load item details." });
    }
  };
};
