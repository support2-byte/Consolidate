import pool from "../../db/pool.js";
import { createItemRequestLookup } from "../../services/orders/itemRequestLookup.js";

export const getItemForStoragePurchase = createItemRequestLookup({
  label: "getItemForStoragePurchase",
  requestTable: "storage_purchase",
  partyIdColumn: "receiver_id",
  partyTable: "receivers",
  partyAlias: "r",
  partyColumns: ["receiver_ref", "receiver_name"],
  mapParty: (row) => ({
    receiverRef: row.receiver_ref,
    receiverName: row.receiver_name,
  }),
});

export const createStoragePurchase = async (req, res) => {
  try {
    const {
      customerRef,
      shipmentRef,
      storage,
      sizeKey,
      category,
      subcategory,
      requiredFrom,
      durationDays,
      notes,
      amount,
    } = req.body;

    if (
      !customerRef ||
      !shipmentRef ||
      storage === undefined ||
      storage === null ||
      !sizeKey ||
      !category ||
      !subcategory ||
      !requiredFrom ||
      durationDays === undefined ||
      durationDays === null ||
      amount === undefined ||
      amount === null
    ) {
      return res
        .status(400)
        .json({ success: false, message: "Missing required fields." });
    }

    if (
      !Number.isInteger(durationDays) ||
      durationDays <= 0 ||
      durationDays > 30
    ) {
      return res.status(400).json({
        success: false,
        message: "Duration must be a whole number of days between 1 and 30.",
      });
    }

    if (Number.isNaN(Date.parse(requiredFrom))) {
      return res
        .status(400)
        .json({ success: false, message: "Required from date is invalid." });
    }

    const { rows: itemRows } = await pool.query(
      `SELECT total_number FROM order_items WHERE item_ref = $1`,
      [shipmentRef],
    );

    if (!itemRows.length) {
      return res
        .status(404)
        .json({ success: false, message: "Shipment item not found." });
    }

    const totalNumber = itemRows[0].total_number;
    if (totalNumber !== null && storage > totalNumber) {
      return res.status(400).json({
        success: false,
        message: `Quantity to store (${storage}) can't exceed the item total (${totalNumber}).`,
      });
    }

    const sizeVale = sizeKey.split("_")[0];
    const sizeUnit = sizeKey.split("_")[1];

    const { rows } = await pool.query(
      `INSERT INTO storage_purchase
         (customer_ref, shipment_ref, storage, size_value, size_unit, category,
          subcategory, required_from, duration_days, notes, amount)
       VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
       RETURNING id, status, created_at`,
      [
        customerRef,
        shipmentRef,
        storage,
        sizeVale,
        sizeUnit || null,
        category,
        subcategory,
        requiredFrom,
        durationDays,
        notes || null,
        amount,
      ],
    );

    return res.json({ success: true, storagePurchase: rows[0] });
  } catch (error) {
    console.error("createStoragePurchase error:", error);
    return res
      .status(500)
      .json({ success: false, message: "Unable to submit storage purchase." });
  }
};
