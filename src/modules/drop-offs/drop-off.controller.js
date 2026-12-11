import pool from "../../db/pool.js";
import { createItemRequestLookup } from "../../services/orders/itemRequestLookup.js";

export const getItemForDropOffRequest = createItemRequestLookup({
  label: "getItemForDropOffRequest",
  requestTable: "drop_off_requests",
  partyIdColumn: "sender_id",
  partyTable: "senders",
  partyAlias: "s",
  partyColumns: [
    "sender_ref",
    "sender_name",
    "sender_contact",
    "sender_address",
  ],
  mapParty: (row) => ({
    senderRef: row.sender_ref,
    senderName: row.sender_name,
    senderContact: row.sender_contact,
    senderAddress: row.sender_address,
  }),
});

export const createDropOffRequest = async (req, res) => {
  try {
    const {
      customerRef,
      customerName,
      shipmentRef,
      pickupAddress,
      contactNumber,
      pickupAmount,
      pickupDate,
      zone,
    } = req.body;

    if (
      !customerRef ||
      !customerName ||
      !shipmentRef ||
      !pickupAddress ||
      !contactNumber ||
      !pickupDate ||
      pickupAmount === undefined ||
      pickupAmount === null ||
      !zone
    ) {
      return res
        .status(400)
        .json({ success: false, message: "Missing required fields." });
    }

    await pool.query(
      `INSERT INTO drop_off_requests
        (customer_ref, shipment_ref, pickup_address, customer_name, contact_number, pickup_amount, pickup_date, zone, created_at)
       VALUES ($1, $2, $3, $4, $5, $6, $7, $8, now())
       RETURNING id, status, created_at`,
      [
        customerRef,
        shipmentRef,
        pickupAddress,
        customerName,
        contactNumber,
        pickupAmount,
        pickupDate,
        zone,
      ],
    );

    return res.json({
      success: true,
      message: "Drop-off request submitted successfully.",
    });
  } catch (error) {
    console.error("createDropOffRequest error:", error);
    return res
      .status(500)
      .json({ success: false, message: "Unable to submit drop-off request." });
  }
};
