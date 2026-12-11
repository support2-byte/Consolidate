import pool from "../../db/pool.js";
import { createItemRequestLookup } from "../../services/orders/itemRequestLookup.js";

export const getItemForDeliveryRequest = createItemRequestLookup({
  label: "getItemForDeliveryRequest",
  requestTable: "delivery_requests",
  partyIdColumn: "receiver_id",
  partyTable: "receivers",
  partyAlias: "r",
  partyColumns: ["receiver_ref", "receiver_name", "receiver_contact"],
  mapParty: (row) => ({
    receiverRef: row.receiver_ref,
    receiverName: row.receiver_name,
    receiverContact: row.receiver_contact,
  }),
});

export const createDeliveryRequest = async (req, res) => {
  try {
    const {
      customerId,
      recevierName,
      deliveryContact,
      deliveryAddress,
      deliveryOptions,
      deliveryAmount,
      shipmentRef,
    } = req.body;

    if (
      !customerId ||
      !recevierName ||
      !deliveryContact ||
      !deliveryAddress ||
      !deliveryOptions ||
      deliveryAmount === undefined ||
      deliveryAmount === null ||
      !shipmentRef
    ) {
      return res
        .status(400)
        .json({ success: false, message: "Missing required fields." });
    }

    const { rows } = await pool.query(
      `INSERT INTO delivery_requests
         (customer_ref, recevier_name, delivery_contact_number, delivery_address,
          delivery_options, delivery_amount, shipment_ref)
       VALUES ($1, $2, $3, $4, $5, $6, $7)
       RETURNING id, status, created_at`,
      [
        customerId,
        recevierName,
        deliveryContact,
        deliveryAddress,
        JSON.stringify(deliveryOptions),
        deliveryAmount,
        shipmentRef,
      ],
    );

    return res.json({ success: true, deliveryRequest: rows[0] });
  } catch (error) {
    console.error("createDeliveryRequest error:", error);
    return res
      .status(500)
      .json({ success: false, message: "Unable to submit delivery request." });
  }
};
