import logger from "../../../lib/logger.js";
import pool from "../../../db/pool.js";

export async function getPaymentTypes(req, res) {
  try {
    const paymentTypes = await pool.query(
      "SELECT * FROM payment_types ORDER BY id",
    );
    if (paymentTypes.rowCount === 0) {
      return res.status(404).json({
        success: false,
        message: "No Payment Types Found!",
      });
    }
    return res.json({ success: true, paymentTypes: paymentTypes.rows });
  } catch (err) {
    logger.error("Error fetching payment type:", { error: err.message });
    return res
      .status(500)
      .json({ success: false, message: "Something went wrong!" });
  }
}

export async function createPaymentType(req, res) {
  try {
    const { name, type, percent = 0, days = 0 } = req.body;
    if (!name || !type) {
      return res
        .status(400)
        .json({ success: false, message: "Name and type are required" });
    }
    const payment = await pool.query(
      "INSERT INTO payment_types (name, type, percent, days) VALUES ($1, $2, $3, $4) RETURNING id, name, type, percent, days",
      [name, type, percent, days],
    );

    if (payment.rows.length === 0) {
      return res.status(400).json({
        success: false,
        message: "Could not create a new payment type!",
      });
    }
    return res.status(201).json({
      success: true,
      message: "New Payment type create successfully!",
      paymentType: payment.rows[0],
    });
  } catch (err) {
    logger.error("Error creating payment type:", { error: err.message });
    return res
      .status(500)
      .json({ success: false, message: "Something went wrong!" });
  }
}

export async function updatePaymentType(req, res) {
  try {
    const { id } = req.params;
    const { name, type, percent = 0, days = 0 } = req.body;
    if (!name || !type) {
      return res
        .status(400)
        .json({ success: false, message: "Name and type are required" });
    }

    const payment = await pool.query(
      "UPDATE payment_types SET name = $1, type = $2, percent = $3, days = $4 WHERE id = $5 RETURNING id, name, type, percent, days",
      [name, type, percent, days, id],
    );
    if (payment.rows.length === 0) {
      return res
        .status(404)
        .json({ success: false, message: "Payment type not found" });
    }

    return res.json({
      success: true,
      message: "New Payment type create successfully!",
      paymentType: payment.rows[0],
    });
  } catch (err) {
    logger.error("Error updating payment type:", { error: err.message });
    return res
      .status(500)
      .json({ success: false, message: "Something went wrong!" });
  }
}

export async function deletePaymentType(req, res) {
  try {
    const { id } = req.params;
    const { rowCount } = await pool.query(
      "DELETE FROM payment_types WHERE id = $1",
      [id],
    );
    if (rowCount === 0) {
      return res
        .status(404)
        .json({ success: false, message: "Payment type not found" });
    }
    return res.json({
      success: true,
      message: "Payment type deleted successfully",
    });
  } catch (err) {
    logger.error("Error deleting payment type:", { error: err.message });
    return res
      .status(500)
      .json({ success: false, message: "Something went wrong!" });
  }
}
