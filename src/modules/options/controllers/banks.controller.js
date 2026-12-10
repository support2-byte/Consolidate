import logger from "../../../lib/logger.js";
import pool from "../../../db/pool.js";

export async function getBanks(req, res) {
  try {
    const result = await pool.query("SELECT * FROM banks ORDER BY name ASC");
    if (result.rowCount === 0) {
      return res.status(404).json({
        success: false,
        message: "No Banks Found!",
      });
    }
    return res.json({ success: true, banks: result.rows });
  } catch (err) {
    logger.error("Error fetching banks:", { error: err.message });
    return res
      .status(500)
      .json({ success: false, message: "Something went wrong!" });
  }
}

export async function createBank(req, res) {
  try {
    const { name, account_number, swift_code, branch, address, currency } =
      req.body;
    const result = await pool.query(
      "INSERT INTO banks (name, account_number, swift_code, branch, address, currency) VALUES ($1, $2, $3, $4, $5, $6) RETURNING *",
      [name, account_number, swift_code, branch, address, currency || "USD"],
    );
    if (result.rowCount === 0) {
      return res.status(400).json({
        success: false,
        message: "Failed to create bank!",
      });
    }
    return res.status(201).json({ success: true, bank: result.rows[0] });
  } catch (err) {
    logger.error("Error creating bank:", { error: err.message });
    return res
      .status(500)
      .json({ success: false, message: "Something went wrong!" });
  }
}

export async function updateBank(req, res) {
  try {
    const { id } = req.params;
    const { name, account_number, swift_code, branch, address, currency } =
      req.body;
    const result = await pool.query(
      "UPDATE banks SET name = $1, account_number = $2, swift_code = $3, branch = $4, address = $5, currency = $6 WHERE id = $7 RETURNING *",
      [name, account_number, swift_code, branch, address, currency, id],
    );
    if (result.rowCount === 0) {
      return res
        .status(404)
        .json({ success: false, message: "Bank Not Found!" });
    }
    return res.json({ success: true, bank: result.rows[0] });
  } catch (err) {
    logger.error("Error updating bank:", { error: err.message });
    return res
      .status(500)
      .json({ success: false, message: "Something went wrong!" });
  }
}

export async function deleteBank(req, res) {
  try {
    const { id } = req.params;
    const result = await pool.query(
      "DELETE FROM banks WHERE id = $1 RETURNING *",
      [id],
    );
    if (result.rowCount === 0) {
      return res
        .status(404)
        .json({ success: false, message: "Bank Not Found!" });
    }
    return res.json({
      success: true,
      message: "Bank deleted successfully",
      bank: result.rows[0],
    });
  } catch (err) {
    logger.error("Error deleting bank:", { error: err.message });
    return res
      .status(500)
      .json({ success: false, message: "Something went wrong!" });
  }
}
