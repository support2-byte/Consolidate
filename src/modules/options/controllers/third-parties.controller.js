import logger from "../../../lib/logger.js";
import pool from "../../../db/pool.js";

export async function getThirdParties(req, res) {
  try {
    const result = await pool.query(
      `SELECT id, company_name, contact_name, contact_email, contact_phone, address, type, is_active FROM third_parties ORDER BY company_name ASC`,
    );
    if (result.rowCount === 0) {
      return res.status(404).json({
        success: false,
        message: "No Third Parties Found!",
      });
    }
    return res.json({ success: true, third_parties: result.rows });
  } catch (err) {
    logger.error("Error fetching third parties:", { error: err.message });
    return res
      .status(500)
      .json({ success: false, message: "Something went wrong!" });
  }
}

export async function createThirdParty(req, res) {
  try {
    const {
      company_name,
      contact_name,
      contact_email,
      contact_phone,
      address,
      type,
    } = req.body;
    const result = await pool.query(
      "INSERT INTO third_parties (company_name, contact_name, contact_email, contact_phone, address, type) VALUES ($1, $2, $3, $4, $5, $6) RETURNING *",
      [company_name, contact_name, contact_email, contact_phone, address, type],
    );
    if (result.rowCount === 0) {
      return res.status(400).json({
        success: false,
        message: "Failed to create third party!",
      });
    }
    return res.status(201).json({ success: true, third_party: result.rows[0] });
  } catch (err) {
    logger.error("Error creating third party:", { error: err.message });
    return res
      .status(500)
      .json({ success: false, message: "Something went wrong!" });
  }
}

export async function updateThirdParty(req, res) {
  try {
    const { id } = req.params;
    const {
      company_name,
      contact_name,
      contact_email,
      contact_phone,
      address,
      type,
    } = req.body;
    const result = await pool.query(
      "UPDATE third_parties SET company_name = $1, contact_name = $2, contact_email = $3, contact_phone = $4, address = $5, type = $6 WHERE id = $7 RETURNING *",
      [
        company_name,
        contact_name,
        contact_email,
        contact_phone,
        address,
        type,
        id,
      ],
    );
    if (result.rowCount === 0) {
      return res
        .status(404)
        .json({ success: false, message: "Third Party Not Found!" });
    }
    return res.json({ success: true, third_party: result.rows[0] });
  } catch (err) {
    logger.error("Error updating third party:", { error: err.message });
    return res
      .status(500)
      .json({ success: false, message: "Something went wrong!" });
  }
}

export async function setThirdPartyStatus(req, res) {
  try {
    const { id } = req.params;
    const { is_active } = req.body;

    if (typeof is_active !== "boolean") {
      return res
        .status(400)
        .json({ success: false, message: "is_active must be true or false" });
    }

    const result = await pool.query(
      "UPDATE third_parties SET is_active = $1 WHERE id = $2 RETURNING *",
      [is_active, id],
    );
    if (result.rowCount === 0) {
      return res
        .status(404)
        .json({ success: false, message: "Third Party Not Found!" });
    }
    return res.json({
      success: true,
      message: is_active
        ? "Third party activated successfully"
        : "Third party deactivated successfully",
      third_party: result.rows[0],
    });
  } catch (err) {
    logger.error("Error updating third party status:", { error: err.message });
    return res
      .status(500)
      .json({ success: false, message: "Something went wrong!" });
  }
}
