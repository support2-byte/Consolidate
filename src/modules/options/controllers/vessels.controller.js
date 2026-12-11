import logger from "../../../lib/logger.js";
import pool from "../../../db/pool.js";

const formatOptions = (rows, valueField = "id", labelField = "name") => {
  return rows.map((row) => ({
    value: row[valueField],
    label: row[labelField],
  }));
};

export async function getVessels(req, res) {
  try {
    const { rows } = await pool.query(
      "SELECT id, name, capacity, status FROM vessels ORDER BY id",
    );
    if (rows.length === 0) {
      return res.status(404).json({
        success: false,
        message: "No Vessel found",
      });
    }
    return res.json({ success: true, vessels: rows });
  } catch (err) {
    logger.error("Error fetching vessels:", { error: err.message });
    return res
      .status(500)
      .json({ success: false, message: "Something went wrong!" });
  }
}

export async function createVessel(req, res) {
  try {
    const { name, capacity, status } = req.body;
    if (!name || !capacity || !status) {
      return res
        .status(400)
        .json({ success: true, message: "Fileds are reqiured!" });
    }
    const { rows } = await pool.query(
      "INSERT INTO vessels (name, capacity, status) VALUES ($1, $2, $3) RETURNING *",
      [name, capacity, status],
    );
    return res.status(201).json({
      success: true,
      message: "Vessel added successfully",
      vessel: rows[0],
    });
  } catch (err) {
    logger.error("Error creating vessels:", { error: err.message });
    return res
      .status(500)
      .json({ success: false, message: "Something went wrong!" });
  }
}

export async function updateVessel(req, res) {
  try {
    const { id } = req.params;
    const { name, capacity, status } = req.body;
    if (!name || !capacity || !status) {
      return res.status(400).json({
        success: false,
        message: "Name, capacity, and status are required",
      });
    }
    const { rows } = await pool.query(
      "UPDATE vessels SET name = $1, capacity = $2, status = $3 WHERE id = $4 RETURNING *",
      [name, capacity, status, id],
    );
    if (rows.length === 0) {
      return res
        .status(404)
        .json({ success: false, message: "Vessel not found" });
    }
    return res.json({
      success: true,
      message: "Updated Vessel successfully",
      vessel: rows[0],
    });
  } catch (err) {
    logger.error("Error updating vessels:", { error: err.message });
    return res
      .status(500)
      .json({ success: false, message: "Something went wrong!" });
  }
}

export async function deleteVessel(req, res) {
  try {
    const { id } = req.params;
    const { rowCount } = await pool.query("DELETE FROM vessels WHERE id = $1", [
      id,
    ]);
    if (rowCount === 0) {
      return res
        .status(400)
        .json({ success: false, message: "Could not delete Vessel" });
    }
    return res.json({ success: true, message: "Vessel deleted successfully" });
  } catch (err) {
    logger.error("Error deleting vessels:", { error: err.message });
    return res
      .status(500)
      .json({ success: false, message: "Something went wrong!" });
  }
}

export async function getShippingLines(req, res) {
  try {
    const { rows } = await pool.query(
      "SELECT id, name FROM shipping_lines ORDER BY name ASC",
    );
    const options = formatOptions(rows, "id", "name");
    return res.json({ success: true, shippingLineOptions: options });
  } catch (err) {
    logger.error("Error fetching shipping lines:", { error: err.message });
    return res
      .status(500)
      .json({ success: false, message: "Something went wrong!" });
  }
}

export async function getCurrencies(req, res) {
  try {
    const { rows } = await pool.query(
      "SELECT code as value FROM currencies ORDER BY code ASC",
    );
    if (rows.length === 0) {
      return res.status(404).json({
        success: false,
        message: "No Currencies Found!",
      });
    }
    const options = formatOptions(rows, "value", "value");
    return res.json({ success: true, currencyOptions: options });
  } catch (err) {
    logger.error("Error fetching currencies:", { error: err.message });
    return res
      .status(500)
      .json({ success: false, message: "Something went wrong!" });
  }
}
