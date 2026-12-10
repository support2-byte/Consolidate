import logger from "../../../lib/logger.js";
import pool from "../../../db/pool.js";

const PLACE_COLUMNS =
  "id, name, port, is_loading, is_destination, country, latitude, longitude, status";

export async function getPlaces(req, res) {
  try {
    const result = await pool.query(
      `SELECT ${PLACE_COLUMNS} FROM places ORDER BY id`,
    );
    if (result.rowCount === 0) {
      return res.status(404).json({
        success: false,
        message: "No Places Found!",
      });
    }
    return res.json({ success: true, places: result.rows });
  } catch (err) {
    logger.error("Error fetching places:", { error: err.message });
    return res
      .status(500)
      .json({ success: false, message: "Something went wrong!" });
  }
}

export async function createPlace(req, res) {
  try {
    const {
      name,
      port,
      is_loading,
      is_destination,
      country,
      latitude,
      longitude,
      status,
    } = req.body;
    if (!name || !country) {
      return res
        .status(400)
        .json({ success: false, message: "Name and country are required" });
    }
    const result = await pool.query(
      `INSERT INTO places (name, port, is_loading, is_destination, country, latitude, longitude, status)
       VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
       RETURNING ${PLACE_COLUMNS}`,
      [
        name,
        port?.trim() || null,
        is_loading,
        is_destination,
        country,
        latitude,
        longitude,
        typeof status === "boolean" ? status : true,
      ],
    );
    if (result.rowCount === 0) {
      return res.status(400).json({
        success: false,
        message: "Failed to create place!",
      });
    }
    return res.status(201).json({ success: true, place: result.rows[0] });
  } catch (err) {
    logger.error("Error creating place:", { error: err.message });
    return res
      .status(500)
      .json({ success: false, message: "Something went wrong!" });
  }
}

export async function updatePlace(req, res) {
  try {
    const { id } = req.params;
    const {
      name,
      port,
      is_loading,
      is_destination,
      country,
      latitude,
      longitude,
      status,
    } = req.body;
    if (!name || !country) {
      return res
        .status(400)
        .json({ success: false, message: "Name and country are required" });
    }
    const result = await pool.query(
      `UPDATE places
       SET name = $1, port = $2, is_loading = $3, is_destination = $4,
           country = $5, latitude = $6, longitude = $7,
           status = COALESCE($8, status)
       WHERE id = $9
       RETURNING ${PLACE_COLUMNS}`,
      [
        name,
        port?.trim() || null,
        is_loading,
        is_destination,
        country,
        latitude,
        longitude,
        typeof status === "boolean" ? status : null,
        id,
      ],
    );
    if (result.rowCount === 0) {
      return res
        .status(404)
        .json({ success: false, message: "Place Not Found!" });
    }
    return res.json({ success: true, place: result.rows[0] });
  } catch (err) {
    logger.error("Error updating place:", { error: err.message });
    return res
      .status(500)
      .json({ success: false, message: "Something went wrong!" });
  }
}

export async function deletePlace(req, res) {
  try {
    const { id } = req.params;
    const result = await pool.query("DELETE FROM places WHERE id = $1", [id]);
    if (result.rowCount === 0) {
      return res
        .status(404)
        .json({ success: false, message: "Place Not Found!" });
    }
    return res.json({ success: true, message: "Place deleted successfully" });
  } catch (err) {
    logger.error("Error deleting place:", { error: err.message });
    return res
      .status(500)
      .json({ success: false, message: "Something went wrong!" });
  }
}
