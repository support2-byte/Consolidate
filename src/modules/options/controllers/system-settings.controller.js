import logger from "../../../lib/logger.js";
import pool from "../../../db/pool.js";

export const getSystemSettings = async (req, res) => {
  const { category } = req.query;
  try {
    const result = category
      ? await pool.query(
          "SELECT * FROM system_settings WHERE category = $1 ORDER BY sort_order, id",
          [category],
        )
      : await pool.query(
          "SELECT * FROM system_settings ORDER BY category, sort_order, id",
        );

    return res.status(200).json({
      success: true,
      data: result.rows,
    });
  } catch (error) {
    logger.error("Failed to fetch system settings", { error });
    return res.status(500).json({
      success: false,
      message: "Something went wrong",
    });
  }
};

export const createSystemSetting = async (req, res) => {
  const {
    key,
    label,
    value = 0,
    unit,
    category = "rates",
    description,
    sort_order = 0,
  } = req.body;

  if (!key || !label) {
    return res.status(400).json({
      success: false,
      message: "key and label are required",
    });
  }

  if (isNaN(Number(value)) || Number(value) < 0) {
    return res.status(400).json({
      success: false,
      message: "value must be a non-negative number",
    });
  }

  try {
    const { rows } = await pool.query(
      `INSERT INTO system_settings (key, label, value, unit, category, description, sort_order)
       VALUES ($1, $2, $3, $4, $5, $6, $7)
       RETURNING *`,
      [key, label, value, unit, category, description, sort_order],
    );

    return res.status(201).json({
      success: true,
      message: "System setting created",
      data: rows[0],
    });
  } catch (error) {
    if (error.code === "23505") {
      return res.status(409).json({
        success: false,
        message: "A setting with this key already exists",
      });
    }
    logger.error("Failed to create system setting", { error });
    return res.status(500).json({
      success: false,
      message: "Something went wrong",
    });
  }
};

const ALLOWED_FIELDS = [
  "label",
  "value",
  "unit",
  "category",
  "description",
  "sort_order",
];

export const updateSystemSetting = async (req, res) => {
  const { settings } = req.body;
  const userId = req.user?.id;

  if (!Array.isArray(settings) || settings.length === 0) {
    return res.status(400).json({
      success: false,
      message: "settings array is required",
    });
  }

  for (const s of settings) {
    if (s.id === undefined) {
      return res.status(400).json({
        success: false,
        message: "Each setting must include an id",
      });
    }
    if (
      s.value !== undefined &&
      (isNaN(Number(s.value)) || Number(s.value) < 0)
    ) {
      return res.status(400).json({
        success: false,
        message: `Invalid value for setting id ${s.id}`,
      });
    }
    if (s.label !== undefined && !String(s.label).trim()) {
      return res.status(400).json({
        success: false,
        message: `Label cannot be empty for setting id ${s.id}`,
      });
    }
    if (s.category !== undefined && !String(s.category).trim()) {
      return res.status(400).json({
        success: false,
        message: `Category cannot be empty for setting id ${s.id}`,
      });
    }
  }

  const client = await pool.connect();
  try {
    await client.query("BEGIN");

    const updated = [];
    for (const s of settings) {
      const fields = Object.keys(s).filter(
        (k) => k !== "id" && ALLOWED_FIELDS.includes(k),
      );

      if (fields.length === 0) continue;

      const setClause = fields
        .map((field, idx) => `${field} = $${idx + 1}`)
        .join(", ");
      const values = fields.map((field) => s[field]);

      const { rows } = await client.query(
        `UPDATE system_settings
         SET ${setClause}, updated_at = now(), updated_by = $${fields.length + 1}
         WHERE id = $${fields.length + 2}
         RETURNING *`,
        [...values, userId, s.id],
      );
      if (rows[0]) updated.push(rows[0]);
    }

    await client.query("COMMIT");

    return res.status(200).json({
      success: true,
      message: "System settings updated",
      data: updated,
    });
  } catch (error) {
    await client.query("ROLLBACK");
    if (error.code === "23505") {
      return res.status(409).json({
        success: false,
        message: "A setting with this key already exists",
      });
    }
    logger.error("Failed to update system settings", { error });
    return res.status(500).json({
      success: false,
      message: "Something went wrong",
    });
  } finally {
    client.release();
  }
};

export const deleteSystemSetting = async (req, res) => {
  try {
    const { id } = req.params;

    const { rows } = await pool.query(
      "DELETE FROM system_settings WHERE id = $1 RETURNING id",
      [id],
    );

    if (rows.length === 0) {
      return res.status(404).json({
        success: false,
        message: "System setting not found",
      });
    }

    return res.status(200).json({
      success: true,
      message: "System setting deleted",
    });
  } catch (error) {
    logger.error("Failed to delete system setting", { error });
    return res.status(500).json({
      success: false,
      message: "Something went wrong",
    });
  }
};
