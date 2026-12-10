import logger from "../../../lib/logger.js";
import pool from "../../../db/pool.js";

export const addNewStatus = async (req, res) => {
  try {
    const {
      order_status,
      container_status,
      consignment_status,
      days_offset,
      grace_days,
      sorting_number,
    } = req.body;

    const newStatus = await pool.query(
      `INSERT INTO statuses (order_status, container_status, consignment_status, days_offset, grace_days, sorting_number, status)
   VALUES ($1, $2, $3, $4, $5, $6, true)
   RETURNING *`,
      [
        order_status || null,
        container_status || null,
        consignment_status || null,
        days_offset ?? 0,
        grace_days ?? 0,
        sorting_number ?? 0,
      ],
    );

    return res.status(201).json({
      success: true,
      message: "Status added!",
      status: newStatus.rows[0],
    });
  } catch (err) {
    logger.error("Error creating status for statuses:", { error: err.message });
    return res
      .status(500)
      .json({ success: false, message: "Something went wrong!" });
  }
};

export const getAllStatus = async (req, res) => {
  try {
    const statuses = await pool.query(
      `SELECT * FROM statuses ORDER BY sorting_number ASC`,
    );
    if (statuses.rowCount === 0) {
      return res
        .status(404)
        .json({ success: false, message: "No statuses found!" });
    }
    return res.status(200).json({ success: true, statuses: statuses.rows });
  } catch (err) {
    logger.error("Error fetching statuses:", { error: err.message });
    return res
      .status(500)
      .json({ success: false, message: "Something went wrong!" });
  }
};

export const updateStatus = async (req, res) => {
  try {
    const { id } = req.params;
    const {
      order_status,
      container_status,
      consignment_status,
      days_offset,
      grace_days,
      status,
      sorting_number,
    } = req.body;

    const updatedStatus = await pool.query(
      `UPDATE statuses
   SET
     order_status = COALESCE($1, order_status),
     container_status = COALESCE($2, container_status),
     consignment_status = COALESCE($3, consignment_status),
     days_offset = COALESCE($4, days_offset),
     status = COALESCE($5, status),
     sorting_number = COALESCE($6, sorting_number),
     grace_days = COALESCE($7, grace_days)
   WHERE id = $8
   RETURNING *`,
      [
        order_status,
        container_status,
        consignment_status,
        days_offset,
        status,
        sorting_number,
        grace_days,
        id,
      ],
    );

    if (updatedStatus.rowCount === 0) {
      return res
        .status(404)
        .json({ success: false, message: "Status not found!" });
    }

    return res.status(200).json({
      success: true,
      message: "Status updated!",
      status: updatedStatus.rows[0],
    });
  } catch (err) {
    logger.error("Error updating status for statuses:", { error: err.message });
    return res
      .status(500)
      .json({ success: false, message: "Something went wrong!" });
  }
};

export const toggleSendEmail = async (req, res) => {
  try {
    const { id } = req.params;
    const { send_email } = req.body;

    const updatedStatus = await pool.query(
      `UPDATE statuses SET send_email = $1
       WHERE id = $2
       RETURNING *`,
      [send_email, id],
    );

    if (updatedStatus.rowCount === 0) {
      return res
        .status(404)
        .json({ success: false, message: "Send Email not found!" });
    }

    return res.status(200).json({
      success: true,
      message: send_email
        ? "Email notification enabled!"
        : "Email notification disabled!",
      status: updatedStatus.rows[0],
    });
  } catch (err) {
    logger.error("Error updating send email for statuses:", {
      error: err.message,
    });
    return res
      .status(500)
      .json({ success: false, message: "Something went wrong!" });
  }
};

export const deleteStatus = async (req, res) => {
  try {
    const { id } = req.params;

    const deleted = await pool.query(
      `DELETE FROM statuses WHERE id = $1 RETURNING *`,
      [id],
    );

    if (deleted.rowCount === 0) {
      return res
        .status(404)
        .json({ success: false, message: "Status not found!" });
    }

    return res.status(200).json({ success: true, message: "Status deleted!" });
  } catch (err) {
    logger.error("Error deleting status from statuses:", {
      error: err.message,
    });
    return res
      .status(500)
      .json({ success: false, message: "Something went wrong!" });
  }
};
