import logger from "../../../lib/logger.js";
import pool from "../../../db/pool.js";

export const getDrivers = async (req, res) => {
  try {
    const { rows } = await pool.query(`
      SELECT id, driver_id, name, phone_number, created_at, created_by
      FROM drivers
      ORDER BY created_at DESC
    `);

    if (rows.length === 0) {
      logger.warn("No Drivers Found");
      return res.status(404).json({
        success: false,
        message: "No drivers found",
      });
    }

    return res.status(200).json({
      success: true,
      rows,
    });
  } catch (error) {
    logger.error("Failed to get drivers", { error });
    return res.status(500).json({
      success: false,
      message: "Something went wrong",
    });
  }
};

export const createDriver = async (req, res) => {
  try {
    const { driver_id, name, phone_number } = req.body;
    const userEmail = req?.user?.email;

    if (!driver_id || !name || !phone_number) {
      return res.status(400).json({
        success: false,
        message: "driver_id, name and phone_number are required",
      });
    }

    const { rows } = await pool.query(
      `INSERT INTO drivers (driver_id, name, phone_number, created_by)
       VALUES ($1, $2, $3, $4)
       RETURNING *`,
      [driver_id, name, phone_number, userEmail],
    );

    return res.status(201).json({
      success: true,
      row: rows[0],
    });
  } catch (error) {
    logger.error("Failed to create driver", { error });
    return res.status(500).json({
      success: false,
      message: "Something went wrong",
    });
  }
};

export const updateDriver = async (req, res) => {
  try {
    const { id } = req.params;
    const { driver_id, name, phone_number } = req.body;

    const { rows } = await pool.query(
      `UPDATE drivers
       SET driver_id = $1, name = $2, phone_number = $3
       WHERE id = $4
       RETURNING *`,
      [driver_id, name, phone_number, id],
    );

    if (rows.length === 0) {
      return res.status(404).json({
        success: false,
        message: "Driver not found",
      });
    }

    return res.status(200).json({
      success: true,
      row: rows[0],
    });
  } catch (error) {
    logger.error("Failed to update driver", { error });
    return res.status(500).json({
      success: false,
      message: "Something went wrong",
    });
  }
};

export const deleteDriver = async (req, res) => {
  try {
    const { id } = req.params;

    const { rows } = await pool.query(
      `DELETE FROM drivers WHERE id = $1 RETURNING id`,
      [id],
    );

    if (rows.length === 0) {
      return res.status(404).json({
        success: false,
        message: "Driver not found",
      });
    }

    return res.status(200).json({
      success: true,
      message: "Driver deleted",
    });
  } catch (error) {
    logger.error("Failed to delete driver", { error });
    return res.status(500).json({
      success: false,
      message: "Something went wrong",
    });
  }
};

export const getDriverTrucks = async (req, res) => {
  try {
    const { rows } = await pool.query(`
      SELECT
        dt.id,
        dt.driver_id,
        dt.plate_no,
        dt.total_deliveries,
        d.name AS driver_name,
        d.driver_id AS driver_code
      FROM driver_tracks dt
      LEFT JOIN drivers d ON d.id = dt.driver_id
      ORDER BY dt.id DESC
    `);

    if (rows.length === 0) {
      logger.warn("No Driver Trucks Found");
      return res.status(404).json({
        success: false,
        message: "No driver trucks found",
      });
    }

    return res.status(200).json({
      success: true,
      rows,
    });
  } catch (error) {
    logger.error("Failed to get driver trucks", { error });
    return res.status(500).json({
      success: false,
      message: "Something went wrong",
    });
  }
};

export const createDriverTruck = async (req, res) => {
  try {
    const { driver_id, plate_no, total_deliveries } = req.body;
    const userEmail = req?.user?.email;

    if (!driver_id || !plate_no) {
      return res.status(400).json({
        success: false,
        message: "driver_id and plate_no are required",
      });
    }

    const { rows } = await pool.query(
      `INSERT INTO driver_tracks (driver_id, plate_no, total_deliveries, created_by)
       VALUES ($1, $2, $3, $4)
       RETURNING *`,
      [driver_id, plate_no, Number(total_deliveries) || 0, userEmail],
    );

    return res.status(201).json({
      success: true,
      row: rows[0],
    });
  } catch (error) {
    logger.error("Failed to create driver truck", { error });
    return res.status(500).json({
      success: false,
      message: "Something went wrong",
    });
  }
};

export const updateDriverTruck = async (req, res) => {
  try {
    const { id } = req.params;
    const { driver_id, plate_no, total_deliveries } = req.body;

    const { rows } = await pool.query(
      `UPDATE driver_tracks
       SET driver_id = $1, plate_no = $2, total_deliveries = $3
       WHERE id = $4
       RETURNING *`,
      [driver_id, plate_no, Number(total_deliveries) || 0, id],
    );

    if (rows.length === 0) {
      return res.status(404).json({
        success: false,
        message: "Driver truck not found",
      });
    }

    return res.status(200).json({
      success: true,
      row: rows[0],
    });
  } catch (error) {
    logger.error("Failed to update driver truck", { error });
    return res.status(500).json({
      success: false,
      message: "Something went wrong",
    });
  }
};

export const deleteDriverTruck = async (req, res) => {
  try {
    const { id } = req.params;

    const { rows } = await pool.query(
      `DELETE FROM driver_tracks WHERE id = $1 RETURNING id`,
      [id],
    );

    if (rows.length === 0) {
      return res.status(404).json({
        success: false,
        message: "Driver truck not found",
      });
    }

    return res.status(200).json({
      success: true,
      message: "Driver truck deleted",
    });
  } catch (error) {
    logger.error("Failed to delete driver truck", { error });
    return res.status(500).json({
      success: false,
      message: "Something went wrong",
    });
  }
};
