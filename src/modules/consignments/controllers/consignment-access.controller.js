import pool from "../../../db/pool.js";

export async function getEditAccessUsers(req, res) {
  try {
    const { rows } = await pool.query(
      `SELECT u.id, u.name, u.email
         FROM users u
         JOIN roles r ON r.id = u.role
        WHERE u.id <> $1
          AND u.active = true
          AND LOWER(r.name) NOT IN ('admin', 'super admin')
        ORDER BY u.name`,
      [req.user.id],
    );
    res.json({ data: rows });
  } catch (err) {
    console.error("Error fetching users for edit access:", err);
    res.status(500).json({ error: "Failed to fetch users" });
  }
}

export async function setConsignmentEditAccess(req, res) {
  try {
    const numericId = parseInt(req.params.id, 10);
    if (isNaN(numericId) || numericId <= 0) {
      return res.status(400).json({ error: "Invalid consignment ID." });
    }

    const { userId } = req.body;
    const grant = userId !== null && userId !== undefined && userId !== "";

    const { rows } = grant
      ? await pool.query(
          `UPDATE consignments
           SET edit_access_to = $1, edit_access_by = $2, edit_access_at = NOW()
           WHERE id = $3
           RETURNING id, edit_access_to, edit_access_by, edit_access_at`,
          [String(userId), String(req.user.id), numericId],
        )
      : await pool.query(
          `UPDATE consignments
           SET edit_access_to = NULL, edit_access_by = NULL, edit_access_at = NULL
           WHERE id = $1
           RETURNING id, edit_access_to, edit_access_by, edit_access_at`,
          [numericId],
        );

    if (rows.length === 0) {
      return res.status(404).json({ error: "Consignment not found" });
    }

    res.json({
      message: grant ? "Edit access granted" : "Edit access revoked",
      data: rows[0],
    });
  } catch (err) {
    console.error("Error updating edit access:", err);
    res.status(500).json({ error: "Failed to update edit access" });
  }
}

export async function setConsignmentEditAccessBulk(req, res) {
  try {
    const ids = (Array.isArray(req.body.ids) ? req.body.ids : [])
      .map((x) => parseInt(x, 10))
      .filter((x) => Number.isInteger(x) && x > 0);
    if (ids.length === 0) {
      return res.status(400).json({ error: "No consignments selected." });
    }
    const { userId } = req.body;
    const grant = userId !== null && userId !== undefined && userId !== "";

    const { rowCount } = grant
      ? await pool.query(
          `UPDATE consignments
           SET edit_access_to = $1, edit_access_by = $2, edit_access_at = NOW()
           WHERE id = ANY($3::int[])`,
          [String(userId), String(req.user.id), ids],
        )
      : await pool.query(
          `UPDATE consignments
           SET edit_access_to = NULL, edit_access_by = NULL, edit_access_at = NULL
           WHERE id = ANY($1::int[])`,
          [ids],
        );

    res.json({
      message: grant ? "Edit access granted" : "Edit access revoked",
      updated: rowCount,
    });
  } catch (err) {
    console.error("Error updating bulk edit access:", err);
    res.status(500).json({ error: "Failed to update edit access" });
  }
}
