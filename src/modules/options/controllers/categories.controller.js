import logger from "../../../lib/logger.js";
import pool from "../../../db/pool.js";

export async function getCategories(req, res) {
  try {
    const { rows } = await pool.query("SELECT * FROM categories ORDER BY id");

    if (rows.length === 0) {
      return res.status(404).json({
        success: false,
        message: "No Categories found",
      });
    }
    return res.json({ success: true, categories: rows });
  } catch (err) {
    logger.error("Error fetching categories:", { error: err.message });
    return res
      .status(500)
      .json({ success: false, message: "Something went wrong!" });
  }
}

export async function createCategory(req, res) {
  try {
    const { name } = req.body;
    if (!name) {
      return res
        .status(400)
        .json({ success: false, message: "Name is required" });
    }
    const { rows } = await pool.query(
      "INSERT INTO categories (name) VALUES ($1) RETURNING *",
      [name],
    );

    if (rows.length === 0) {
      return res.status(400).json({
        success: false,
        message: "Failed to create new category",
      });
    }
    return res.status(201).json({ success: true, category: rows[0] });
  } catch (err) {
    logger.error("Error creating categories:", { error: err.message });
    return res
      .status(500)
      .json({ success: false, message: "Something went wrong!" });
  }
}

export async function updateCategory(req, res) {
  try {
    const { id } = req.params;
    const { name, status } = req.body;
    if (!name) {
      return res
        .status(400)
        .json({ success: false, message: "Category name is required" });
    }
    const { rows } = await pool.query(
      "UPDATE categories SET name = $1, status = $2 WHERE id = $3 RETURNING *",
      [name, status, id],
    );
    if (rows.length === 0) {
      return res
        .status(404)
        .json({ success: false, message: "Failed to create category" });
    }
    return res.json({
      success: true,
      message: "Category updated successfully",
      category: rows[0],
    });
  } catch (err) {
    logger.error("Error updating categories:", { error: err.message });
    return res
      .status(500)
      .json({ success: false, message: "Something went wrong!" });
  }
}

export async function deleteCategory(req, res) {
  try {
    const { id } = req.params;
    const { rowCount } = await pool.query(
      "DELETE FROM categories WHERE id = $1",
      [id],
    );
    if (rowCount === 0) {
      return res
        .status(404)
        .json({ success: false, message: "Could not delete category" });
    }
    return res.json({
      success: true,
      message: "Category deleted successfully",
    });
  } catch (err) {
    logger.error("Error deleting categories:", { error: err.message });
    return res
      .status(500)
      .json({ success: false, message: "Something went wrong!" });
  }
}

export async function getSubcategories(req, res) {
  try {
    const { category_id } = req.query;

    let data;
    if (category_id) {
      data = await pool.query(
        "SELECT * FROM subcategories WHERE category_id = $1 ORDER BY id",
        [category_id],
      );
    } else {
      data = await pool.query("SELECT * FROM subcategories ORDER BY id");
    }

    if (data.rows.length === 0) {
      return res.status(404).json({
        success: false,
        message: "No Sub-Categories found",
      });
    }
    return res.status(200).json({
      success: true,
      subCategories: data.rows,
    });
  } catch (err) {
    logger.error("Error fetching subCategories:", { error: err.message });
    return res
      .status(500)
      .json({ success: false, message: "Something went wrong!" });
  }
}

export async function createSubcategory(req, res) {
  try {
    const { name, category_id } = req.body;
    if (!name || !category_id) {
      return res
        .status(400)
        .json({ success: false, message: "Name and Category ID are required" });
    }
    const { rows } = await pool.query(
      "INSERT INTO subcategories (name, category_id) VALUES ($1, $2) RETURNING id, name, category_id",
      [name, category_id],
    );

    if (rows.length === 0) {
      return res
        .status(400)
        .json({ success: false, message: "Could not create sub-category" });
    }
    return res.status(201).json({ success: true, subcategory: rows[0] });
  } catch (err) {
    logger.error("Error creating subCategories:", { error: err.message });
    return res
      .status(500)
      .json({ success: false, message: "Something went wrong!" });
  }
}

export async function updateSubcategory(req, res) {
  try {
    const { id } = req.params;
    const { name, status, category_id } = req.body;
    if (!name || !category_id) {
      return res
        .status(400)
        .json({ success: false, message: "Name and Category ID are required" });
    }
    const { rows } = await pool.query(
      "UPDATE subcategories SET name = $1, category_id = $2, status = $3 WHERE id = $4 RETURNING *",
      [name, category_id, status, id],
    );
    if (rows.length === 0) {
      return res
        .status(404)
        .json({ success: false, message: "Subcategory not found" });
    }
    return res.json({ subcategory: rows[0] });
  } catch (err) {
    logger.error("Error updating subCategories:", { error: err.message });
    return res
      .status(500)
      .json({ success: false, message: "Something went wrong!" });
  }
}

export async function deleteSubcategory(req, res) {
  try {
    const { id } = req.params;
    const { rowCount } = await pool.query(
      "DELETE FROM subcategories WHERE id = $1",
      [id],
    );
    if (rowCount === 0) {
      return res
        .status(404)
        .json({ success: false, message: "Could not delete sub-category" });
    }
    return res.json({ message: "Subcategory deleted successfully" });
  } catch (err) {
    logger.error("Error delete subCategories:", { error: err.message });
    return res
      .status(500)
      .json({ success: false, message: "Something went wrong!" });
  }
}
