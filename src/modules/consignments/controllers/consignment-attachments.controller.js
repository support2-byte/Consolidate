import { v2 as cloudinary } from "cloudinary";
import pool from "../../../db/pool.js";
import { withViewUrl } from "./consignment.shared.js";

export async function uploadConsignmentAttachments(req, res) {
  const files = req.files || [];
  try {
    const consignmentId = parseInt(req.params.id, 10);
    if (isNaN(consignmentId) || consignmentId <= 0) {
      return res.status(400).json({ error: "Invalid consignment ID." });
    }
    if (files.length === 0) {
      return res.status(400).json({ error: "No files uploaded." });
    }

    const exists = await pool.query(
      "SELECT 1 FROM consignments WHERE id = $1",
      [consignmentId],
    );
    if (exists.rowCount === 0) {
      throw new Error("Consignment not found");
    }

    const createdBy = String(req.user?.id ?? req.user?.email ?? "unknown");
    const params = [];
    const tuples = files.map((f, i) => {
      const isImage = f.mimetype.startsWith("image/");
      const o = i * 7;
      params.push(
        consignmentId,
        f.path,
        f.filename,
        isImage ? "image" : "raw",
        isImage ? "upload" : "authenticated",
        createdBy,
        f.originalname,
      );
      return `($${o + 1}, $${o + 2}, $${o + 3}, $${o + 4}, $${o + 5}, NOW(), $${o + 6}, $${o + 7})`;
    });

    const result = await pool.query(
      `INSERT INTO consignment_attachment
         (consignment_id, url, public_id, resource_type, delivery_type, created_at, created_by, original_name)
       VALUES ${tuples.join(",")}
       RETURNING *`,
      params,
    );

    res.status(201).json({
      message: "Files uploaded successfully",
      data: result.rows.map(withViewUrl),
    });
  } catch (err) {
    await Promise.all(
      files.map((f) =>
        cloudinary.uploader
          .destroy(f.filename, {
            resource_type: f.mimetype.startsWith("image/") ? "image" : "raw",
            type: f.mimetype.startsWith("image/") ? "upload" : "authenticated",
          })
          .catch(() => {}),
      ),
    );
    console.error("uploadConsignmentAttachments error:", err);
    res.status(500).json({ error: err.message || "Failed to upload files" });
  }
}

export async function deleteConsignmentAttachment(req, res) {
  try {
    const consignmentId = parseInt(req.params.id, 10);
    const attachmentId = parseInt(req.params.attachmentId, 10);
    if (!consignmentId || !attachmentId) {
      return res.status(400).json({ error: "Invalid ID." });
    }

    const { rows } = await pool.query(
      `SELECT * FROM consignment_attachment WHERE id = $1 AND consignment_id = $2`,
      [attachmentId, consignmentId],
    );
    if (rows.length === 0) {
      return res.status(404).json({ error: "Attachment not found" });
    }
    const att = rows[0];

    await cloudinary.uploader
      .destroy(att.public_id, {
        resource_type: att.resource_type,
        type: att.delivery_type,
      })
      .catch((e) => console.warn("Cloudinary delete failed:", e.message));

    await pool.query(`DELETE FROM consignment_attachment WHERE id = $1`, [
      attachmentId,
    ]);
    res.json({ message: "Attachment deleted" });
  } catch (err) {
    console.error("deleteConsignmentAttachment error:", err);
    res.status(500).json({ error: "Failed to delete attachment" });
  }
}
