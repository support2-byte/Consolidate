import { logErrorAndNotify } from "../../../services/email/errorMail.js";
import logger from "../../../lib/logger.js";
import pool from "../../../db/pool.js";
import { sendBugReportEmail } from "../../../services/email/sendBugReportEmail.js";

export const createBugReport = async (req, res) => {
  const { title, description } = req.body;

  if (!title?.trim() || !description?.trim()) {
    logger.warn("Bug report validation failed", {
      reason: "Missing title or description",
    });

    return res
      .status(400)
      .json({ message: "Title and description are required." });
  }

  if (title.trim().length > 80) {
    logger.warn("Bug report validation failed", {
      reason: "Title exceeds maximum length",
    });

    return res
      .status(400)
      .json({ message: "Title must be 80 characters or fewer." });
  }

  if (description.trim().length > 1000) {
    logger.warn("Bug report validation failed", {
      reason: "Description exceeds maximum length",
    });

    return res
      .status(400)
      .json({ message: "Description must be 1000 characters or fewer." });
  }

  try {
    const reportQuery = `
      INSERT INTO bug_reports (title, description, created_at) 
      VALUES ($1, $2, NOW()) 
      RETURNING id, title, description, is_fixed AS "isFixed", created_at AS "createdAt"
    `;

    const { rows } = await pool.query(reportQuery, [
      title.trim(),
      description.trim(),
    ]);

    const newReport = rows[0];

    logger.info("Bug report created", {
      reportId: newReport.id,
    });

    let attachments = [];

    if (req.files?.length) {
      const attachmentInserts = req.files.map((file) =>
        pool.query(
          `INSERT INTO bug_report_attachments (report_id, image_url, created_at) VALUES ($1, $2, NOW()) RETURNING image_url`,
          [newReport.id, file.path],
        ),
      );

      const results = await Promise.all(attachmentInserts);
      attachments = results.map((r) => r.rows[0].image_url);

      logger.info("Bug report attachments uploaded", {
        reportId: newReport.id,
        count: attachments.length,
      });
    }

    try {
      await sendBugReportEmail({
        title: newReport.title,
        description: newReport.description,
        submittedAt: newReport.createdAt,
        attachments,
      });

      logger.info("Bug report notification email sent", {
        reportId: newReport.id,
      });
    } catch (emailErr) {
      logger.error("Failed to send bug report notification email", {
        reportId: newReport.id,
        error: emailErr.message,
      });
    }

    return res.status(201).json({
      message: "Bug report submitted successfully.",
      report: { ...newReport, attachments },
    });
  } catch (err) {
    logger.error("Failed to create bug report", {
      error: err.message,
    });

    return res
      .status(500)
      .json({ message: "Failed to save the report. Please try again." });
  }
};

export const getBugReports = async (req, res) => {
  try {
    const query = `
      SELECT 
        br.id,
        br.title,
        br.description,
        br.is_fixed AS "isFixed",
        br.created_at AS "createdAt",
        COALESCE(
          JSON_AGG(bra.image_url) FILTER (WHERE bra.image_url IS NOT NULL),
          '[]'
        ) AS attachments
      FROM bug_reports br
      LEFT JOIN bug_report_attachments bra ON bra.report_id = br.id
      GROUP BY br.id
      ORDER BY br.created_at DESC
    `;

    const { rows } = await pool.query(query);

    logger.info("Bug reports fetched", {
      count: rows.length,
    });

    return res.status(200).json({ reports: rows });
  } catch (err) {
    await logErrorAndNotify("getBugReports", err, req);
    logger.error("Error fetching bug reports:", {
      error: err.message,
    });
    return res
      .status(500)
      .json({ success: false, message: "Something went wrong!" });
  }
};

export const updateBugReport = async (req, res) => {
  const { id } = req.params;
  const { title, description, isFixed } = req.body;

  try {
    const { rows } = await pool.query(
      `UPDATE bug_reports 
       SET 
         title = COALESCE($1, title), 
         description = COALESCE($2, description), 
         is_fixed = COALESCE($3, is_fixed)
       WHERE id = $4 
       RETURNING id, title, description, is_fixed AS "isFixed", created_at AS "createdAt"`,
      [title?.trim() || null, description?.trim() || null, isFixed ?? null, id],
    );

    if (rows.length === 0) {
      logger.warn("Bug report not found", {
        reportId: id,
      });

      return res.status(404).json({ message: "Bug report not found." });
    }

    let attachments = [];

    if (req.files?.length) {
      const inserts = req.files.map((file) =>
        pool.query(
          `INSERT INTO bug_report_attachments (report_id, image_url, created_at) VALUES ($1, $2, NOW()) RETURNING image_url`,
          [id, file.path],
        ),
      );

      const results = await Promise.all(inserts);
      attachments = results.map((r) => r.rows[0].image_url);

      logger.info("Bug report attachments uploaded", {
        reportId: id,
        count: attachments.length,
      });
    }

    const { rows: existingAttachments } = await pool.query(
      `SELECT image_url FROM bug_report_attachments WHERE report_id = $1`,
      [id],
    );

    logger.info("Bug report updated", {
      reportId: id,
      status: isFixed,
    });

    return res.status(200).json({
      message: "Bug report updated successfully.",
      report: {
        ...rows[0],
        attachments: existingAttachments.map((a) => a.image_url),
      },
    });
  } catch (err) {
    logger.error("Failed to update bug report", {
      reportId: id,
      error: err.message,
    });

    return res
      .status(500)
      .json({ success: false, message: "Something went wrong!" });
  }
};

export const deleteBugReport = async (req, res) => {
  const { id } = req.params;

  try {
    const query = `DELETE FROM bug_reports WHERE id = $1 RETURNING id`;
    const { rows } = await pool.query(query, [id]);

    if (rows.length === 0) {
      logger.warn("Bug report not found", {
        reportId: id,
      });

      return res.status(404).json({
        message: "Bug report not found.",
      });
    }

    logger.info("Bug report deleted", {
      reportId: id,
    });

    return res.status(200).json({
      message: "Bug report deleted successfully.",
    });
  } catch (err) {
    logger.error("Failed to delete bug report", {
      reportId: id,
      error: err.message,
    });

    return res
      .status(500)
      .json({ success: false, message: "Something went wrong!" });
  }
};
