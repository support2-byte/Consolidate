import logger from "../../../lib/logger.js";
import pool from "../../../db/pool.js";

export const getDashboardData = async (req, res) => {
  const client = await pool.connect();

  try {
    const [
      recentOrders,
      ordersCount,
      containersCount,
      consignmentsCount,
      recentConsignments,
      statusesResult,
      ordersByStatusResult,
      customersCount,
      sendersCount,
      receiversCount,
    ] = await Promise.all([
      client.query(`
        SELECT
          o.id,
          o.rgl_booking_number,
          (
            SELECT oi.status
            FROM order_items oi
            JOIN receivers r ON r.id = oi.receiver_id
            LEFT JOIN statuses st
              ON st.order_status = oi.status AND st.status = true
            WHERE r.order_id = o.id
            ORDER BY COALESCE(st.sorting_number, -1) ASC, r.id DESC, oi.id DESC
            LIMIT 1
          ) AS order_status,
          (SELECT r.receiver_name FROM receivers r WHERE r.order_id = o.id ORDER BY r.id DESC LIMIT 1) AS receiver_name,
          (SELECT r.eta FROM receivers r WHERE r.order_id = o.id ORDER BY r.id DESC LIMIT 1) AS eta,
          (
            SELECT string_agg(
              DISTINCT CONCAT_WS(' - ', NULLIF(oi.category, ''), NULLIF(oi.subcategory, '')),
              ', '
            )
            FROM order_items oi
            WHERE oi.order_id = o.id
          ) AS item_name
        FROM orders o
        ORDER BY o.id DESC
        LIMIT 10
      `),

      client.query(`SELECT COUNT(*) as total FROM orders`),
      client.query(`SELECT COUNT(*) as total FROM container_master`),
      client.query(`SELECT COUNT(*) as total FROM consignments`),

      client.query(`
        SELECT
          cons.id,
          cons.consignment_number,
          cons.status,
          COALESCE(consignee_tp.company_name, cons.consignee) AS consignee,
          cons.eta
        FROM consignments cons
        LEFT JOIN third_parties consignee_tp ON cons.consignee_id = consignee_tp.id
        ORDER BY cons.id DESC
        LIMIT 10
      `),

      client.query(
        `SELECT * FROM statuses WHERE status = true ORDER BY sorting_number ASC`,
      ),

      client.query(`
        WITH least_item AS (
          SELECT DISTINCT ON (r.order_id)
            r.order_id,
            oi.status
          FROM order_items oi
          JOIN receivers r ON r.id = oi.receiver_id
          LEFT JOIN statuses st
            ON st.order_status = oi.status AND st.status = true
          ORDER BY r.order_id,
                   COALESCE(st.sorting_number, -1) ASC,
                   r.id DESC,
                   oi.id DESC
        )
        SELECT status, COUNT(*) AS count
        FROM least_item
        WHERE status IS NOT NULL
        GROUP BY status
      `),

      client.query(`SELECT COUNT(*) as total FROM customers`),
      client.query(`SELECT COUNT(*) as total FROM senders`),
      client.query(`SELECT COUNT(*) as total FROM receivers`),
    ]);

    const statuses = statusesResult.rows;

    const formatCounts = (rows) => {
      const obj = {};
      rows.forEach((r) => (obj[r.status] = Number(r.count)));
      return obj;
    };

    const ordersByStatus = formatCounts(ordersByStatusResult.rows);

    return res.status(200).json({
      success: true,
      data: {
        counts: {
          orders: Number(ordersCount.rows[0]?.total || 0),
          containers: Number(containersCount.rows[0]?.total || 0),
          consignments: Number(consignmentsCount.rows[0]?.total || 0),
          customers: Number(customersCount.rows[0]?.total || 0),
          senders: Number(sendersCount.rows[0]?.total || 0),
          receivers: Number(receiversCount.rows[0]?.total || 0),
        },
        countsByStatus: {
          orders: ordersByStatus,
        },
        statuses,
        recentOrders: recentOrders.rows,
        recentConsignments: recentConsignments.rows,
      },
    });
  } catch (err) {
    logger.error("Error fetching dashboard data", { error: err.message });
    return res
      .status(500)
      .json({ success: false, message: "Failed to fetch dashboard data" });
  } finally {
    client.release();
  }
};

export const getModules = async (req, res) => {
  try {
    const { rows } = await pool.query("SELECT * FROM modules");
    if (rows.length === 0) {
      logger.warn("No Modules Found!");
      return res
        .status(404)
        .json({ success: false, message: "No Modules Found!" });
    }

    return res.status(200).json({
      success: true,
      modules: rows,
    });
  } catch (error) {
    logger.error("Failed to fetch modules", { error });
    return res.status(500).json({
      success: false,
      message: "Something went wrong!",
    });
  }
};
