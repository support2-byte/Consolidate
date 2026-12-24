export const resolvedConsignmentSql = (
  alias = "h",
) => `COALESCE(${alias}.consignment_id, (
  SELECT hc.consignment_id
  FROM container_assignment_history hc
  WHERE hc.detail_id = ${alias}.detail_id
    AND hc.cid = ${alias}.cid
    AND hc.consignment_id IS NOT NULL
    AND hc.id <= ${alias}.id
    AND hc.id > COALESCE((
      SELECT MAX(u.id)
      FROM container_assignment_history u
      WHERE u.detail_id = ${alias}.detail_id
        AND u.cid = ${alias}.cid
        AND u.action_type = 'UNASSIGN'
        AND u.id < ${alias}.id
    ), 0)
  ORDER BY hc.id DESC
  LIMIT 1
))`;

export const assignedRowsSql = (consignmentId = null) => `
  SELECT x.* FROM (
    SELECT DISTINCT ON (h.cid)
      h.cid,
      ${resolvedConsignmentSql("h")} AS consignment_id,
      h.assigned_qty, h.assigned_weight_kg, h.action_type
    FROM container_assignment_history h
    WHERE h.detail_id = oi.id
    ORDER BY h.cid, h.id DESC
  ) x
  WHERE x.action_type = 'ASSIGN'${
    Number.isInteger(consignmentId)
      ? ` AND x.consignment_id = ${consignmentId}`
      : ""
  }
`;

export const ASSIGNED_ROWS_SQL = assignedRowsSql();
