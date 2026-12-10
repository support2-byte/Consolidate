
export async function withUserAudit(
  req,
  client,
  query,
  params = [],
  options = {},
) {
  const userEmail = req?.user?.email || "unknown-user";

  if (query.trim().toUpperCase().startsWith("INSERT")) {
    const insertMatch = query.match(
      /INSERT INTO\s+\w+\s*\(([^)]+)\)\s*VALUES\s*\(([^)]+)\)/i,
    );
    if (insertMatch) {
      const columns = insertMatch[1].split(",").map((c) => c.trim());
      const valuesPlaceholders = insertMatch[2].split(",").map((v) => v.trim());

      if (!columns.includes("created_by")) {
        columns.push("created_by", "updated_by", "created_at", "updated_at");
        valuesPlaceholders.push(
          `$${params.length + 1}`,
          `$${params.length + 2}`,
          "NOW()",
          "NOW()",
        );
        params.push(userEmail, userEmail);
      }

      query = query
        .replace(
          /VALUES\s*\([^)]+\)/i,
          `VALUES (${valuesPlaceholders.join(", ")})`,
        )
        .replace(/\([^)]+\)/, `(${columns.join(", ")})`);
    }
  } else if (query.trim().toUpperCase().startsWith("UPDATE")) {
    if (!query.toLowerCase().includes("updated_by")) {
      params.push(userEmail);
      query = query.replace(
        /\bWHERE\b/i,
        `, updated_by = $${params.length} WHERE`,
      );
    }
  }

  return client.query(query, params);
}

