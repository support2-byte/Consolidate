export async function resolveVesselId(client, vesselId, vesselName) {
  if (vesselId) return vesselId;
  const name = String(vesselName || "").trim();
  if (!name) return null;
  const existing = await client.query(
    "SELECT id FROM vessels WHERE lower(btrim(name)) = lower($1) LIMIT 1",
    [name],
  );
  if (existing.rows[0]) return existing.rows[0].id;
  const created = await client.query(
    "INSERT INTO vessels (name, capacity, status) VALUES ($1, $2, $3) RETURNING id",
    [name, 0, "Active"],
  );
  return created.rows[0].id;
}
