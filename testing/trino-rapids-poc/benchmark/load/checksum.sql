SELECT mod(coalesce(CAST(${key} AS bigint), 0), 16) AS bucket,
       count(*) AS rows_in_bucket,
       to_hex(checksum(ROW(${columns}))) AS row_checksum
FROM ${table}
GROUP BY 1
ORDER BY 1
