-- name: ListFleetImageDistribution :many
WITH scoped_reports AS (
    SELECT s.id, s.name, ss.artifact_ids, ss.reported_at,
           CASE
               WHEN ss.id IS NULL THEN 'unknown'
               WHEN ss.reported_at < (CURRENT_TIMESTAMP AT TIME ZONE 'UTC') -
                   CASE
                       WHEN s.heartbeat_interval ~ '^@every [0-9]+h[0-9]+m[0-9]+s$'
                       THEN SUBSTRING(s.heartbeat_interval FROM 8)::INTERVAL * 3
                       ELSE INTERVAL '15 minutes'
                   END THEN 'stale'
               ELSE COALESCE(ir.coverage, 'unknown')
           END AS coverage
    FROM satellites s
    LEFT JOIN LATERAL (
        SELECT id, artifact_ids, reported_at
        FROM satellite_status
        WHERE satellite_id = s.id
        ORDER BY created_at DESC, id DESC
        LIMIT 1
    ) ss ON true
    LEFT JOIN satellite_inventory_reports ir ON ir.status_id = ss.id
    WHERE (sqlc.arg(satellite_name)::TEXT = '' OR s.name = sqlc.arg(satellite_name)::TEXT)
      AND (sqlc.arg(group_name)::TEXT = '' OR EXISTS (
          SELECT 1 FROM satellite_groups sg JOIN groups g ON g.id = sg.group_id
          WHERE sg.satellite_id = s.id AND g.group_name = sqlc.arg(group_name)::TEXT
      ))
), coverage AS (
    SELECT COUNT(*) AS total,
           COUNT(*) FILTER (WHERE coverage = 'complete') AS complete,
           COUNT(*) FILTER (WHERE coverage = 'partial') AS partial,
           COUNT(*) FILTER (WHERE coverage = 'stale') AS stale,
           COUNT(*) FILTER (WHERE coverage = 'unknown') AS unknown
    FROM scoped_reports
), images AS (
    SELECT regexp_replace(split_part(a.reference, '@', 1), ':[^/:]+$', '') AS repository,
           split_part(a.reference, '@', 2) AS digest,
           MIN(split_part(a.reference, '@', 1)) AS reference,
           COUNT(DISTINCT s.id) AS satellite_count,
           array_agg(DISTINCT s.name::TEXT ORDER BY s.name::TEXT) AS satellites,
           MAX(s.reported_at) AS last_seen
    FROM scoped_reports s
    JOIN LATERAL unnest(s.artifact_ids) AS ids(id) ON true
    JOIN artifacts a ON a.id = ids.id
    WHERE s.coverage IN ('complete', 'partial') AND split_part(a.reference, '@', 2) <> ''
    GROUP BY 1, 2
    HAVING sqlc.arg(image_filter)::TEXT = ''
        OR BOOL_OR(strpos(lower(a.reference), lower(sqlc.arg(image_filter)::TEXT)) > 0)
), page AS (
    SELECT * FROM images
    ORDER BY repository COLLATE "C", digest COLLATE "C"
    LIMIT sqlc.arg(page_size)::INTEGER OFFSET sqlc.arg(page_offset)::INTEGER
)
SELECT coverage.total, coverage.complete, coverage.partial, coverage.stale, coverage.unknown,
       COALESCE(page.reference, '')::TEXT AS reference, COALESCE(page.digest, '')::TEXT AS digest,
       COALESCE(page.satellite_count, 0)::BIGINT AS satellite_count,
       COALESCE(page.satellites, ARRAY[]::TEXT[])::TEXT[] AS satellites,
       COALESCE(page.last_seen, TIMESTAMP 'epoch')::TIMESTAMP AS last_seen
FROM coverage
LEFT JOIN page ON true
ORDER BY page.repository COLLATE "C", page.digest COLLATE "C";
