-- name: ListUnlandedSnapshotBuilds :many
-- Paused sandboxes' snapshot builds whose upload has not been confirmed
-- landed (#1269), oldest first, with the sandbox each belongs to so the
-- caller can drop its cached snapshot after moving the build on.
SELECT eb.id AS build_id, eb.status, s.sandbox_id
FROM "public"."env_builds" eb
JOIN "public"."env_build_assignments" eba ON eba.build_id = eb.id
JOIN "public"."snapshots" s ON s.env_id = eba.env_id
WHERE eb.status IN ('upload_pending', 'upload_failed')
ORDER BY eb.created_at
LIMIT @max_rows;

-- name: SetSnapshotBuildUploadOutcome :execrows
-- Moves an unlanded snapshot build to success or upload_failed. Guarded so a
-- build that has since left both states (deleted, failed, already landed) is
-- left alone.
UPDATE "public"."env_builds"
SET status = @status,
    reason = sqlc.narg(reason)
WHERE id = @build_id
  AND status IN ('upload_pending', 'upload_failed');
