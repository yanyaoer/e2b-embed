-- +goose NO TRANSACTION
-- +goose Up

-- A paused sandbox's snapshot build is recorded upload_pending until its node
-- reports that the upload to object storage landed (then success), or gave up
-- (upload_failed; the node keeps the only copy and keeps re-uploading it, so a
-- later landing still moves it to success). Both stay resumable, which is why
-- they join the 'ready' group: get_last_snapshot reads that group. The API
-- resumes them only on the node the snapshot was taken on. #1269.
--
-- status is free text, so only the group function changes; no existing row
-- carries either value, so nothing needs a backfill.

-- +goose StatementBegin
CREATE OR REPLACE FUNCTION compute_status_group() RETURNS TRIGGER AS $$
BEGIN
  NEW.status_group := CASE
    WHEN NEW.status IN ('pending', 'waiting') THEN 'pending'
    WHEN NEW.status IN ('in_progress', 'building', 'snapshotting') THEN 'in_progress'
    WHEN NEW.status IN ('ready', 'uploaded', 'success', 'upload_pending', 'upload_failed') THEN 'ready'
    ELSE 'failed'
  END;
  RETURN NEW;
END;
$$ LANGUAGE plpgsql;
-- +goose StatementEnd

-- The API's reconciler lists these every few seconds; they are few, the
-- table is not.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_env_builds_upload_unlanded
  ON public.env_builds (created_at)
  WHERE status IN ('upload_pending', 'upload_failed');

-- +goose Down

DROP INDEX CONCURRENTLY IF EXISTS idx_env_builds_upload_unlanded;

-- Rows left in either status would fall into 'failed' and stop resuming:
-- record them as success first, as before this migration.
UPDATE public.env_builds SET status = 'success' WHERE status IN ('upload_pending', 'upload_failed');

-- +goose StatementBegin
CREATE OR REPLACE FUNCTION compute_status_group() RETURNS TRIGGER AS $$
BEGIN
  NEW.status_group := CASE
    WHEN NEW.status IN ('pending', 'waiting') THEN 'pending'
    WHEN NEW.status IN ('in_progress', 'building', 'snapshotting') THEN 'in_progress'
    WHEN NEW.status IN ('ready', 'uploaded', 'success') THEN 'ready'
    ELSE 'failed'
  END;
  RETURN NEW;
END;
$$ LANGUAGE plpgsql;
-- +goose StatementEnd
