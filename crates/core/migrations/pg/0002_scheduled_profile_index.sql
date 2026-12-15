CREATE INDEX IF NOT EXISTS idx_job_scheduled_profile
ON job (status, profile_id, priority DESC, id);
