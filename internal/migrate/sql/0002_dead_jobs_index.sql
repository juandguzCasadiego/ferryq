-- Listing dead jobs should not scan past every finished one.
CREATE INDEX jobs_dead_idx ON jobs (id) WHERE state = 'dead';
