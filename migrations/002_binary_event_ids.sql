-- Opaque event IDs compare byte for byte, including case and trailing spaces.
-- A 64-character UTF-8 ID occupies at most 256 bytes.
ALTER TABLE telemetry_events MODIFY event_id VARBINARY(256) NOT NULL;
