-- Set @qoe_app_id, @qoe_from_utc and @qoe_to_utc before running this report.
-- For complete hourly buckets, use hour-aligned UTC boundaries.
WITH events AS (
    SELECT CAST(DATE_FORMAT(occurred_at, '%Y-%m-%d %H:00:00') AS DATETIME) AS hour_utc,
           stream_name COLLATE utf8mb4_bin AS stream_name, path, event_type,
           CASE event_type
               WHEN 'first_frame' THEN JSON_EXTRACT(properties, '$.costTimeMs')
               WHEN 'rebuffer' THEN JSON_EXTRACT(properties, '$.durationMs')
           END AS duration,
           CASE WHEN event_type = 'ice_transport'
               THEN JSON_UNQUOTE(JSON_EXTRACT(properties, '$.protocol'))
           END AS ice_protocol
    FROM telemetry_events
    WHERE app_id = @qoe_app_id
      AND CAST(app_id AS BINARY) = CAST(@qoe_app_id AS BINARY)
      AND occurred_at >= @qoe_from_utc
      AND occurred_at < @qoe_to_utc
      AND schema_version = 1
      AND event_type IN ('session_start', 'first_frame', 'session_stop',
                         'rebuffer', 'abr_switch', 'audio_only', 'ice_transport')
),
measurements AS (
    SELECT hour_utc, stream_name, path, event_type, ice_protocol,
           CASE WHEN JSON_TYPE(duration) IN ('INTEGER', 'DOUBLE', 'DECIMAL')
                     AND duration >= 0
               THEN JSON_UNQUOTE(duration) + 0e0
           END AS duration_ms
    FROM events
),
hourly AS (
    SELECT hour_utc, stream_name, path,
           SUM(event_type = 'session_start') AS session_starts,
           SUM(event_type = 'first_frame') AS first_frames,
           SUM(event_type = 'session_stop') AS session_stops,
           SUM(event_type = 'rebuffer') AS rebuffer_events,
           SUM(CASE WHEN event_type = 'rebuffer' THEN duration_ms END) AS rebuffer_duration_ms,
           SUM(event_type = 'abr_switch') AS abr_switches,
           SUM(event_type = 'audio_only') AS audio_only_entries,
           SUM(CASE WHEN ice_protocol = 'udp' THEN 1 ELSE 0 END) AS ice_udp_observations,
           SUM(CASE WHEN ice_protocol = 'tcp' THEN 1 ELSE 0 END) AS ice_tcp_observations
    FROM measurements
    GROUP BY hour_utc, stream_name, path
),
startup_ranked AS (
    SELECT m.hour_utc, m.stream_name, m.path, m.duration_ms,
           ROW_NUMBER() OVER (PARTITION BY m.hour_utc, m.stream_name, m.path ORDER BY m.duration_ms) AS sample_rank,
           COUNT(*) OVER (PARTITION BY m.hour_utc, m.stream_name, m.path) AS sample_count
    FROM measurements m
    WHERE m.event_type = 'first_frame' AND m.duration_ms IS NOT NULL
),
startup_hourly AS (
    SELECT hour_utc, stream_name, path,
           MAX(sample_count) AS startup_samples,
           MAX(CASE WHEN sample_rank = CEIL(sample_count * 0.50) THEN duration_ms END) AS startup_p50_ms,
           MAX(CASE WHEN sample_rank = CEIL(sample_count * 0.95) THEN duration_ms END) AS startup_p95_ms
    FROM startup_ranked
    GROUP BY hour_utc, stream_name, path
)
SELECT h.hour_utc, @qoe_app_id AS app_id, h.stream_name, h.path,
       h.session_starts, h.first_frames, h.session_stops,
       COALESCE(s.startup_samples, 0) AS startup_samples, s.startup_p50_ms, s.startup_p95_ms,
       h.rebuffer_events,
       CASE WHEN h.rebuffer_events = 0 THEN 0 ELSE h.rebuffer_duration_ms END AS rebuffer_duration_ms,
       h.abr_switches, h.audio_only_entries, h.ice_udp_observations, h.ice_tcp_observations
FROM hourly h
LEFT JOIN startup_hourly s USING (hour_utc, stream_name, path)
ORDER BY h.hour_utc, h.stream_name, h.path;
