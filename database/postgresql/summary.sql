-- Uso: psql -v run_id=demo-001 -v mode=RESILIENT -f database/postgresql/summary.sql
SET TIME ZONE 'UTC';

SELECT COUNT(*) AS processed_rows,
       COUNT(DISTINCT event_id) AS unique_events,
       COUNT(*) - COUNT(DISTINCT event_id) AS repeated_effects
FROM processed_events
WHERE run_id = :'run_id' AND mode = :'mode';

SELECT alert_type, COUNT(*) AS alerts
FROM event_alerts JOIN processed_events USING (processing_id)
WHERE run_id = :'run_id' AND mode = :'mode'
GROUP BY alert_type ORDER BY alert_type;

SELECT event_id, origin_gateway_id, sender_gateway_id, sensor_id, generated_at, received_at, processed_at
FROM processed_events
WHERE run_id = :'run_id' AND mode = :'mode'
ORDER BY processing_id DESC LIMIT 20;
