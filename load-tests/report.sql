-- Turns one run's raw records into numbers. run.ps1 loads them into a scratch database inside the throwaway stack:
--   stage(name, rate, seconds), purchase(data), message(...) from every outbox, receipt(...) from every consumer,
--   payment(...) when Payment accepted each payment, provider_call(...) when the provider first heard of it.
-- Every container shares one clock, so timestamps from different services can be compared.
CREATE TEMP TABLE span AS
SELECT s.ordinal, s.name, s.rate, s.seconds, min(to_timestamp((p.data->>'startedAt')::bigint / 1000.0)) AS began
FROM stage s JOIN purchase p ON p.data->>'stage' = s.name GROUP BY 1, 2, 3, 4;

CREATE TEMP TABLE bought AS
SELECT data->>'stage' AS stage, data->>'outcome' AS outcome, data->>'reason' AS reason, data->>'cancel' AS cancel,
       data->>'error' AS error, (data->>'pollErrors')::int AS poll_errors,
       to_timestamp((data->>'startedAt')::bigint / 1000.0) AS started_at,
       (data->>'acceptedMs')::numeric AS accepted_ms, (data->>'holdMs')::numeric AS hold_ms,
       (data->>'refusedMs')::numeric AS refused_ms,
       (data->>'finishedMs')::numeric AS finished_ms, (data->>'refundMs')::numeric AS refund_ms
FROM purchase;

-- Gaps between one relay's consecutive "marked sent" times. Longer gaps contain the pause between rounds.
CREATE TEMP TABLE gap AS
SELECT service, published_at,
       extract(epoch FROM published_at - lag(published_at) OVER (PARTITION BY service ORDER BY published_at)) * 1000 AS ms
FROM message WHERE published_at IS NOT NULL;

SELECT jsonb_pretty(jsonb_agg(to_jsonb(result) ORDER BY result.ordinal)) FROM (
  SELECT s.ordinal, s.name AS stage, s.rate AS planned_per_second, s.seconds,
    round(extract(epoch FROM s.began), 3) AS began,
    (SELECT jsonb_build_object(
        'offered_per_second', round(count(*) / s.seconds::numeric, 2),
        'accepted_per_second', round(count(accepted_ms) / s.seconds::numeric, 2),
        'refused_per_second', round(count(refused_ms) / s.seconds::numeric, 2),
        'refuse_ms_p50', percentile_disc(0.50) WITHIN GROUP (ORDER BY refused_ms),
        'refuse_ms_p95', percentile_disc(0.95) WITHIN GROUP (ORDER BY refused_ms),
        'accept_ms_p50', percentile_disc(0.50) WITHIN GROUP (ORDER BY accepted_ms),
        'accept_ms_p95', percentile_disc(0.95) WITHIN GROUP (ORDER BY accepted_ms),
        'confirm_ms_p50', percentile_disc(0.50) WITHIN GROUP (ORDER BY finished_ms) FILTER (WHERE outcome = 'CONFIRMED'),
        'confirm_ms_p95', percentile_disc(0.95) WITHIN GROUP (ORDER BY finished_ms) FILTER (WHERE outcome = 'CONFIRMED'),
        'confirm_ms_p99', percentile_disc(0.99) WITHIN GROUP (ORDER BY finished_ms) FILTER (WHERE outcome = 'CONFIRMED'),
        'refund_ms_p50', percentile_disc(0.50) WITHIN GROUP (ORDER BY refund_ms),
        'refund_ms_p95', percentile_disc(0.95) WITHIN GROUP (ORDER BY refund_ms),
        'refunded', count(*) FILTER (WHERE cancel = 'REFUNDED'),
        'poll_errors', sum(poll_errors))
     FROM bought WHERE stage = s.name) AS customers,
    (SELECT round(count(*) / s.seconds::numeric, 2) FROM bought WHERE outcome = 'CONFIRMED'
       AND started_at + finished_ms * interval '1 ms' >= s.began
       AND started_at + finished_ms * interval '1 ms' < s.began + s.seconds * interval '1 second') AS completed_per_second,
    (SELECT jsonb_object_agg(what, n) FROM (
        SELECT concat_ws(' ', outcome, reason, error, 'cancel ' || nullif(cancel, 'REFUNDED')) AS what, count(*) AS n
        FROM bought WHERE stage = s.name GROUP BY 1) o) AS outcomes,
    -- Each service's outbox during the stage: messages saved and sent per second, and how far sending fell behind.
    -- Facts (Reporting only) are counted apart: customers do not wait for them, and Booking sends them last.
    (SELECT jsonb_object_agg(queue, jsonb_build_object(
        'saved_per_second', saved, 'sent_per_second', sent, 'waiting_at_start', at_start, 'waiting_at_end', at_end,
        'wait_ms_p50', p50, 'wait_ms_p95', p95, 'wait_ms_max', longest, 'ms_per_message', busy)) FROM (
        SELECT m.service || CASE WHEN m.topic LIKE '%.facts.v1' THEN ' facts' ELSE '' END AS queue,
          round(count(*) FILTER (WHERE created_at >= s.began AND created_at < w.ended) / s.seconds::numeric, 2) AS saved,
          round(count(*) FILTER (WHERE published_at >= s.began AND published_at < w.ended) / s.seconds::numeric, 2) AS sent,
          count(*) FILTER (WHERE created_at < s.began AND (published_at IS NULL OR published_at >= s.began)) AS at_start,
          count(*) FILTER (WHERE created_at < w.ended AND (published_at IS NULL OR published_at >= w.ended)) AS at_end,
          round(percentile_cont(0.50) WITHIN GROUP (ORDER BY wait_ms) FILTER (WHERE created_at >= s.began AND created_at < w.ended)) AS p50,
          round(percentile_cont(0.95) WITHIN GROUP (ORDER BY wait_ms) FILTER (WHERE created_at >= s.began AND created_at < w.ended)) AS p95,
          round(max(wait_ms) FILTER (WHERE created_at >= s.began AND created_at < w.ended)) AS longest,
          (SELECT round(percentile_cont(0.50) WITHIN GROUP (ORDER BY ms)::numeric, 1) FROM gap g
             WHERE g.service = m.service AND g.published_at >= s.began AND g.published_at < w.ended AND g.ms < 200) AS busy
        FROM (SELECT *, extract(epoch FROM published_at - created_at) * 1000 AS wait_ms FROM message) m GROUP BY m.service, queue) r) AS outbox,
    -- Payments saved by Payment but not yet sent to the provider by its background worker.
    (SELECT jsonb_build_object(
        'saved_per_second', round(count(*) FILTER (WHERE p.created_at >= s.began AND p.created_at < w.ended) / s.seconds::numeric, 2),
        'sent_per_second', round(count(*) FILTER (WHERE c.called_at >= s.began AND c.called_at < w.ended) / s.seconds::numeric, 2),
        'waiting_at_start', count(*) FILTER (WHERE p.created_at < s.began AND (c.called_at IS NULL OR c.called_at >= s.began)),
        'waiting_at_end', count(*) FILTER (WHERE p.created_at < w.ended AND (c.called_at IS NULL OR c.called_at >= w.ended)),
        'wait_ms_p50', round(percentile_cont(0.50) WITHIN GROUP (ORDER BY extract(epoch FROM c.called_at - p.created_at) * 1000)
          FILTER (WHERE p.created_at >= s.began AND p.created_at < w.ended)),
        'wait_ms_p95', round(percentile_cont(0.95) WITHIN GROUP (ORDER BY extract(epoch FROM c.called_at - p.created_at) * 1000)
          FILTER (WHERE p.created_at >= s.began AND p.created_at < w.ended)))
     FROM payment p LEFT JOIN provider_call c USING (id)) AS payment_queue,
    -- Kafka plus the consumer: from "marked sent" until the consumer committed the result. Behind = sent, not yet applied.
    (SELECT jsonb_object_agg(hop, jsonb_build_object('per_second', rate, 'ms_p50', p50, 'ms_p95', p95, 'behind_at_end', behind)) FROM (
        SELECT m.topic || ' -> ' || r.service AS hop,
          round(count(*) FILTER (WHERE m.published_at >= s.began AND m.published_at < w.ended) / s.seconds::numeric, 2) AS rate,
          round(percentile_cont(0.50) WITHIN GROUP (ORDER BY extract(epoch FROM r.processed_at - m.published_at) * 1000)
            FILTER (WHERE m.published_at >= s.began AND m.published_at < w.ended)) AS p50,
          round(percentile_cont(0.95) WITHIN GROUP (ORDER BY extract(epoch FROM r.processed_at - m.published_at) * 1000)
            FILTER (WHERE m.published_at >= s.began AND m.published_at < w.ended)) AS p95,
          count(*) FILTER (WHERE m.published_at < w.ended AND r.processed_at >= w.ended) AS behind
        FROM message m JOIN receipt r ON r.message_id = m.id GROUP BY 1) h) AS consumers
  FROM span s CROSS JOIN LATERAL (SELECT s.began + s.seconds * interval '1 second' AS ended) w
) result;
