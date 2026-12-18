-- Shared-scraping step A (docs/loadtest/SHARED-SCRAPE-DESIGN.md): where do runs spend their
-- time, and how often might two runs have asked a county the same question? Finished runs of
-- the last 90 days. One SELECT, totals only: no names, addresses or user ids come out.
-- Run it in a READ ONLY transaction with SET LOCAL statement_timeout and lock_timeout,
-- as a role that sees every customer's rows (bridgeleads_system): under row-level security
-- bridgeleads_app would silently report one customer. EXPLAIN it first.
--
-- ESTIMATES. A job_logs time is its transaction's start; the lines used follow a commit.
--   scrape_s    connecting to the county -> scrape complete, worker overhead included
--   prepare_s   scrape complete -> lookups start: saving rows, repeat check, first export
--   after_s     lookups start -> finished: address and owner lookups, second export, billing
--   measured    runs whose own attempt logged all three lines in order
--   same_question  rough: record and document types are the scraper's settings TODAY, and the
--                  connector and build version are unknown, and midnight, 12-hour expiry and
--                  empty scrapes are not taken off. Expect real reuse to be lower
WITH runs AS (
    SELECT j.id, j.user_id, j.created_at, j.started_at, j.finished_at, j.records_found,
           j.breakdown_already_delivered AS repeats, j.date_from, j.date_to, j.retry_count,
           upper(c.state) AS state, lower(c.county) AS county, c.record_type,
           coalesce(nullif(c.doc_types::text, 'null'), '-') AS doc_types,
           (j.started_at AT TIME ZONE 'America/Los_Angeles')::date AS day,
           m.mode, m.t0, m.t1, m.t2
    FROM jobs j JOIN scraper_configs c ON c.id = j.scraper_config_id
    CROSS JOIN LATERAL (   -- only this attempt's lines: a retried run logs them again
        SELECT max(l.created_at) FILTER (WHERE l.message = 'Connecting to county portal...') AS t0,
               max(l.created_at) FILTER (WHERE l.message LIKE 'Scrape complete:%') AS t1,
               max(l.created_at) FILTER (
                   WHERE l.message = 'Looking up property and mailing addresses...') AS t2,
               -- as it ran: the scraper's settings may have been edited since
               max(substring(l.message FROM 'mode: ([a-z0-9_]+)'))
                   FILTER (WHERE l.message LIKE 'Date range:%') AS mode
        FROM job_logs l
        WHERE l.job_id = j.id AND l.created_at BETWEEN j.started_at AND j.finished_at
          AND (l.message IN ('Connecting to county portal...',
                             'Looking up property and mailing addresses...')
               OR l.message LIKE 'Scrape complete:%' OR l.message LIKE 'Date range:%')
    ) m
    WHERE j.status = 'done' AND j.started_at IS NOT NULL
      AND j.finished_at > now() - interval '90 days'
), shareable AS (
    SELECT id, row_number() OVER w AS nth,
           row_number() OVER (PARTITION BY state, county, record_type, doc_types, date_from,
                              date_to, day, user_id ORDER BY started_at, id) AS nth_user
    FROM runs
    WHERE mode <> 'since_last_run' AND date_from IS NOT NULL AND date_to IS NOT NULL
    WINDOW w AS (PARTITION BY state, county, record_type, doc_types, date_from, date_to, day
                 ORDER BY started_at, id)
), timed AS (
    SELECT r.*, s.nth, s.nth_user,
           coalesce(r.t1 >= r.t0 AND r.t2 >= r.t1, false) AS ok,
           extract(epoch FROM r.t1 - r.t0) AS scrape_s,
           extract(epoch FROM r.t2 - r.t1) AS prepare_s,
           extract(epoch FROM r.finished_at - r.t2) AS after_s
    FROM runs r LEFT JOIN shareable s ON s.id = r.id
)
SELECT coalesce(state, 'ALL') AS state, coalesce(county, 'ALL') AS county,
       coalesce(record_type, 'ALL') AS record_type,
       count(*) AS runs, count(*) FILTER (WHERE ok) AS measured,
       round(percentile_cont(0.5) WITHIN GROUP (ORDER BY scrape_s) FILTER (WHERE ok)) AS scrape_s_p50,
       round(percentile_cont(0.95) WITHIN GROUP (ORDER BY scrape_s) FILTER (WHERE ok)) AS scrape_s_p95,
       round(percentile_cont(0.5) WITHIN GROUP (ORDER BY prepare_s) FILTER (WHERE ok)) AS prepare_s_p50,
       round(percentile_cont(0.5) WITHIN GROUP (ORDER BY after_s) FILTER (WHERE ok)) AS after_s_p50,
       round(percentile_cont(0.95) WITHIN GROUP (ORDER BY after_s) FILTER (WHERE ok)) AS after_s_p95,
       -- wait for a worker: retried runs left out, their start is the last attempt's
       round(percentile_cont(0.95) WITHIN GROUP (ORDER BY extract(epoch FROM started_at - created_at))
           FILTER (WHERE retry_count = 0)) AS wait_s_p95,
       count(nth) AS candidate_runs,
       count(*) FILTER (WHERE nth > 1) AS same_question,
       -- someone else had already asked it that day
       count(*) FILTER (WHERE nth > nth_user) AS same_question_other_customer,
       sum(records_found) FILTER (WHERE repeats IS NOT NULL) AS rows_found,
       sum(repeats) AS rows_already_delivered
FROM timed
GROUP BY GROUPING SETS ((state, county, record_type), ())
ORDER BY runs DESC, 1, 2, 3;
