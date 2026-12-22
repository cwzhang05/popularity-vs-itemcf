-- Each CTAS is a materialized stage in a dedicated run namespace.
CREATE TABLE {p}events WITH (format='PARQUET') AS
SELECT user_id AS uid, item_id AS item, ts
FROM {source};

CREATE TABLE {p}train WITH (format='PARQUET') AS
SELECT uid, item, max(ts) AS last_ts
FROM {p}events WHERE ts < {cutoff}
GROUP BY uid, item;

CREATE TABLE {p}catalog WITH (format='PARQUET') AS
SELECT item, count(*) AS users,
       count_if(last_ts >= {cutoff} - 2592000000) AS recent_users
FROM {p}train GROUP BY item;

CREATE TABLE {p}target_status WITH (format='PARQUET') AS
WITH activity AS (
    SELECT uid, count(*) AS activity FROM {p}train GROUP BY uid HAVING count(*) >= 10
), test_pairs AS (
    SELECT DISTINCT e.uid, e.item, a.activity
    FROM {p}events e JOIN activity a ON e.uid = a.uid
    WHERE e.ts >= {cutoff}
)
SELECT t.uid, t.item, t.activity,
       CASE WHEN s.item IS NOT NULL THEN 'repeat'
            WHEN c.item IS NULL THEN 'out_of_catalog' ELSE 'eligible' END AS status
FROM test_pairs t
LEFT JOIN {p}train s ON t.uid = s.uid AND t.item = s.item
LEFT JOIN {p}catalog c ON t.item = c.item;

CREATE TABLE {p}cohort WITH (format='PARQUET') AS
SELECT uid, max(activity) AS activity, count(*) AS targets
FROM {p}target_status WHERE status = 'eligible' GROUP BY uid;

CREATE TABLE {p}history WITH (format='PARQUET') AS
SELECT uid, item, position FROM (
    SELECT t.uid, t.item,
           row_number() OVER (PARTITION BY t.uid ORDER BY last_ts DESC, t.item) AS position
    FROM {p}train t JOIN {p}cohort u ON t.uid = u.uid
) WHERE position <= 10;

CREATE TABLE {p}neighbors WITH (format='PARQUET') AS
WITH pairs AS (
    SELECT a.item AS i, b.item AS j, count(*) AS overlap
    FROM {p}train a JOIN {p}train b ON a.uid = b.uid AND a.item < b.item
    GROUP BY a.item, b.item
), directed AS (
    SELECT i, j, overlap FROM pairs UNION ALL SELECT j, i, overlap FROM pairs
), cosine AS (
    SELECT i, j, overlap / sqrt(CAST(a.users AS double) * b.users) AS score
    FROM directed JOIN {p}catalog a ON i = a.item JOIN {p}catalog b ON j = b.item
)
SELECT i, j, score FROM (
    SELECT *, row_number() OVER (PARTITION BY i ORDER BY score DESC, j) AS position
    FROM cosine
) WHERE position <= {neighbors};

CREATE TABLE {p}popularity WITH (format='PARQUET') AS
WITH ranked AS (
    SELECT method, item, users,
           row_number() OVER (PARTITION BY method ORDER BY users DESC, item) AS position
    FROM (
        SELECT 'pop_all' AS method, item, users FROM {p}catalog UNION ALL
        SELECT 'pop_recent', item, recent_users FROM {p}catalog WHERE recent_users > 0
    )
)
SELECT * FROM ranked;

CREATE TABLE {p}pop_recs WITH (format='PARQUET') AS
WITH prefixes AS (
    SELECT method, array_agg(item ORDER BY position) AS items
    FROM {p}popularity
    WHERE position <= 20 + (SELECT max(activity) FROM {p}cohort)
    GROUP BY method
), ranked AS (
    SELECT u.uid, p.method, c.item,
           row_number() OVER (PARTITION BY u.uid, p.method ORDER BY c.position) AS position
    FROM {p}cohort u CROSS JOIN prefixes p
    CROSS JOIN UNNEST(slice(p.items, 1, CAST(u.activity + 20 AS integer)))
        WITH ORDINALITY AS c(item, position)
    LEFT JOIN {p}train t ON u.uid = t.uid AND c.item = t.item
    WHERE t.item IS NULL
)
SELECT * FROM ranked WHERE position <= 20;

CREATE TABLE {p}cf_recs WITH (format='PARQUET') AS
WITH scores AS (
    SELECT a.uid, h, n.j AS item, sum(n.score) AS score
    FROM {p}history a JOIN {p}neighbors n ON a.item = n.i
    CROSS JOIN (VALUES 1, 3, 5, 10) AS sizes(h)
    LEFT JOIN {p}train t ON a.uid = t.uid AND n.j = t.item
    WHERE a.position <= h AND t.item IS NULL
    GROUP BY a.uid, h, n.j
)
SELECT uid, h, item, position FROM (
    SELECT *, row_number() OVER (PARTITION BY uid, h ORDER BY score DESC, item) AS position
    FROM scores
) WHERE position <= 20;

CREATE TABLE {p}recommendations WITH (format='PARQUET') AS
WITH primary_recs AS (
    SELECT uid, h, 'itemcf' AS method, item, position FROM {p}cf_recs
    UNION ALL
    SELECT uid, h, method, item, position FROM {p}pop_recs
    CROSS JOIN (VALUES 1, 3, 5, 10) AS sizes(h)
), fallback AS (
    SELECT u.uid, h, methods.method, p.item, p.position
    FROM {p}cohort u JOIN {p}pop_recs p ON u.uid = p.uid AND p.method = 'pop_all'
    CROSS JOIN (VALUES 1, 3, 5, 10) AS sizes(h)
    CROSS JOIN (VALUES 'itemcf', 'pop_recent') AS methods(method)
), combined AS (
    SELECT *, false AS used_fallback FROM primary_recs
    UNION ALL
    SELECT f.*, true FROM fallback f
    LEFT JOIN primary_recs r ON f.uid = r.uid AND f.h = r.h
        AND f.method = r.method AND f.item = r.item
    WHERE r.item IS NULL
)
SELECT uid, h, method, item, rank, used_fallback FROM (
    SELECT *, row_number() OVER (
        PARTITION BY uid, h, method ORDER BY used_fallback, position
    ) AS rank
    FROM combined
) WHERE rank <= 20;
