SELECT id::BIGINT AS id, label::VARCHAR AS label, observed_at::TIMESTAMP AS observed_at
FROM (VALUES
    (2, NULL, NULL, 3),
    (9007199254740993::BIGINT, '日本語', TIMESTAMP '2026-01-02 03:04:05.123456', 1),
    (-1, '', TIMESTAMP '1969-12-31 23:59:59.999999', 2)
) AS observations(id, label, observed_at, fixture_order)
ORDER BY fixture_order;
