WITH sample(ord, quantities) AS (
 VALUES
    (1, map(['日本語', ''], [9007199254740993::BIGINT, -1::BIGINT])),
    (2, map([]::VARCHAR[], []::BIGINT[])),
    (3, NULL::MAP(VARCHAR, BIGINT))
)
SELECT quantities FROM sample ORDER BY ord;
