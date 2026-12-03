WITH sample(ord, summary) AS (
 VALUES
    (1, struct_pack(id := 9007199254740993::BIGINT, labels := ['日本語', ''])),
    (2, struct_pack(id := -1::BIGINT, labels := []::VARCHAR[])),
    (3, struct_pack(id := 1::BIGINT, labels := NULL::VARCHAR[]))
)
SELECT summary FROM sample ORDER BY ord;
