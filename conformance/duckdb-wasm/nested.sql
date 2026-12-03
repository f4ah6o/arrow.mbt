WITH sample(ord, items) AS (
  VALUES
    (1, [struct_pack(id := 9007199254740993::BIGINT, label := '日本語'),
         struct_pack(id := -1::BIGINT, label := '')]),
    (2, []::STRUCT(id BIGINT, label VARCHAR)[]),
    (3, NULL::STRUCT(id BIGINT, label VARCHAR)[])
)
SELECT items FROM sample ORDER BY ord;
