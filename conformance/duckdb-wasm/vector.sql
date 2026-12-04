SELECT item_id, embedding FROM (VALUES
  (9007199254740993::BIGINT, [1.0, 2.0, 3.0, 4.0]::FLOAT[4]),
  (9007199254740994::BIGINT, [1.0, 2.25, 3.0, 4.0]::FLOAT[4]),
  (9007199254740995::BIGINT, [4.0, 3.0, 2.0, 1.0]::FLOAT[4]),
  (9007199254740996::BIGINT, [0.0, -0.5, 0.0, 0.25]::FLOAT[4])
) AS candidates(item_id,embedding)
ORDER BY array_distance(embedding, [1.0, 2.0, 3.0, 4.0]::FLOAT[4]), item_id;
