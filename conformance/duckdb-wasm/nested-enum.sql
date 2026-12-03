CREATE TYPE report_state AS ENUM ('open', 'closed', 'archived');
CREATE TYPE region_code AS ENUM ('Japan', 'EU', 'US');

SELECT id, region, cases FROM (VALUES
 (1, 'Japan'::region_code, [struct_pack(status := 'open'::report_state, cost := 9007199254740993::BIGINT), struct_pack(status := 'closed'::report_state, cost := 0::BIGINT)]),
 (2, 'EU'::region_code, []::STRUCT(status report_state, cost BIGINT)[]),
 (3, 'US'::region_code, NULL::STRUCT(status report_state, cost BIGINT)[])
) AS t(id, region, cases) ORDER BY id;
