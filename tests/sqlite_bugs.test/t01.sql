SELECT '---- test#2 ----' as test;

# generate_series must stop when the next value would overflow instead of
# wrapping around and running forever (LIMIT keeps a broken series finite)
SELECT value FROM generate_series(0, 9223372036854775807, 4611686018427387904) LIMIT 10;
SELECT value FROM generate_series(-9223372036854775807, 0, 4611686018427387904) ORDER BY value DESC LIMIT 10;
SELECT count(*) FROM (SELECT value FROM generate_series(9223372036854775806, 9223372036854775807) LIMIT 10);
