SELECT json_valid('-inf'), json_valid('inf'), json_valid('infinity'), json_valid('nan'), json_valid('-Infinity'), json_valid('NaNQ')
SELECT json_valid('INF'), json_valid('-INFINITY'), json_valid('NAN'), json_valid('nanq'), json_valid('[-inf, inf, nan]'), json_valid('{"a":NaN,"b":-Inf}')
SELECT json_valid('+inf'), json_valid('QNaN'), json_valid('{a:1}'), json_valid('[1,]'), json_valid('0x10'), json_valid('[NaNx]')
SELECT json('[nan, -inf, inf]')
SELECT json_extract('[-inf]', '$[0]'), typeof(json_extract('[-inf]', '$[0]')), json_extract('[-inf]', '$[0]') = -1e999
SELECT json_extract('[inf]', '$[0]') = 1e999
SELECT json_extract('[nan]', '$[0]') IS NULL, json_type('[nan]', '$[0]')
CREATE TABLE jsonify_inf_nan (j vutf8(32))$$
INSERT INTO jsonify_inf_nan VALUES ('[nan, -inf, inf]')
SELECT j, json_valid(j) FROM jsonify_inf_nan
DROP TABLE jsonify_inf_nan
