CREATE TABLE jsonify_types (dtms datetime, dtus datetimeus, intvym intervalym, intvds intervalds, intvdsus intervaldsus, dec decimal32)$$
INSERT INTO jsonify_types values ("2017-10-17T141720.649 America/New_York", "2017-10-17T141720.648885 America/New_York", "10-0", "365 00:00:00.123", "365 00:00:00.123456", "3.141593")
SELECT json_array(dtms, dtus, intvym, intvds, intvdsus, dec) FROM jsonify_types
SELECT json(jsonb_array(dtms, dtus, intvym, intvds, intvdsus, dec)) FROM jsonify_types
SELECT json(jsonb_object('dtms', dtms, 'dtus', dtus, 'intvym', intvym, 'intvds', intvds, 'intvdsus', intvdsus, 'dec', dec)) FROM jsonify_types
SELECT json_quote(dtms), json_quote(dtus), json_quote(intvym), json_quote(intvds), json_quote(intvdsus), json_quote(dec) FROM jsonify_types
SELECT json_group_array(dtms), json_group_array(dtus), json_group_array(intvym), json_group_array(intvds), json_group_array(intvdsus), json_group_array(dec) FROM jsonify_types
SELECT json(jsonb_group_array(dtms)), json(jsonb_group_array(intvym)), json(jsonb_group_array(dec)) FROM jsonify_types
SELECT json_group_object('dtms', dtms), json_group_object('dtus', dtus), json_group_object('intvym', intvym), json_group_object('intvds', intvds), json_group_object('intvdsus', intvdsus), json_group_object('dec', dec) FROM jsonify_types
SELECT json(jsonb_group_object('dtus', dtus)), json(jsonb_group_object('intvds', intvds)), json(jsonb_group_object('dec', dec)) FROM jsonify_types
SELECT json_set('{}', '$.dtms', dtms, '$.dtus', dtus, '$.intvym', intvym, '$.intvds', intvds, '$.intvdsus', intvdsus, '$.dec', dec) FROM jsonify_types
SELECT json(jsonb_set('{}', '$.dtms', dtms, '$.dtus', dtus, '$.intvym', intvym, '$.intvds', intvds, '$.intvdsus', intvdsus, '$.dec', dec)) FROM jsonify_types
SELECT json_insert('[]', '$[#]', dtms, '$[#]', dtus, '$[#]', intvym, '$[#]', intvds, '$[#]', intvdsus, '$[#]', dec) FROM jsonify_types
SELECT json(jsonb_insert('{"keep":1}', '$.keep', dtms, '$.dec', dec)) FROM jsonify_types
SELECT json_replace('{"dtms":0,"dtus":0,"intvym":0,"intvds":0,"intvdsus":0,"dec":0}', '$.dtms', dtms, '$.dtus', dtus, '$.intvym', intvym, '$.intvds', intvds, '$.intvdsus', intvdsus, '$.dec', dec) FROM jsonify_types
SELECT json(jsonb_replace('{"intvym":0,"missing":1}', '$.intvym', intvym, '$.absent', dec)) FROM jsonify_types
SELECT json_extract(json_object('dec', dec), '$.dec'), json_type(json_object('dec', dec), '$.dec') FROM jsonify_types
DROP TABLE jsonify_types
