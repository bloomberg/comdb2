#!/usr/bin/env bash
# usage: options.sh <build> <db>: OPTIONS before (and after) a csc2 block take effect
source "$(dirname "$0")/lib.sh"
C='{schema { int id cstring ev[16] blob b null=yes } keys { "PK" = id }}'
echo "[options]"
props() { sql "select compress||','||blob_compress||','||in_place_updates||','||instant_schema_change from comdb2_table_properties where table_name='$1'"; }
# a TPT's shards carry the options; they are the tables comdb2_timepartshards lists for it
shard_props() { sql "select distinct compress||','||blob_compress||','||in_place_updates||','||instant_schema_change from comdb2_table_properties where table_name in (select shardname from comdb2_timepartshards where name='$1')"; }
expect() { local c=$1 got=$2 want=$3; [[ $got == "$want" ]] && ok "$c" || bad "$c" "got '$got', want '$want'"; }
sql "CREATE TABLE op_plain $C" >/dev/null
expect op_defaults "$(props op_plain)" "crle,lz4,Y,Y"
sql "CREATE TABLE op_create OPTIONS IPU OFF, ISC OFF, REC LZ4, BLOBFIELD ZLIB $C" >/dev/null
expect op_create "$(props op_create)" "lz4,zlib,N,N"
sql "CREATE TABLE op_alter $C" >/dev/null; sql "ALTER TABLE op_alter OPTIONS IPU OFF, REC LZ4, BLOBFIELD ZLIB $C" >/dev/null
expect op_alter "$(props op_alter)" "lz4,zlib,N,Y"
sql "CREATE TABLE op_tpt OPTIONS IPU OFF, ISC OFF, REC LZ4, BLOBFIELD ZLIB $C $T" >/dev/null
expect op_tpt_shards "$(shard_props op_tpt)" "lz4,zlib,N,N"
sql "CREATE TABLE op_after $C OPTIONS IPU OFF, REC LZ4 $T" >/dev/null
expect op_after_shards "$(shard_props op_after)" "lz4,lz4,N,Y"
finish
