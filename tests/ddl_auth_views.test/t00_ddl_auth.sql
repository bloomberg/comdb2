put password 'root' for 'root';
put password 'foo' for 'foo';
grant op to 'root';

set user 'root'
set password 'root'
put authentication on

create table t1(i int)$$
create table t2(i int)$$
create table t3(i int)$$
insert into t1 values(1);
grant read on 't1' to 'foo';
create view v1 as select * from t1;
create time partition on t2 as t2_tp period 'yearly' retention 2 start '2018-01-01';
create time partition on t3 as t3_tp period 'yearly' retention 2 start '2018-01-01';
select sleep(5);

-- non-OP user without DDL access: reads work, DDL must fail
set user foo
set password foo
select * from v1;
create view v2 as select * from t1;
drop view v1;
drop time partition t2_tp;

set user 'root'
set password 'root'
select name from comdb2_views order by name;
select name from comdb2_timepartitions order by name;

-- non-OP user with DDL access on the partition: drop must succeed
grant ddl on 't2_tp' to 'foo';
set user foo
set password foo
drop time partition t2_tp;
drop time partition t3_tp;

-- OP user: all must succeed
set user 'root'
set password 'root'
select name from comdb2_timepartitions order by name;
create view v2 as select * from t1;
drop view v1;
drop time partition t3_tp;
select name from comdb2_views order by name;
select name from comdb2_timepartitions order by name;
drop view v2;

put authentication off
put password off for 'root'
put password off for 'foo'
