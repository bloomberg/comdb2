select 'disabled' as authentication_status;

-- no 'dba' user exists by default
select * from comdb2_users order by username;
select * from comdb2_tunables where name = 'lock_dba_user' order by name;

create table t1(i int)$$
insert into t1 values(1);
select * from t1;

-- test 'lock_dba_user'
put password '' for 'dba'
put password 'dba' for 'dba'
grant op to 'dba';
revoke op from 'dba';
put password off for 'dba';
revoke read on 't1' from 'dba';
select * from comdb2_users order by username;

put password 'root' for 'root'
grant op to 'root';

-- login using 'root' user and enable authentication
set user 'root'
set password 'root'
select 'root' as current_user;
put authentication on

select 'enabled' as authentication_status;
select * from comdb2_users order by username;

-- another op user must still not be able to create the 'dba' user
put password '' for 'dba'
grant op to 'dba';

-- 'dba' with an empty password must not log in
set user 'dba'
set password ''
select 'dba' as current_user;

-- cleanup
set user 'root'
set password 'root'
put authentication off
put password off for 'root'
drop table t1;
select 'done' as cleanup;
