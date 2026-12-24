# Each case: optional @bind lines, then one query; cases are separated by "--".
# Lines starting with # are comments.  Keep every case deterministic: a query
# without ORDER BY is compared with its rows sorted, so no LIMIT without ORDER
# BY, and an ORDER BY must order ties too (parallel runs merge them differently).

# --- projections and expressions
select a, b from t1 union all select a, b from t2
--
select * from t1 union all select * from t2
--
select a+1, a  *  2, -a, +a, ~a, a % 3, a / 2, a - 1 from t1 union all select a+1, a  *  2, -a, +a, ~a, a % 3, a / 2, a - 1 from t2
--
select a+1 as x, a*2 as "y y", b as [z] from t1 union all select a+1, a*2, b from t2
--
select (a + 1) * 2, a + 1 * 2, (a - 1) - 1, a - (1 - 1), -(-a), - -a from t1 union all select (a + 1) * 2, a + 1 * 2, (a - 1) - 1, a - (1 - 1), -(-a), - -a from t2
--
select a & 6, a | 1, a << 2, a >> 1, b || '!', b || a from t1 union all select a & 6, a | 1, a << 2, a >> 1, b || '!', b || a from t2
--
select 1, 2.5, 'lit', 'it''s', x'0aff', null, -3, 1e3 from t1 union all select 1, 2.5, 'lit', 'it''s', x'0aff', null, -3, 1e3 from t2
--
select "a", t1."b", "t1".a from t1 union all select "a", t2."b", "t2".a from t2
--
select upper(b), lower(b), length(b), substr(b, 2, 2), abs(-a), coalesce(c, -1), ifnull(c, 0), nullif(a, 2), typeof(c) from t1 union all select upper(b), lower(b), length(b), substr(b, 2, 2), abs(-a), coalesce(c, -1), ifnull(c, 0), nullif(a, 2), typeof(c) from t2
--
select round(c, 1), max(a, 3), min(a, 3), replace(b, 'x', 'y'), trim('  ' || b || ' '), instr(b, '1'), hex(e) from t1 union all select round(c, 1), max(a, 3), min(a, 3), replace(b, 'x', 'y'), trim('  ' || b || ' '), instr(b, '1'), hex(e) from t2
--
select cast(a as text), cast(c as int), cast(b as blob), cast('7' as integer), cast(a as real) from t1 union all select cast(a as text), cast(c as int), cast(b as blob), cast('7' as integer), cast(a as real) from t2
--
select cast(d as text), d + cast(1 as intervalds), cast('2025-01-02T' as datetime) from t1 where d is not null union all select cast(d as text), d + cast(1 as intervalds), cast('2025-01-02T' as datetime) from t2 where d is not null
--
select case when a % 2 = 0 then 'even' when a > 3 then 'big' else 'odd' end, case a when 1 then 'one' when 2 then 'two' end from t1 union all select case when a % 2 = 0 then 'even' when a > 3 then 'big' else 'odd' end, case a when 1 then 'one' when 2 then 'two' end from t2
--
select b collate nocase, b from t1 where b collate nocase = 'X1' union all select b collate nocase, b from t2 where b collate nocase = 'X1'
--
select distinct b from t1 union all select distinct b from t2

# --- WHERE predicates
--
select a from t1 where a > 1 and a <= 4 or a = 6 union all select a from t2 where a > 1 and (a <= 4 or a = 6)
--
select a from t1 where not a = 2 and a <> 3 and a != 4 union all select a from t2 where not (a = 2 or a = 3)
--
select a from t1 where a between 2 and 4 union all select a from t2 where a not between 2 and 4
--
select a from t1 where a in (1, 3, 5) union all select a from t2 where a not in (1, 3, 5)
--
select a from t1 where a in (select a from t3) union all select a from t2 where a not in (select a from t3)
--
select a from t1 where exists (select 1 from t3 where t3.a = t1.a) union all select a from t2 where not exists (select 1 from t3 where t3.a = t2.a)
--
select a, (select x from t3 where t3.a = t1.a) from t1 union all select a, (select max(x) from t3) from t2
--
select a from t1 where a = (select max(a) from t3) union all select a from t2 where a > (select min(a) from t3)
--
select a, b from t1 where b like 'x1%' union all select a, b from t2 where b not like 'x1%'
--
select a, b from t1 where b like 'x!_%' escape '!' union all select a, b from t2 where b like 'x%'
--
select a, b from t1 where b glob 'x[12]*' union all select a, b from t2 where b not glob 'x*'
--
select a, c from t1 where c is null union all select a, c from t2 where c is not null
--
select a, c from t1 where c isnull union all select a, c from t2 where c notnull
--
select a from t1 where (a > 2) is true union all select a from t2 where (a > 2) is not true
--
select a from t1 where c is 1.5 union all select a from t2 where c is not 1.5
--
select a from t1 where b = 'x1' or b = 'it''s' union all select a from t2 where b = "x2"

# --- bind parameters
--
@bind CDB2_INTEGER v 2
select a, b from t1 where a >= @v union all select a, b from t2 where a >= @v
--
@bind CDB2_INTEGER 1 2
@bind CDB2_INTEGER 2 4
@bind CDB2_INTEGER 3 5
select a from t1 where a between ? and ? union all select a from t2 where a > ? order by a
--
@bind CDB2_CSTRING s x1
@bind CDB2_INTEGER n 3
select a, b from t1 where b = @s or a = @n union all select a, b from t2 where b = @s or a = @n
--
@bind CDB2_INTEGER lim 2
@bind CDB2_INTEGER off 1
select a from t1 union all select a from t2 order by a limit @lim offset @off

# --- ORDER BY, LIMIT, OFFSET
--
select a, b from t1 union all select a, b from t2 order by a, b
--
select a, b from t1 union all select a, b from t2 order by a desc, b
--
select a, b from t1 union all select a, b from t2 order by 1 desc, 2
--
select a as k, b from t1 union all select a, b from t2 order by k, b
--
select a, b from t1 union all select a, b from t2 order by b collate nocase, a
--
select a from t1 union all select a from t2 order by a limit 3
--
select a from t1 union all select a from t2 order by a limit 3 offset 2
--
select a from t1 union all select a from t2 order by a limit 2, 3
--
select a from t1 union all select a from t2 order by a limit 1 + 1 offset 1 * 2
--
select a from t1 union all select a from t2 union all select a from t3 order by a desc limit 4

# --- single SELECTs (no UNION ALL)
--
select a, b from t1 where a > 1 order by a limit 2 offset 1
--
select a, b from t1 order by b desc
--
select count(*), sum(a), max(b) from t1

# --- aggregates, window functions and DISTINCT inside UNION ALL arms
--
select count(*), sum(a), avg(a), min(b), max(b), total(c), group_concat(b) from t1 union all select count(*), sum(a), avg(a), min(b), max(b), total(c), group_concat(b) from t2
--
select count(distinct b), count(c) from t1 union all select count(distinct b), count(c) from t2
--
select count(distinct a % 2), sum(distinct a % 3) from t1 union all select count(distinct a % 2), sum(distinct a % 3) from t2
--
select a, row_number() over (order by a) from t1 union all select a, rank() over (partition by b order by a) from t2
--
select a, sum(a) over (order by a rows between 1 preceding and current row) from t1 union all select a, sum(a) over (order by a range between unbounded preceding and current row) from t2

# --- joins and FROM subqueries
--
select t1.a, t3.x from t1 join t3 on t1.a = t3.a union all select t2.a, t3.x from t2 join t3 on t2.a = t3.a
--
select t1.a, t3.x from t1 left join t3 on t1.a = t3.a and t3.x <> 'y3' union all select t2.a, t3.x from t2 left join t3 on t2.a = t3.a
--
select t1.a, t3.x from t1 left outer join t3 on t1.a = t3.a where t3.x is null union all select t2.a, t3.x from t2 cross join t3 where t2.a = t3.a
--
select t1.a, t3.x from t1, t3 where t1.a = t3.a union all select t2.a, t3.x from t2 inner join t3 using (a)
--
select a, x from t1 natural join t3 union all select a, x from t2 natural left join t3
--
select x.a, y.x from t1 as x join t3 y on x.a = y.a union all select x.a, y.x from t2 x join t3 as y on x.a = y.a
--
select s.a, s.k from (select a, a * 10 as k from t1 where a > 1) as s union all select a, a * 10 from t2
--
select t2.a, s.x from t2 join (select a, x from t3 where a < 4) s on t2.a = s.a union all select a, b from t1

# --- more arms, mixed sources, quoting
--
select a, 'one' from t1 union all select a, 'two' from t2 union all select a, 'three' from t3 union all select 99, 'four'
--
select a, b from t1 where a < 3 union all select a, b from t1 where a >= 3
--
select "a" as "select", b as "from" from t1 union all select a, b from t2 order by "select", "from"

# --- time partition
--
select a, b from p
--
select a, b from p where a > 2 order by a desc
--
select a, b from p where b like 'p%' order by a limit 2 offset 1
--
@bind CDB2_INTEGER v 3
select a + 1, upper(b) from p where a <= @v order by 1
--
select p.a, t3.x from p join t3 on p.a = t3.a
--
select count(*), max(a) from p

# --- syntax of newer SQLite versions
--
select a, c from t1 union all select a, c from t2 order by c nulls last, a
--
select a, c from t1 union all select a, c from t2 order by c desc nulls first, a
--
select t1.a, t3.x from t1 right join t3 on t1.a = t3.a and t3.x <> 'y2' union all select t2.a, t3.x from t2 right join t3 on t2.a = t3.a
--
select t1.a, t3.x from t1 full join t3 on t1.a = t3.a + 4 union all select t2.a, t3.x from t2 full join t3 on t2.a = t3.a
--
select t1.a, t3.x from t1 left join t3 using (a) union all select t2.a, t3.x from t2 natural left join t3
--
select count(*) filter (where a > 2), max(c) filter (where a < 5) from t1 union all select count(*) filter (where a > 2), max(c) filter (where a < 5) from t2
--
with m as materialized (select a from t1 where a < 4) select a from m union all select a from t2
--
with m as not materialized (select a from t1 where a > 4) select a from m union all select a from t2
--
select * from (values (1, 'v1'), (2, 'v2'), (3, 'v3')) union all select a, x from t3
--
select v.column1, v.column2 from (values (10, 'w1'), (20, 'w2')) v union all select a, b from t1 where a < 3
