CREATE PROCEDURE t08_unique VERSION 't08' {
local function main()
    local tmp = db:table("t08_tmp", {{"a", "int unique"}, {"b", "int"}})
    tmp:insert({a=1, b=10})
    tmp:insert({a=2, b=20})
    db:exec("select a, b from t08_tmp order by b"):emit()
end
}$$
CREATE PROCEDURE t08_pk VERSION 't08' {
local function main()
    local tmp = db:table("t08_tmp", {{"a", "text primary key"}, {"b", "int"}})
    tmp:insert({a='x', b=1})
    db:exec("select a, b from t08_tmp order by b"):emit()
end
}$$
EXEC PROCEDURE t08_unique();
EXEC PROCEDURE t08_pk();
DROP PROCEDURE t08_unique VERSION 't08';
DROP PROCEDURE t08_pk VERSION 't08';
