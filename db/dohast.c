/*
   Copyright 2015 Bloomberg Finance L.P.

   Licensed under the Apache License, Version 2.0 (the "License");
   you may not use this file except in compliance with the License.
   You may obtain a copy of the License at

       http://www.apache.org/licenses/LICENSE-2.0

   Unless required by applicable law or agreed to in writing, software
   distributed under the License is distributed on an "AS IS" BASIS,
   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
   See the License for the specific language governing permissions and
   limitations under the License.
 */

#include "comdb2.h"
#include "sqliteInt.h"
#include "vdbeInt.h"
#include "ast.h"
#include "dohsql.h"
#include "sql.h"
#include "fdb_fend.h"
#include "fdb_access.h"
#include "comdb2_atomic.h"

int gbl_dohast_disable = 0;
int gbl_dohast_verbose = 0;
int gbl_dohsql_joins = 1;
int gbl_dohsql_select_to_sql = 0;
int gbl_dohsql_legacy_fixes = 1;

static void node_free(dohsql_node_t **pnode, sqlite3 *db);
static void _save_params(Parse *pParse, dohsql_node_t *node);

static char *_gen_col_expr(Vdbe *v, Expr *expr, SrcList *srcs,
                           struct params_info **pParamsOut);

static dohsql_node_t *gen_select(Vdbe *v, Select *p);

/* Return the AS alias that the user wrote for this result column, or NULL */
static const char *column_alias(const struct ExprList_item *pItem)
{
    switch (pItem->fg.eEName) {
    case ENAME_NAME:
        return pItem->zEName;
    case ENAME_SPAN:
    case ENAME_TAB:
    case ENAME_ROWID:
        return NULL;
    }
    return NULL;
}

static char *generate_columns(Vdbe *v, ExprList *c, SrcList *srcs,
                              struct params_info **pParamsOut)
{
    char *cols = NULL;
    char *accum = NULL;
    Expr *expr = NULL;
    char *sExpr;
    int i;

    for (i = 0; i < c->nExpr; i++) {
        expr = c->a[i].pExpr;
        const char *zAs = column_alias(&c->a[i]);
        if ((sExpr = _gen_col_expr(v, expr, srcs, pParamsOut)) == NULL) {
            if (cols)
                sqlite3_free(cols);
            return NULL;
        }
        if (!cols)
            cols = sqlite3_mprintf("%s%s%w%s", sExpr, zAs ? " aS \"" : "",
                                   zAs ? zAs : "", zAs ? "\" " : "");
        else {
            accum = sqlite3_mprintf("%s, %s%s%w%s", cols, sExpr,
                                    zAs ? " aS \"" : "", zAs ? zAs : "",
                                    zAs ? "\" " : "");
            sqlite3_free(cols);
            cols = accum;
        }
        sqlite3_free(sExpr);
        if (!cols)
            return NULL;
    }

    return cols;
}

/* this is used by order by expression list */
static char *describeExprList(Vdbe *v, const ExprList *lst, int *order_size,
                              int **order_dir, struct params_info **pParamsOut,
                              int is_union)
{
    char *ret;
    char *tmp;
    char *newterm;
    int i;

    /* TODO: support NULLS FIRST/LAST; the generated SQL and the dohsql merge
     * only handle the default NULL order */
    for (i = 0; i < lst->nExpr; i++) {
        if (lst->a[i].fg.sortFlags & KEYINFO_ORDER_BIGNULL)
            return NULL;
    }

    /* NOTE: do not use tablename for order by TK_COLUMN expressions */
    ret = sqlite3ExprDescribeParams(v, lst->a[0].pExpr, pParamsOut, 0);
    if (!ret)
        return NULL;

    /* handle descending keys */
    if (*order_size == 0) {
        *order_size = lst->nExpr;
        *order_dir = (int *)malloc((*order_size) * sizeof(int));
        if (!*order_dir) {
            sqlite3_free(ret);
            return NULL;
        }
    }

    if (((*order_dir)[0] = lst->a[0].fg.sortFlags & KEYINFO_ORDER_DESC) != 0) {
        tmp = sqlite3_mprintf("%s DeSC", ret);
        sqlite3_free(ret);
        ret = tmp;
    }
    for (i = 1; i < lst->nExpr; i++) {
        /* NOTE: do not use tablename for order by TK_COLUMN expressions */
        newterm = sqlite3ExprDescribeParams(v, lst->a[i].pExpr, pParamsOut, 0);
        if (!newterm) {
            sqlite3_free(ret);
            free(*order_dir);
            *order_dir = NULL;
            return NULL;
        }
        tmp = sqlite3_mprintf(
            "%s, %s%s", ret, newterm,
            (((*order_dir)[i] = lst->a[i].fg.sortFlags & KEYINFO_ORDER_DESC) != 0) ? " DeSC" : "");
        sqlite3_free(newterm);
        sqlite3_free(ret);
        ret = tmp;
    }

    if (is_union) {
        /* restriction allows us direct indexing in result set */
        for (i = 0; i < lst->nExpr; i++) {
            (*order_dir)[i] =
                lst->a[i].u.x.iOrderByCol * (((*order_dir)[i]) ? -1 : 1);
        }
    }

    return ret;
}

/**
 * Where expression contain all WHERE predicates, but also
 * ON/USING/NATURAL join constraints.
 * The tree is predictably organized with the join constraints
 * always adding themselves as the right branch of a new rooted
 * Expr tree (root is of the type TK_AND)
 *
 * We re looking for a specific join table subtree; 0 refers to
 * the where predicates
 */
Expr *_find_join_constrains(Expr *where, int iRightJoinTable)
{
    Expr *crt = where;
    if (!where)
        return NULL;

    if (iRightJoinTable == 0) {
        while (!ExprHasProperty(crt, EP_OuterON)) {
            if (crt->op == TK_AND && ExprHasProperty(crt->pRight, EP_OuterON))
                crt = crt->pLeft;
            else
                return crt;
        }
        return NULL; /* no where predicates */
    } else {
        while (!ExprHasProperty(crt, EP_OuterON)) {
            if (crt->op == TK_AND &&
                ExprHasProperty(crt->pRight, EP_OuterON)) {
                if (crt->pRight->w.iJoin == iRightJoinTable)
                    return crt->pRight;
                crt = crt->pLeft;
            } else
                return NULL;
        }
        if (crt->w.iJoin == iRightJoinTable)
            return crt;
        return NULL;
    }
}

/* the shapes of query either converter runs in parallel */
static int dohsql_shape_supported(Select *p)
{
    if (p->recording)
        return 0; /* no selectv */
    if (p->pWith)
        return 0; /* no CTE */
    if (p->pHaving)
        return 0; /* no having */
    if (p->pGroupBy)
        return 0;                                   /* no group by */
    if ((!gbl_dohsql_joins && p->pSrc->nSrc > 1) || /* disable joins */
        (p->pSrc->nSrc > 1 && p->pOrderBy))         /* ordered joins are not working now */
        return 0;
    if (p->pPrior && p->op != TK_ALL)
        return 0; /* only union all */
    return 1;
}

char *sqlite_struct_to_string(Vdbe *v, Select *p, Expr *extraRows,
                              int *order_size, int **order_dir,
                              struct params_info **pParamsOut, int is_union)
{
    char *cols = NULL;
    char *tbl = NULL;
    char *select = NULL;
    char *where = NULL;
    char *limit = NULL;
    char *offset = NULL;
    char *extra = NULL;
    char *orderby = NULL;
    int i;
    Expr *whereExpr = NULL;
    Expr *joinExpr = NULL;
    /* dohsql_legacy_fixes: keep a SELECT DISTINCT distinct */
    const char *distinct = (gbl_dohsql_legacy_fixes && (p->selFlags & SF_Distinct)) ? "DiSTiNCT " : "";

    if (!dohsql_shape_supported(p))
        return NULL;

    if (p->pWhere) {
        /* skip any join constraints;
         * sqlite puts them in here in most cases
         */
        whereExpr = _find_join_constrains(p->pWhere, 0 /* no join */);
        if (whereExpr) {
            where = sqlite3ExprDescribeParams(v, whereExpr, pParamsOut, p->pSrc);
            if (!where)
                return NULL;
        }
    }

    if (p->pOrderBy) {
        orderby = describeExprList(v, p->pOrderBy, order_size, order_dir,
                                   pParamsOut, is_union);
        if (!orderby) {
            sqlite3_free(where);
            return NULL;
        }
    }

    cols = generate_columns(v, p->pEList, p->pSrc, pParamsOut);
    if (!cols) {
        sqlite3_free(orderby);
        sqlite3_free(where);
        return NULL;
    }

    char *tmp;
    tbl = NULL;
    for (i = 0; i < p->pSrc->nSrc; i++) {
        tmp = tbl;
        if (i > 0) {
            u8 jt = p->pSrc->a[i].fg.jointype;
            /* natural */
            if (jt & JT_NATURAL) {
                tbl = sqlite3_mprintf("%s NaTuRaL ", tmp);
                sqlite3_free(tmp);
                tmp = tbl;
                jt ^= JT_NATURAL;
            }
            /* dohsql_legacy_fixes: a natural join without LEFT/RIGHT is an inner join, not RIGHT OUTER */
            if ((jt & JT_INNER) || (gbl_dohsql_legacy_fixes && !(jt & (JT_LEFT | JT_RIGHT)))) {
                if (jt & JT_CROSS) {
                    tbl = sqlite3_mprintf("%s CRoSS JoiN ", tmp);
                } else {
                    tbl = sqlite3_mprintf("%s iNNeR JoiN ", tmp);
                }
            } else {
                if ((jt & (JT_LEFT | JT_RIGHT)) == (JT_LEFT | JT_RIGHT)) {
                    tbl = sqlite3_mprintf("%s Full ouTeR JoiN ", tmp);
                } else if (jt & JT_LEFT) {
                    tbl = sqlite3_mprintf("%s LeFT ouTeR JoiN ", tmp);
                } else {
                    tbl = sqlite3_mprintf("%s RiGHT ouTeR JoiN ", tmp);
                }
            }
            sqlite3_free(tmp);
            tmp = tbl;
        } else {
            tmp = sqlite3_mprintf("");
        }
        /* named table, view or CTE; else an inline subquery */
        if (p->pSrc->a[i].zName) {
            const char *zDb;
            const char *zName = p->pSrc->a[i].zName;
            if (p->pSrc->a[i].fg.isCte) {
                /* a query that references a CTE is never pushed down or run in parallel */
                sqlite3_free(tmp);
                sqlite3_free(orderby);
                sqlite3_free(where);
                sqlite3_free(cols);
                return NULL;
            } else if (p->pSrc->a[i].fg.isSubquery) {
                /* a view */
                Table *pView = p->pSrc->a[i].pSTab;
                zDb = v->db->aDb[sqlite3SchemaToIndex(v->db, pView->pSchema)].zDbSName;
                zName = pView->zName;
            } else if (p->pSrc->a[i].fg.fixedSchema) {
                /* from a view body */
                zDb = v->db->aDb[sqlite3SchemaToIndex(v->db, p->pSrc->a[i].u4.pSchema)].zDbSName;
            } else {
                zDb = p->pSrc->a[i].u4.zDatabase;
            }
            if (zDb) {
                if (p->pSrc->a[i].zAlias) {
                    tbl = sqlite3_mprintf("%s\"%w\".\"%w\" as \"%w\"", tmp,
                            zDb, zName, p->pSrc->a[i].zAlias);
                } else {
                    tbl = sqlite3_mprintf("%s\"%w\".\"%w\"", tmp, zDb, zName);
                }
            } else {
                if (p->pSrc->a[i].zAlias) {
                    tbl = sqlite3_mprintf("%s\"%w\" as \"%w\"", tmp,
                            zName, p->pSrc->a[i].zAlias);
                } else {
                    tbl = sqlite3_mprintf("%s\"%w\"", tmp, zName);
                }
            }
        } else {
            /* subquery */
            assert(p->pSrc->a[i].fg.isSubquery);
            dohsql_node_t *subnode = gen_select(v, p->pSrc->a[i].u4.pSubq->pSelect);
            /* failed to parse, or not standalone select */
            if (!subnode || subnode->type != AST_TYPE_SELECT || !subnode->sql) {
                sqlite3_free(tmp);
                sqlite3_free(orderby);
                sqlite3_free(where);
                sqlite3_free(cols);
                return NULL;
            }
            tbl = sqlite3_mprintf("%s(%s)%s%s", tmp, subnode->sql,
                    p->pSrc->a[i].zAlias ? " ": "",
                    p->pSrc->a[i].zAlias ? p->pSrc->a[i].zAlias : "");
            node_free(&subnode, v->db);
        }
        sqlite3_free(tmp);

        /**
         * "ON ..."/pOn
         * There are cases whene "ON ..." join constraint is pushed into
         * pWhere with EP_OuterON property set!
         * There are other cases when the above optimization is disabled
         * in which case pOn appears here
         * NOTE: skip natural constraints since we already add them
         */
        if (i > 0 && !(p->pSrc->a[i].fg.jointype & JT_NATURAL)) {
            if (!p->pSrc->a[i].fg.isUsing && p->pSrc->a[i].u3.pOn) {
                char *on = sqlite3ExprDescribeParams(v, p->pSrc->a[i].u3.pOn,
                                                     pParamsOut, p->pSrc);
                if (!on) {
                    sqlite3_free(tbl);
                    sqlite3_free(orderby);
                    sqlite3_free(where);
                    sqlite3_free(cols);
                    return NULL;
                }
                tmp = tbl;
                tbl = sqlite3_mprintf("%s ON %s", tmp, on);
                sqlite3_free(tmp);
                sqlite3_free(on);
            } else {
                /* In more general case ON/USING/NATURAL are included
                 * in p->pWhere.
                 * Locate then and process them here.
                 */
                joinExpr =
                    _find_join_constrains(p->pWhere, p->pSrc->a[i].iCursor);
                if (joinExpr) {
                    char *join =
                        sqlite3ExprDescribeParams(v, joinExpr, pParamsOut, p->pSrc);
                    if (!join) {
                        sqlite3_free(tbl);
                        sqlite3_free(orderby);
                        sqlite3_free(where);
                        sqlite3_free(cols);
                        return NULL;
                    }
                    tmp = tbl;
                    tbl = sqlite3_mprintf("%s ON %s", tmp, join);
                    sqlite3_free(tmp);
                    sqlite3_free(join);
                }
            }
        }
    }

    if (unlikely(!tbl)) {
        select = sqlite3_mprintf("SeLeCT %s%s%s%s%s%s", distinct, cols, (where) ? " WHeRe " : "", (where) ? where : "",
                                 (orderby) ? " oRDeR By " : "", (orderby) ? orderby : "");
    } else if (!p->pLimit) {
        select = sqlite3_mprintf("SeLeCT %s%s FRoM %s%s%s%s%s", distinct, cols, tbl, (where) ? " WHeRe " : "",
                                 (where) ? where : "", (orderby) ? " oRDeR By " : "", (orderby) ? orderby : "");
    } else {
        limit = sqlite3ExprDescribeParams(v, p->pLimit->pLeft, pParamsOut, p->pSrc);
        if (!limit) {
            sqlite3_free(tbl);
            sqlite3_free(orderby);
            sqlite3_free(where);
            sqlite3_free(cols);
            return NULL;
        }
        if (/* p->pLimit && */ p->pLimit->pRight) {
            offset =
                sqlite3ExprDescribeParams(v, p->pLimit->pRight, pParamsOut, p->pSrc);
            if (!offset) {
                sqlite3_free(limit);
                sqlite3_free(tbl);
                sqlite3_free(orderby);
                sqlite3_free(where);
                sqlite3_free(cols);
                return NULL;
            }
            select = sqlite3_mprintf("SeLeCT %s%s FRoM %s%s%s%s%s "
                                     "LiMit (CaSe wHeN (%s)<0 THeN (%s) eLSe ((%s) + "
                                     "(CaSe wHeN (%s)<0 THeN 0 eLSe (%s) eND)"
                                     ") eND) oFFSeT (%s)",
                                     distinct, cols, tbl, (where) ? " WHeRe " : "", (where) ? where : "",
                                     (orderby) ? " oRDeR By " : "", (orderby) ? orderby : "", limit, limit, limit,
                                     offset, offset, offset);
        } else if (!extraRows) {
            select =
                sqlite3_mprintf("SeLeCT %s%s FRoM %s%s%s%s%s LiMit %s", distinct, cols, tbl, (where) ? " WHeRe " : "",
                                (where) ? where : "", (orderby) ? " oRDeR By " : "", (orderby) ? orderby : "", limit);
        } else {
            extra = sqlite3ExprDescribeParams(v, extraRows, pParamsOut, p->pSrc);
            if (!extra) {
                sqlite3_free(limit);
                sqlite3_free(tbl);
                sqlite3_free(orderby);
                sqlite3_free(where);
                sqlite3_free(cols);
                return NULL;
            }
            select = sqlite3_mprintf("SeLeCT %s%s FRoM %s%s%s%s%s LiMit (CaSe wHeN (%s)<0 THeN "
                                     "(%s) "
                                     "eLSe ((%s) + "
                                     "(CaSe wHeN (%s)<0 THeN 0 eLSe (%s) eND)"
                                     ") eND)",
                                     distinct, cols, tbl, (where) ? " WHeRe " : "", (where) ? where : "",
                                     (orderby) ? " oRDeR By " : "", (orderby) ? orderby : "", limit, limit, limit,
                                     extra, extra);
        }
    }

    sqlite3_free(cols);
    if (extra)
        sqlite3_free(extra);
    if (offset)
        sqlite3_free(offset);
    if (limit)
        sqlite3_free(limit);
    if (orderby)
        sqlite3_free(orderby);
    if (where)
        sqlite3_free(where);

    if (tbl)
        sqlite3_free(tbl);

    return select;
}

/* Show a bound parameter of a sub-query, saving it as the legacy converter does: "?" as ?<n> */
static int dohsql_var_to_sql(void *arg, const Expr *pVar, sqlite3_str *pOut)
{
    struct params_info **pParamsOut = arg;

    if (!pVar->u.zToken)
        return -1;
    *pParamsOut = dohsql_params_append(pParamsOut, pVar->u.zToken, pVar->iColumn);
    if (!*pParamsOut)
        return -1; /* something wrong with parameters, run single-threaded */
    if (pVar->u.zToken[0] == '?')
        sqlite3_str_appendf(pOut, "?%d", (*pParamsOut)->nparams);
    else
        sqlite3_str_appendall(pOut, pVar->u.zToken);
    return 0;
}

/* ORDER BY terms of p, and their directions for the merge, as describeExprList() does */
static char *order_by_to_sql(Select *p, int *order_size, int **order_dir, struct params_info **pParamsOut, int is_union)
{
    ExprList *lst = p->pOrderBy;
    int allocated = 0;
    sqlite3_str *str;
    int i;

    /* as describeExprList(): the dohsql merge only handles the default NULL order */
    for (i = 0; i < lst->nExpr; i++) {
        if (lst->a[i].fg.sortFlags & KEYINFO_ORDER_BIGNULL)
            return NULL;
    }

    if (*order_size == 0) {
        *order_size = lst->nExpr;
        *order_dir = (int *)malloc((*order_size) * sizeof(int));
        if (!*order_dir)
            return NULL;
        allocated = 1;
    }

    str = sqlite3_str_new(NULL);
    for (i = 0; i < lst->nExpr; i++) {
        char *term = NULL;
        /* the merge compares result columns without a collation: none here; no table qualifier: a union's
         * ORDER BY is resolved in its last term */
        if (!ExprHasProperty(lst->a[i].pExpr, EP_Collate))
            term = sqlite3ExprToSql(p, lst->a[i].pExpr, SELECT2SQL_STRICT | SELECT2SQL_NO_QUAL, dohsql_var_to_sql,
                                    pParamsOut);
        if (!term) {
            sqlite3_free(sqlite3_str_finish(str));
            if (allocated) {
                free(*order_dir);
                *order_dir = NULL;
            }
            return NULL;
        }
        (*order_dir)[i] = (lst->a[i].fg.sortFlags & KEYINFO_ORDER_DESC) != 0;
        sqlite3_str_appendf(str, "%s%s%s", i ? ", " : "", term, (*order_dir)[i] ? " DeSC" : "");
        sqlite3_free(term);
    }

    if (is_union) {
        /* restriction allows us direct indexing in result set */
        for (i = 0; i < lst->nExpr; i++)
            (*order_dir)[i] = lst->a[i].u.x.iOrderByCol * (((*order_dir)[i]) ? -1 : 1);
    }

    return sqlite3_str_finish(str);
}

/*
 * sqlite_struct_to_string() built with sqlite3SelectToSql(): the same shapes of
 * query, parameters, ORDER BY directions and LIMIT rewrite; NULL runs the query
 * single-threaded
 */
static char *select_to_sql(Vdbe *v, Select *p, Expr *extraRows, int *order_size, int **order_dir,
                           struct params_info **pParamsOut, int is_union)
{
    const int flags = SELECT2SQL_STRICT | SELECT2SQL_VIEW_NAMES;
    char *core = NULL, *orderby = NULL, *limit = NULL, *offset = NULL, *extra = NULL, *select = NULL;
    const char *ob, *obs;
    int i;

    if (!dohsql_shape_supported(p))
        return NULL;

    /* a subquery in FROM only as the legacy converter takes one: a standalone select it can run;
     * and, as the legacy converter, no CTE */
    for (i = 0; i < p->pSrc->nSrc; i++) {
        if (p->pSrc->a[i].zName && p->pSrc->a[i].fg.isCte)
            return NULL;
        if (!p->pSrc->a[i].zName) {
            dohsql_node_t *subnode = gen_select(v, p->pSrc->a[i].u4.pSubq->pSelect);
            int ok = subnode && subnode->type == AST_TYPE_SELECT && subnode->sql;
            if (subnode)
                node_free(&subnode, v->db);
            if (!ok)
                return NULL;
        }
    }

    /* the caller's ORDER BY and LIMIT follow; result columns get the names of a non-parallel run */
    core = sqlite3SelectToSql(p, flags | SELECT2SQL_NO_TAIL | SELECT2SQL_SPAN_ALIAS, dohsql_var_to_sql, pParamsOut);
    if (!core)
        return NULL;

    if (p->pOrderBy) {
        orderby = order_by_to_sql(p, order_size, order_dir, pParamsOut, is_union);
        if (!orderby)
            goto done;
    }
    if (p->pLimit) {
        limit = sqlite3ExprToSql(p, p->pLimit->pLeft, flags, dohsql_var_to_sql, pParamsOut);
        if (!limit)
            goto done;
        if (p->pLimit->pRight) {
            offset = sqlite3ExprToSql(p, p->pLimit->pRight, flags, dohsql_var_to_sql, pParamsOut);
            if (!offset)
                goto done;
        } else if (extraRows) {
            extra = sqlite3ExprToSql(p, extraRows, flags, dohsql_var_to_sql, pParamsOut);
            if (!extra)
                goto done;
        }
    }

    /* as the legacy converter: a sub-query returns the rows of the offset too */
    ob = orderby ? " oRDeR By " : "";
    obs = orderby ? orderby : "";
    if (!p->pLimit) {
        select = sqlite3_mprintf("%s%s%s", core, ob, obs);
    } else if (offset) {
        select = sqlite3_mprintf("%s%s%s "
                                 "LiMit (CaSe wHeN (%s)<0 THeN (%s) eLSe ((%s) + "
                                 "(CaSe wHeN (%s)<0 THeN 0 eLSe (%s) eND)"
                                 ") eND) oFFSeT (%s)",
                                 core, ob, obs, limit, limit, limit, offset, offset, offset);
    } else if (!extra) {
        select = sqlite3_mprintf("%s%s%s LiMit %s", core, ob, obs, limit);
    } else {
        select = sqlite3_mprintf("%s%s%s LiMit (CaSe wHeN (%s)<0 THeN "
                                 "(%s) "
                                 "eLSe ((%s) + "
                                 "(CaSe wHeN (%s)<0 THeN 0 eLSe (%s) eND)"
                                 ") eND)",
                                 core, ob, obs, limit, limit, limit, extra, extra);
    }

done:
    sqlite3_free(extra);
    sqlite3_free(offset);
    sqlite3_free(limit);
    sqlite3_free(orderby);
    sqlite3_free(core);
    return select;
}

/*
 * dohsql_select_to_sql_check: run the converter dohsql does not use too, and
 * report how its sub-query differs.  1: whether it runs in parallel, its bound
 * parameters and ORDER BY directions; 2: also the SQL, both texts parsed again
 * and shown in a canonical form.
 */
int gbl_dohsql_select_to_sql_check = 0;
int64_t gbl_dohsql_check_diffs[DOHSQL_CHECK_NKINDS]; /* by kind: parallel, params, order, sql */

static const char *const check_kind_str[DOHSQL_CHECK_NKINDS] = {"parallel", "params", "order", "sql"};

/* the SELECT of zSql, resolved and shown canonically (sqlite3_malloc()ed), or NULL */
static char *canonical_sql(sqlite3 *db, const char *zSql)
{
    int wasPrepareOnly = (db->flags & SQLITE_PrepareOnly) != 0;
    char *zCanon = NULL;
    Parse sParse;

    db->flags |= SQLITE_PrepareOnly;
    sqlite3ParseObjectInit(&sParse, db);
    sParse.prepFlags = SQLITE_PREPARE_ONLY;
    sParse.showSqlOnly = 1;
    if (sqlite3RunParser(&sParse, zSql) == SQLITE_OK && sParse.nErr == 0) {
        zCanon = sParse.zShowSql;
        sParse.zShowSql = NULL;
    }
    if (!wasPrepareOnly)
        db->flags &= ~SQLITE_PrepareOnly;
    if (sParse.pVdbe) {
        sqlite3VdbeFinalize(sParse.pVdbe);
        sParse.pVdbe = NULL;
    }
    sqlite3DbFree(db, sParse.zErrMsg);
    sqlite3ParseObjectReset(&sParse);
    return zCanon;
}

/* same bound parameters, in any order */
static int same_params(const struct params_info *a, const struct params_info *b)
{
    int na = a ? a->nparams : 0, nb = b ? b->nparams : 0;
    if (na != nb)
        return 0;
    if (na == 0)
        return 1;
    char *used = calloc(nb, 1);
    if (!used)
        return 1; /* no memory to tell: not a difference */
    int same = 1;
    for (int i = 0; i < na && same; i++) {
        int j;
        for (j = 0; j < nb; j++) {
            if (!used[j] && a->params[i].pos == b->params[j].pos &&
                strcmp(a->params[i].name ? a->params[i].name : "", b->params[j].name ? b->params[j].name : "") == 0)
                break;
        }
        if (j == nb)
            same = 0;
        else
            used[j] = 1;
    }
    free(used);
    return same;
}

static void check_report(int kind, const char *what, const char *mname, const char *msql, const char *sname,
                         const char *ssql)
{
    static int64_t last_sec;
    static int nlogged;
    int64_t now = comdb2_time_epoch();

    ATOMIC_ADD64(gbl_dohsql_check_diffs[kind], 1);
    /* at most 10 a second */
    if (now != last_sec) {
        last_sec = now;
        nlogged = 0;
    }
    if (nlogged++ >= 10)
        return;
    struct sql_thread *thd = pthread_getspecific(query_info_key);
    logmsg(LOGMSG_WARN, "dohsql converter check: %s differs (%s): query \"%s\" %s \"%s\" %s \"%s\"\n",
           check_kind_str[kind], what, (thd && thd->clnt && thd->clnt->sql) ? thd->clnt->sql : "", mname,
           msql ? msql : "(not parallel)", sname, ssql ? ssql : "(not parallel)");
}

/* the sub-query node->sql of p was built by the converter dohsql uses; compare the other one's */
static void check_converters(Vdbe *v, Select *p, Expr *extraRows, dohsql_node_t *node, int order_size,
                             const int *order_dir, int is_union)
{
    const char *mname = gbl_dohsql_select_to_sql ? "select_to_sql" : "legacy";
    const char *sname = gbl_dohsql_select_to_sql ? "legacy" : "select_to_sql";
    struct params_info *sparams = NULL;
    int s_order_size = 0;
    int *s_order_dir = NULL;
    char *ssql;

    ssql = gbl_dohsql_select_to_sql
               ? sqlite_struct_to_string(v, p, extraRows, &s_order_size, &s_order_dir, &sparams, is_union)
               : select_to_sql(v, p, extraRows, &s_order_size, &s_order_dir, &sparams, is_union);

    if (!node->sql != !ssql) {
        check_report(DOHSQL_CHECK_PARALLEL, "in parallel with one converter only", mname, node->sql, sname, ssql);
    } else if (node->sql) {
        if (!same_params(node->params, sparams))
            check_report(DOHSQL_CHECK_PARAMS, "bound parameters", mname, node->sql, sname, ssql);
        if (p->pOrderBy && (order_size != s_order_size || !order_dir || !s_order_dir ||
                            memcmp(order_dir, s_order_dir, order_size * sizeof(int)) != 0))
            check_report(DOHSQL_CHECK_ORDER, "ORDER BY directions", mname, node->sql, sname, ssql);
        if (gbl_dohsql_select_to_sql_check >= 2) {
            char *mcanon = canonical_sql(v->db, node->sql);
            char *scanon = canonical_sql(v->db, ssql);
            if (!mcanon || !scanon || strcmp(mcanon, scanon) != 0)
                check_report(DOHSQL_CHECK_SQL, !mcanon || !scanon ? "a sub-query does not parse" : "canonical SQL",
                             mname, mcanon ? mcanon : node->sql, sname, scanon ? scanon : ssql);
            sqlite3_free(mcanon);
            sqlite3_free(scanon);
        }
    }

    sqlite3_free(ssql);
    if (sparams) {
        free(sparams->params);
        free(sparams);
    }
    free(s_order_dir);
}

struct ast_node {
    enum ast_type op;
    void *obj;
};
typedef struct ast_node ast_node_t;

#define AST_STACK_INIT 10
struct ast {
    ast_node_t *stack;
    int nused;
    int nalloc;
    int unsupported;
};

ast_t *ast_init(Parse *pParse, const char *caller)
{
    ast_t *ast;

    if (pParse->ast)
        return pParse->ast->unsupported ? NULL : pParse->ast;

    if (gbl_dohast_verbose)
        logmsg(LOGMSG_USER, "TTT: %p %s from %s\n", (void *)pthread_self(), __func__, caller);

    if (!sqlite3IsToplevel(pParse)) {
        ast = ast_init(sqlite3ParseToplevel(pParse), __func__);
        if (ast)
            ast->unsupported = 1;
        return NULL;
    }

    ast = calloc(1, sizeof(ast_t));
    if (!ast)
        return NULL;
    ast->nalloc = AST_STACK_INIT;
    ast->stack = calloc(ast->nalloc, sizeof(ast_node_t));
    if (!ast->stack) {
        free(ast);
        ast = NULL;
    }

    return pParse->ast = ast;
}

void ast_destroy(ast_t **past, sqlite3 *db)
{
    int i;
    ast_t *ast = *past;

    *past = NULL;
    for (i = 0; i < ast->nused; i++) {
        if (ast->stack[i].obj) {
            switch (ast->stack[i].op) {
            case AST_TYPE_SELECT:
            case AST_TYPE_UNION: {
                node_free((dohsql_node_t **)&ast->stack[i].obj, db);
                break;
            }
            }
        }
    }
    free(ast->stack);
    free(ast);
}

static dohsql_node_t *gen_oneselect(Vdbe *v, Select *p, Expr *extraRows,
                                    int *order_size, int **order_dir,
                                    int is_union)
{
    dohsql_node_t *node;
    Select *prior = p->pPrior;
    Select *next = p->pNext;

    p->selFlags |= SF_ASTIncluded;

    node = (dohsql_node_t *)calloc(1, sizeof(dohsql_node_t));
    if (!node)
        return NULL;

    if (!order_size) {
        order_size = &node->order_size;
        order_dir = &node->order_dir;
    }

    node->type = AST_TYPE_SELECT;
    p->pPrior = p->pNext = NULL;
    node->sql = gbl_dohsql_select_to_sql
                    ? select_to_sql(v, p, extraRows, order_size, order_dir, &node->params, is_union)
                    : sqlite_struct_to_string(v, p, extraRows, order_size, order_dir, &node->params, is_union);
    if (gbl_dohsql_select_to_sql_check)
        check_converters(v, p, extraRows, node, *order_size, *order_dir, is_union);
    p->pPrior = prior;
    p->pNext = next;

    node->ncols = p->pEList->nExpr;

    if (!node->sql) {
        if (node->params) {
            free(node->params->params);
            free(node->params);
        }
        free(node->order_dir);
        free(node);
        node = NULL;
    }

    return node;
}

static void node_free(dohsql_node_t **pnode, sqlite3 *db)
{
    dohsql_node_t *node = *pnode;
    int i;

    /* children */
    for (i = 0; i < node->nnodes && node->nodes[i]; i++) {
        node_free(&node->nodes[i], db);
    }

    /* params */
    if ((*pnode)->params) {
        free((*pnode)->params->params);
        free((*pnode)->params);
    }

    /* current node */
    if ((*pnode)->sql) {
        sqlite3_free((*pnode)->sql);
    }
    if ((*pnode)->order_dir) {
        free((*pnode)->order_dir);
    }
    free(*pnode);
    *pnode = NULL;
}

static dohsql_node_t *gen_union(Vdbe *v, Select *p, int span)
{
    dohsql_node_t *node;
    dohsql_node_t **psub;
    Select *crt;
    Expr *pLimitNoOffset = NULL;
    Expr *pLimit = NULL;
    Expr *pOffset = NULL;

    assert(p->op == TK_ALL && span > 1);

    node = (dohsql_node_t *)calloc(1, sizeof(dohsql_node_t) +
                                          span * sizeof(void *));
    if (!node)
        return NULL;

    node->type = AST_TYPE_UNION;
    node->nodes = (dohsql_node_t **)(node + 1);
    node->nnodes = span;
    node->ncols = p->pEList->nExpr;

    psub = node->nodes;

    pLimit = p->pLimit;
    pOffset = p->pLimit ? p->pLimit->pRight : NULL;

    /* syntax errors */
    crt = p->pPrior;
    while (crt) {
        /* no limit in the middle */
        if (crt->pLimit)
            return NULL;
        /* no order by in the middle */
        if (crt->pOrderBy)
            return NULL;
        crt = crt->pPrior;
    }

    crt = p;
    if (crt->pPrior) {
        if (pLimit && pLimit->pRight) {
            Expr *pSavedRight = pLimit->pRight;
            pLimit->pRight = 0;
            pLimitNoOffset = sqlite3ExprDup(v->db, pLimit, 0);
            pLimit->pRight = pSavedRight;
        } else {
            pLimitNoOffset = pLimit;
        }

        /* go from left to right */
        while (crt->pPrior) {
            assert(crt == p || !crt->pLimit); /* can "restore" to NULL? */
            crt->pLimit = pLimitNoOffset;
            crt = crt->pPrior;
        }
        crt->pLimit = pLimit; /* we need this in the head */
    }

    /* generate queries */
    while (crt) {
        assert(crt == p || !crt->pOrderBy); /* can "restore" to NULL? */
        crt->pOrderBy = p->pOrderBy;
        *psub = gen_oneselect(v, crt, pOffset, &node->order_size,
                              &node->order_dir, 1);
        crt->pLimit = NULL;
        if (crt != p)
            crt->pOrderBy = NULL;

        if (!(*psub)) {
            node_free(&node, v->db);
            goto done;
        }
        if (psub != node->nodes) {
            char *tmp =
                sqlite3_mprintf("%s uNioN aLL %s", (*psub)->sql, node->sql);
            sqlite3_free(node->sql);
            node->sql = tmp;
            if (!tmp) {
                node_free(&node, v->db);
                goto done;
            }
        } else {
            node->sql = sqlite3_mprintf("%s", (*psub)->sql);
        }
        crt = crt->pNext;
        psub++;
    }
done:
    crt = p;
    while (crt) {
        crt->pLimit = NULL;
        crt = crt->pPrior;
    }
    p->pLimit = pLimit;

    if (pLimitNoOffset != NULL && pLimitNoOffset != pLimit) {
        sqlite3ExprDelete(v->db, pLimitNoOffset);
    }

#ifdef SQLITE_DEBUG
    crt = p;
    while (crt->pPrior) {
        if (crt->pLimit) {
            logmsg(LOGMSG_DEBUG,
                   "%s: Select %p has Limit %p, orig %p, no offset %p\n",
                   __func__, crt, crt->pLimit, pLimit, pLimitNoOffset);
        }
        crt = crt->pPrior;
    }
#endif

    return node;
}

static int skip_tables(Select *p)
{
    int i;
    int j;
    char *ignored[] = {"comdb2_", "sqlite_", NULL};
    int lens[] = {7, 7, 0};

    for (i = 0; i < p->pSrc->nSrc; i++) {
        if (!p->pSrc->a[i].zName)
            continue; /* skip subqueries */
        j = 0;
        while (ignored[j]) {
            if (strncasecmp(p->pSrc->a[i].zName, ignored[j], lens[j]) == 0)
                return 1;
            j++;
        }
    }
    return 0;
}

static dohsql_node_t *gen_select(Vdbe *v, Select *p)
{
    Select *crt;
    int span = 0;
    dohsql_node_t *ret = NULL;
    int not_recognized = 0;

    if (!p)
        return NULL;

    /* mark everything done, either way or another */
    crt = p;
    while (crt) {
        crt->selFlags |= SF_ASTIncluded;
        span++;
        /* only handle union all */
        if ((crt->op != TK_SELECT && crt->op != TK_ALL) || crt->recording)
            not_recognized = 1;

        /* skip certain tables */
        if (skip_tables(crt))
            not_recognized = 1;

        crt = crt->pPrior;
    }

    /* no with, joins or subqueries */
    if (not_recognized || p->pSrc->nSrc == 0 /*with*/ ||
        /*p->pSrc->nSrc > 1 joins || */ p->pSrc->a->fg.isSubquery /*subquery*/ ||
        (span == 1 &&
         p->op == TK_ALL) /* insert rowset which links values on pNext */
    )
        return NULL;

    if (p->op == TK_SELECT) {
        ret = gen_oneselect(v, p, NULL, NULL, NULL, 0);
        if (ret) {
            /* single query case, can we push this remotely? */
            int i;
            const char *remoteDb = "";
            int remoteIdb = 0;
            for (i = 0; i < p->pSrc->nSrc; i++) {
                SrcItem *item = &p->pSrc->a[i];
                if (!item->pSTab) {
                    /* no table data source */
                    continue;
                }
                if (item->pSTab->iDb <= 1) {
                    /* local table */
                    remoteIdb = 0;
                    break;
                }
                if (remoteIdb && remoteIdb != item->pSTab->iDb) {
                    /* join of two remote tables, we could
                     * push to one of them, but for now lets
                     * run join locally
                     */
                    remoteIdb = 0;
                    break;
                }
                remoteIdb = item->pSTab->iDb;
                remoteDb = v->db->aDb[remoteIdb].zDbSName;
            }
            if (remoteIdb) {
                if (gbl_dohast_verbose)
                    logmsg(LOGMSG_USER, "We can push remotely to %d %s db %p\n",
                           remoteIdb, remoteDb, v->db);
                ret->remotedb = remoteIdb;
            }
        }
    } else
        ret = gen_union(v, p, span);

    return ret;
}

int ast_push(ast_t *ast, enum ast_type op, Vdbe *v, void *obj)
{
    int ignore = 0;

    if (gbl_dohast_disable)
        return 0;

    if (dohsql_is_parallel_shard())
        return 0;

    if (ast->nused >= ast->nalloc) {
        ast->stack = realloc(ast->stack, (ast->nalloc + AST_STACK_INIT) *
                                             sizeof(ast->stack[0]));
        if (!ast->stack)
            return -1;
        bzero(&ast->stack[ast->nalloc], AST_STACK_INIT * sizeof(ast->stack[0]));
        ast->nalloc += AST_STACK_INIT;
    }

    switch (op) {
    case AST_TYPE_SELECT: {
        Select *p = (Select *)obj;

        if ((p->selFlags & SF_ASTIncluded) == 0) {
            ast->stack[ast->nused].op = op;
            ast->stack[ast->nused].obj = gen_select(v, p);
            ast->nused++;
        } else {
            ignore = 1;
        }
        break;
    }
    default: {
        ast->stack[ast->nused].op = op;
        ast->stack[ast->nused].obj = obj;
        ast->nused++;
        break;
    }
    }

    if (gbl_dohast_verbose && !ignore) {
        ast_print(ast);
    }

    return 0;
}

int ast_pop(ast_t *ast, ast_node_t **pnode)
{
    if (ast->nused > 0) {
        ast->nused--;
        *pnode = &ast->stack[ast->nused];
    } else
        return -1;

    return ast->nused;
}

const char *ast_type_str(enum ast_type type)
{
    switch (type) {
    case AST_TYPE_SELECT:
        return "SELECT";
    case AST_TYPE_INSERT:
        return "INSERT";
    case AST_TYPE_IN:
        return "IN_SELECT";
    case AST_TYPE_DELETE:
        return "DELETE";
    case AST_TYPE_UPDATE:
        return "UPDATE";
    default:
        return "INVALID";
    }
}

const char *ast_param_str(enum ast_type type, void *obj)
{
    switch (type) {
    case AST_TYPE_SELECT:
        return obj ? ((dohsql_node_t *)obj)->sql : "NULL";
    case AST_TYPE_INSERT:
        return "()";
    case AST_TYPE_IN:
        return "()";
    case AST_TYPE_DELETE:
        return "()";
    case AST_TYPE_UPDATE:
        return "()";
    default:
        return "INVALID";
    }
}

void ast_print(ast_t *ast)
{
    int i;
    if (gbl_dohast_verbose) {
        logmsg(LOGMSG_USER, "AST: [%d]\n", ast->nused);
        for (i = 0; i < ast->nused; i++)
            logmsg(LOGMSG_USER, "\t %d. %s \"%s\"\n", i,
                    ast_type_str(ast->stack[i].op),
                    ast_param_str(ast->stack[i].op, ast->stack[i].obj));
    }
}

extern int comdb2IsPrepareOnly(Parse*);

int comdb2_check_parallel(Parse *pParse)
{
    if (comdb2IsPrepareOnly(pParse))
        return 0;

    ast_t *ast = pParse->ast;
    dohsql_node_t *node;
    int i;

    /* the query's shape first: can it run in parallel at all? */
    if (ast && ast->unsupported)
        return 0;

    if (ast->nused > 1)
        return 0;

    if (ast->stack[0].op != AST_TYPE_SELECT)
        return 0;
    if (!ast->stack[0].obj)
        return 0;

    node = (dohsql_node_t *)ast->stack[0].obj;

    /*
     * The query could run in parallel; can this execution of it?  Not when
     * parallel sql is off for this client, or when sqlite3_step() re-prepares
     * the statement (for new bound values): a re-prepare keeps the
     * statement's single-threaded plan.  Such a statement is not cached, so
     * that its next execution decides again; the statement cache is per sql
     * thread, shared by clients that may run it in parallel.
     *
     * With dohsql_disable on, no query runs in parallel, so the plan is
     * cached.  Turning dohsql_disable off leaves those plans in the statement
     * caches, and their queries run single-threaded until the plans are
     * evicted.
     */
    if (gbl_dohsql_disable)
        return 0;
    if (has_parallel_sql(NULL) == 0 || pParse->pReprepare) {
        if (node->type == AST_TYPE_UNION)
            pParse->noStmtCache = 1;
        return 0;
    }

    if (pParse->explain) {
        if (pParse->explain == 3)
            explain_distribution(node);
        return 0;
    }

    if (node->type == AST_TYPE_SELECT) {
        if (gbl_dohast_verbose)
            logmsg(LOGMSG_USER, "%p Single query \"%s\"\n", (void *)pthread_self(), node->sql);
        return 0;
    }

    if (node->type == AST_TYPE_UNION) {
        _save_params(pParse, node);

        if (gbl_dohast_verbose) {
            logmsg(LOGMSG_USER, "%p Parallelizable union %d threads:\n", (void *)pthread_self(), node->nnodes);
            for (i = 0; i < node->nnodes; i++) {
                logmsg(LOGMSG_USER, "\t Thread %d: \"%s\"\n", i + 1,
                       node->nodes[i]->sql);
                if (node->nodes[i]->params) {
                    logmsg(LOGMSG_USER, "\t\t Params %d:\n",
                           node->nodes[i]->params->nparams);
                    for (int j = 0; j < node->nodes[i]->params->nparams; j++) {
                        logmsg(LOGMSG_USER, "\t\t\t %d \"%s\" %d\n", j + 1,
                               node->nodes[i]->params->params[j].name,
                               node->nodes[i]->params->params[j].pos);
                    }
                }
            }
        }

        if (!pParse->explain) {
            if (dohsql_distribute(node)) {
                /* could not distribute it now (no threads, ...): decide again next run */
                pParse->noStmtCache = 1;
                return 0;
            }
            return 1;
        } else {
            pParse->explain = 2;
        }
    }
    return 0;
}

ast_node_t *_get_ast_node(Parse *pParse)
{
    if (comdb2IsPrepareOnly(pParse))
        return NULL;

    if (pParse->explain)
        return NULL;

    ast_t *ast = pParse->ast;

    if (ast && ast->unsupported)
        return NULL;
    if (!ast->stack[0].obj)
        return NULL;

    return ast->stack;
}

/* table owning btree "tnum" (table or index root page) in "pSchema" */
static Table *_find_table_by_tnum(Schema *pSchema, int tnum)
{
    for (HashElem *e = sqliteHashFirst(&pSchema->tblHash); e; e = sqliteHashNext(e)) {
        Table *pTab = sqliteHashData(e);
        if (pTab->tnum == tnum)
            return pTab;
        for (Index *pIdx = pTab->pIndex; pIdx; pIdx = pIdx->pNext)
            if (pIdx->tnum == tnum)
                return pTab;
    }
    return NULL;
}

/**
 * A pushed statement runs entirely on the remote db, so the remote cursors
 * never check the connection's remote access control (SET REMOTE); check
 * here every remote table the statement opens, with the rights the cursors
 * would require. Write statements cannot fall back to local execution,
 * since the remote transaction only supports pushed writes, so deny instead.
 * "how" is added to the rights required by write cursors.
 * Returns -1 and sets a parse error if access is denied, 0 otherwise
 *
 */
static int _push_access_check(Parse *pParse, int how)
{
    GET_CLNT;
    sqlite3 *db = pParse->db;
    Vdbe *v = pParse->pVdbe;
    char err[256];

    if (!clnt->fdb_state.access || !v)
        return 0;

    for (int i = 0; i < v->nOp; i++) {
        VdbeOp *pOp = &v->aOp[i];
        int type;

        switch (pOp->opcode) {
        case OP_OpenRead:
        case OP_OpenRead_Record:
        case OP_ReopenIdx:
            type = ACCESS_REMOTE_READ;
            break;
        case OP_OpenWrite:
            type = ACCESS_REMOTE_WRITE | how;
            break;
        default:
            continue;
        }

        if (pOp->p3 <= 1 || pOp->p3 >= db->nDb)
            continue; /* local */

        Table *pTab = NULL;
        if (!(pOp->p5 & OPFLAG_P2ISREG))
            pTab = _find_table_by_tnum(db->aDb[pOp->p3].pSchema, pOp->p2);
        if (!pTab) {
            sqlite3ErrorMsg(pParse, "access denied to unresolved table in %s", db->aDb[pOp->p3].zDbSName);
            return -1;
        }

        if (fdb_push_access_check(clnt, db->aDb[pOp->p3].zDbSName, pTab->zName, type, err, sizeof(err))) {
            sqlite3ErrorMsg(pParse, "%s", err);
            return -1;
        }
    }
    return 0;
}

int comdb2_check_push_remote(Parse *pParse)
{
    if (has_parallel_sql(NULL) == 0)
        return 0;

    ast_node_t * anode = _get_ast_node(pParse);
    if (!anode)
        return 0;

    if (anode->op != AST_TYPE_SELECT)
        return 0;

    if (pParse->ast->nused > 1)
        return 0;

    dohsql_node_t *node = (dohsql_node_t*)anode->obj;

    if (node->remotedb > 1) {
        if (_push_access_check(pParse, 0))
            return 0;
        if (!fdb_push_setup(pParse, node))
            return 1;
    }

    return 0;
}

int comdb2_check_push_remote_write(Parse *pParse)
{
    ast_node_t *anode = _get_ast_node(pParse);
    if (!anode)
        return 0;

    if (anode->op != AST_TYPE_INSERT && anode->op != AST_TYPE_DELETE && anode->op != AST_TYPE_UPDATE)
        return 0;

    Table *pTab = (Table*)anode->obj;
    if (!pTab)
        return 0;

    if (pTab->iDb > 1) {
        /* update/delete also move the write cursors, which requires read */
        if (_push_access_check(pParse, (anode->op != AST_TYPE_INSERT) ? ACCESS_REMOTE_READ : 0))
            return 0;
        if (!fdb_push_write_setup(pParse, anode->op, pTab))
            return 1;
    }
    return 0;
}

static int _exprCallback(Walker *pWalker, Expr *pExpr)
{
    switch (pExpr->op) {
    case TK_COLUMN:
        if (pWalker->pParse)
            return WRC_Abort;
        pWalker->pParse = (Parse *)pExpr->y.pTab;
    case TK_PLUS:
    case TK_MINUS:
    case TK_INTEGER:
    case TK_STRING:
        return WRC_Continue;
    case TK_FUNCTION:
        if (strcasecmp(pExpr->u.zToken, "comdb2_ctxinfo") == 0) {
            return WRC_Continue;
        }
        return WRC_Abort;
    case TK_AGG_FUNCTION:
        if (strcasecmp(pExpr->u.zToken, "count") == 0) {
            return WRC_Continue;
        }
        /* fallthrough */
    default:
        return WRC_Abort;
    }
}

static int _selectCallback(Walker *pWalker, Select *pSelect)
{
    return WRC_Continue;
}

static char *_gen_col_expr(Vdbe *v, Expr *expr, SrcList *srcs,
                           struct params_info **pParamsOut)
{
    Walker w = {0};

    w.pParse = NULL;
    w.xExprCallback = _exprCallback;
    w.xSelectCallback = _selectCallback;
    if (sqlite3WalkExpr(&w, expr) != WRC_Continue)
        return NULL;

    return sqlite3ExprDescribeParams(v, expr, pParamsOut, srcs);
}

static void _save_params(Parse *pParse, dohsql_node_t *node)
{
    Vdbe *v = pParse->db->pVdbe;
    if (!v)
        return;

    if (gbl_dohast_verbose) {
        logmsg(LOGMSG_USER, "%p Caching bound parameters length %p\n", (void *)pthread_self(), v->pVList);
        sqlite3VListPrint(LOGMSG_USER, v->pVList);
    }

    node->nparams = sqlite3_bind_parameter_count((sqlite3_stmt *)v);
    /* we don't really need node->params for parent union at this point */
}
