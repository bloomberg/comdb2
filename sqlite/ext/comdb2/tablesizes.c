/*
   Copyright 2020 Bloomberg Finance L.P.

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

/*
**
** Vtables interface for Schema Tables.
**
** Though this is technically an extension, currently it must be
** built as part of SQLITE_CORE, as comdb2 does not support
** run time extensions at this time.
**
** For a little while we had to use our own "fake" tables, because
** eponymous system tables did not exist. Now that they do, we
** have moved schema tables to their own extension.
**
** We have piggy backed off of SQLITE_BUILDING_FOR_COMDB2 here, though
** a new #define would also suffice.
*/
#if (!defined(SQLITE_CORE) || defined(SQLITE_BUILDING_FOR_COMDB2)) \
    && !defined(SQLITE_OMIT_VIRTUALTABLE)

#if defined(SQLITE_BUILDING_FOR_COMDB2) && !defined(SQLITE_CORE)
# define SQLITE_CORE 1
#endif

#include <stdlib.h>
#include <string.h>

#include <bdb_api.h>
#include <bdb_int.h>
#include <sql.h>
#include <comdb2.h>
#include <comdb2systbl.h>
#include <comdb2systblInt.h>

#include <disttxn.h>

extern int gbl_tablesizes_include_timepartitions;

/* Accumulated size of all the shards of a time partition */
typedef struct systbl_tblsize_tpt systbl_tblsize_tpt;
struct systbl_tblsize_tpt {
  char *name;                /* time partition name */
  sqlite3_int64 bytes;       /* sum of the shard sizes */
  int allowed;               /* user has READ access to the partition */
};

/* systbl_tblsize_cursor is a subclass of sqlite3_vtab_cursor which
** serves as the underlying cursor to enumerate the rows in this
** vtable. As of now the only thing this cursor reports is the size of
** the table.
**
** Rows [0, num_dbs) are the regular tables; time partition shards are
** not reported individually, but their sizes are accumulated per time
** partition while walking the tables. The time partitions are reported
** at the end of the scan, as rows [num_dbs, num_dbs + nTpts).
*/
typedef struct systbl_tblsize_cursor systbl_tblsize_cursor;
struct systbl_tblsize_cursor {
  sqlite3_vtab_cursor base;  /* Base class - must be first */
  sqlite3_int64 iRowid;      /* The rowid */
  systbl_tblsize_tpt *aTpts; /* time partitions found so far */
  int nTpts;                 /* number of entries in aTpts */
  int nAlloc;                /* allocated entries in aTpts */
};

static void systblTblSizeResetTpts(systbl_tblsize_cursor *pCur){
  int i;
  for(i=0; i<pCur->nTpts; i++){
    free(pCur->aTpts[i].name);
  }
  pCur->nTpts = 0;
}

/*
** Add the size of a shard to the total of its time partition.
*/
static int systblTblSizeAddShard(systbl_tblsize_cursor *pCur,
                                 struct dbtable *pDb){
  struct sql_thread *thd;
  systbl_tblsize_tpt *pTpt = NULL;
  int bdberr;
  int i;

  for(i=0; i<pCur->nTpts; i++){
    if( strcmp(pCur->aTpts[i].name, pDb->timepartition_name)==0 ){
      pTpt = &pCur->aTpts[i];
      break;
    }
  }

  if( pTpt==NULL ){
    if( pCur->nTpts==pCur->nAlloc ){
      int n = pCur->nAlloc ? 2*pCur->nAlloc : 16;
      systbl_tblsize_tpt *a = realloc(pCur->aTpts, n*sizeof(*a));
      if( a==NULL ) return SQLITE_NOMEM;
      pCur->aTpts = a;
      pCur->nAlloc = n;
    }
    pTpt = &pCur->aTpts[pCur->nTpts];
    pTpt->name = strdup(pDb->timepartition_name);
    if( pTpt->name==NULL ) return SQLITE_NOMEM;
    pTpt->bytes = 0;
    thd = pthread_getspecific(query_info_key);
    pTpt->allowed = bdb_check_user_tbl_access(thedb->bdb_env,
                                              thd->clnt->current_user.name,
                                              pTpt->name, ACCESS_READ,
                                              &bdberr)==0;
    pCur->nTpts++;
  }

  if( pTpt->allowed ){
    pTpt->bytes += (sqlite3_int64)calc_table_size(pDb, 0);
  }
  return SQLITE_OK;
}

/*
** Position the cursor on the first reportable row at or after iRowid.
** Shards are skipped, with their sizes added to their time partition
** totals, which are reported after all the regular tables.
*/
static int systblTblSizeAdvance(systbl_tblsize_cursor *pCur){
  struct sql_thread *thd = pthread_getspecific(query_info_key);
  struct dbtable *pDb;
  int bdberr;
  int rc;

  while( pCur->iRowid < thedb->num_dbs ){
    pDb = thedb->dbs[pCur->iRowid];
    /* skip undecided 2pc ddl tables as sqlite_master does */
    if( !disttxn_ddl_table_pending(pDb->tablename) ){
      if( pDb->timepartition_name ){
        if( gbl_tablesizes_include_timepartitions ){
          rc = systblTblSizeAddShard(pCur, pDb);
          if( rc!=SQLITE_OK ) return rc;
        }
      }else if( bdb_check_user_tbl_access(thedb->bdb_env,
                                          thd->clnt->current_user.name,
                                          pDb->tablename, ACCESS_READ,
                                          &bdberr)==0 ){
        return SQLITE_OK;
      }
    }
    pCur->iRowid++;
  }

  /* done with the tables, report the time partitions */
  while( pCur->iRowid < thedb->num_dbs + pCur->nTpts &&
         !pCur->aTpts[pCur->iRowid - thedb->num_dbs].allowed ){
    pCur->iRowid++;
  }
  return SQLITE_OK;
}

static int systblTblSizeConnect(
  sqlite3 *db,
  void *pAux,
  int argc,
  const char *const*argv,
  sqlite3_vtab **ppVtab,
  char **pErr
){
  sqlite3_vtab *pNew;
  int rc;

/* Column numbers */
#define STTS_TABLE     0
#define STTS_SIZE      1

  rc = sqlite3_declare_vtab(
    db, "CREATE TABLE comdb2_tablesizes(tablename, bytes)");
  if( rc==SQLITE_OK ){
    pNew = *ppVtab = sqlite3_malloc( sizeof(*pNew) );
    if( pNew==0 ) return SQLITE_NOMEM;
    memset(pNew, 0, sizeof(*pNew));
  }
  return rc;
}

/*
** Destructor for sqlite3_vtab objects.
*/
static int systblTblSizeDisconnect(sqlite3_vtab *pVtab){
  sqlite3_free(pVtab);
  return SQLITE_OK;
}

/*
** Constructor for systbl_tblsize_cursor objects.
*/
static int systblTblSizeOpen(sqlite3_vtab *p, sqlite3_vtab_cursor **ppCursor){
  systbl_tblsize_cursor *pCur;

  pCur = sqlite3_malloc( sizeof(*pCur) );
  if( pCur==0 ) return SQLITE_NOMEM;
  memset(pCur, 0, sizeof(*pCur));
  *ppCursor = &pCur->base;

  return SQLITE_OK;
}

/*
** Destructor for systbl_tblsize_cursor.
*/
static int systblTblSizeClose(sqlite3_vtab_cursor *cur){
  systbl_tblsize_cursor *pCur = (systbl_tblsize_cursor*)cur;
  systblTblSizeResetTpts(pCur);
  free(pCur->aTpts);
  sqlite3_free(cur);
  return SQLITE_OK;
}

/*
** Advance to the next table name from thedb, or the next time partition.
*/
static int systblTblSizeNext(sqlite3_vtab_cursor *cur){
  systbl_tblsize_cursor *pCur = (systbl_tblsize_cursor*)cur;
  pCur->iRowid++;
  return systblTblSizeAdvance(pCur);
}

/*
** Return the table name for the current row.
*/
static int systblTblSizeColumn(
  sqlite3_vtab_cursor *cur,
  sqlite3_context *ctx,
  int i
){
  systbl_tblsize_cursor *pCur = (systbl_tblsize_cursor*)cur;

  if( pCur->iRowid >= thedb->num_dbs ){
    systbl_tblsize_tpt *pTpt = &pCur->aTpts[pCur->iRowid - thedb->num_dbs];
    switch( i ){
      case STTS_TABLE: {
        sqlite3_result_text(ctx, pTpt->name, -1, NULL);
        break;
      }
      case STTS_SIZE: {
        sqlite3_result_int64(ctx, pTpt->bytes);
        break;
      }
    }
    return SQLITE_OK;
  }

  struct dbtable *pDb = thedb->dbs[pCur->iRowid];
  char *x = pDb->tablename;

  switch( i ){
    case STTS_TABLE: {
      sqlite3_result_text(ctx, x, -1, NULL);
      break;
    }
    case STTS_SIZE: {
      calc_table_size(pDb, 0);
      sqlite3_result_int64(ctx, (sqlite3_int64)pDb->totalsize);
      break;
    }
  }
  return SQLITE_OK;
}

/*
** Return the rowid for the current row. The rowid is the just the
** index of this table into the db array, or num_dbs plus the index of
** the time partition in the accumulated list.
*/
static int systblTblSizeRowid(sqlite3_vtab_cursor *cur, sqlite_int64 *pRowid){
  systbl_tblsize_cursor *pCur = (systbl_tblsize_cursor*)cur;

  *pRowid = pCur->iRowid;
  return SQLITE_OK;
}

/*
** Return TRUE if the cursor has been moved off of the last row of output.
*/
static int systblTblSizeEof(sqlite3_vtab_cursor *cur){
  systbl_tblsize_cursor *pCur = (systbl_tblsize_cursor*)cur;

  return pCur->iRowid >= thedb->num_dbs + pCur->nTpts;
}

/*
** This method is called to "rewind" the series_cursor object back
** to the first row of output.  This method is always called at least
** once prior to any call to xColumn() or xRowid() or xEof().
*/
static int systblTblSizeFilter(
  sqlite3_vtab_cursor *pVtabCursor,
  int idxNum, const char *idxStr,
  int argc, sqlite3_value **argv
){
  systbl_tblsize_cursor *pCur = (systbl_tblsize_cursor*)pVtabCursor;
  pCur->iRowid = 0;
  systblTblSizeResetTpts(pCur);
  return systblTblSizeAdvance(pCur);
}

/*
** There is no way to really take advantage of this at the moment.
** The output of this table is a mostly unordered list of strings.
*/
static int systblTblSizeBestIndex(
  sqlite3_vtab *tab,
  sqlite3_index_info *pIdxInfo
){
  return SQLITE_OK;
}

const sqlite3_module systblTblSizeModule = {
  0,                       /* iVersion */
  0,                       /* xCreate */
  systblTblSizeConnect,    /* xConnect */
  systblTblSizeBestIndex,  /* xBestIndex */
  systblTblSizeDisconnect, /* xDisconnect */
  0,                       /* xDestroy */
  systblTblSizeOpen,       /* xOpen - open a cursor */
  systblTblSizeClose,      /* xClose - close a cursor */
  systblTblSizeFilter,     /* xFilter - configure scan constraints */
  systblTblSizeNext,       /* xNext - advance a cursor */
  systblTblSizeEof,        /* xEof - check for end of scan */
  systblTblSizeColumn,     /* xColumn - read data */
  systblTblSizeRowid,      /* xRowid - read data */
  0,                       /* xUpdate */
  0,                       /* xBegin */
  0,                       /* xSync */
  0,                       /* xCommit */
  0,                       /* xRollback */
  0,                       /* xFindMethod */
  0,                       /* xRename */
  0,                       /* xSavepoint */
  0,                       /* xRelease */
  0,                       /* xRollbackTo */
  0,                       /* xShadowName */
  .access_flag = CDB2_ALLOW_ALL,
  .systable_lock_count = 1,
  .systable_locks = (const char *[]){ "comdb2_tables" }
};

#endif /* (!defined(SQLITE_CORE) || defined(SQLITE_BUILDING_FOR_COMDB2)) \
          && !defined(SQLITE_OMIT_VIRTUALTABLE) */
