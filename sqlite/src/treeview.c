/*
** 2015-06-08
**
** The author disclaims copyright to this source code.  In place of
** a legal notice, here is a blessing:
**
**    May you do good and not evil.
**    May you find forgiveness for yourself and forgive others.
**    May you share freely, never taking more than you give.
**
*************************************************************************
**
** This file contains C code to implement the TreeView debugging routines.
** These routines print a parse tree to standard output for debugging and
** analysis. 
**
** The interfaces in this file is only available when compiling
** with SQLITE_DEBUG.
*/
#include "sqliteInt.h"
#if defined(SQLITE_BUILDING_FOR_COMDB2) || defined(SQLITE_DEBUG)
#if defined(SQLITE_BUILDING_FOR_COMDB2)
#include "logmsg.h"
#endif /* defined(SQLITE_BUILDING_FOR_COMDB2) */

/*
** Add a new subitem to the tree.  The moreToFollow flag indicates that this
** is not the last item in the tree.
*/
static TreeView *sqlite3TreeViewPush(TreeView *p, u8 moreToFollow){
  if( p==0 ){
    p = sqlite3_malloc64( sizeof(*p) );
    if( p==0 ) return 0;
    memset(p, 0, sizeof(*p));
  }else{
    p->iLevel++;
  }
  assert( moreToFollow==0 || moreToFollow==1 );
  if( p->iLevel<sizeof(p->bLine) ) p->bLine[p->iLevel] = moreToFollow;
  return p;
}

/*
** Finished with one layer of the tree
*/
static void sqlite3TreeViewPop(TreeView *p){
  if( p==0 ) return;
  p->iLevel--;
  if( p->iLevel<0 ) sqlite3_free(p);
}

/*
** Generate a single line of output for the tree, with a prefix that contains
** all the appropriate tree lines
*/
static void sqlite3TreeViewLine(TreeView *p, const char *zFormat, ...){
  va_list ap;
  int i;
  StrAccum acc;
  char zBuf[500];
  sqlite3StrAccumInit(&acc, 0, zBuf, sizeof(zBuf), 0);
  if( p ){
    for(i=0; i<p->iLevel && i<sizeof(p->bLine)-1; i++){
      sqlite3_str_append(&acc, p->bLine[i] ? "|   " : "    ", 4);
    }
    sqlite3_str_append(&acc, p->bLine[i] ? "|-- " : "'-- ", 4);
  }
  if( zFormat!=0 ){
    va_start(ap, zFormat);
    sqlite3_str_vappendf(&acc, zFormat, ap);
    va_end(ap);
    assert( acc.nChar>0 );
    sqlite3_str_append(&acc, "\n", 1);
  }
  sqlite3StrAccumFinish(&acc);
#if defined(SQLITE_BUILDING_FOR_COMDB2)
  logmsg(LOGMSG_USER, "%s", zBuf);
#else /* defined(SQLITE_BUILDING_FOR_COMDB2) */
  fprintf(stdout,"%s", zBuf);
  fflush(stdout);
#endif /* defined(SQLITE_BUILDING_FOR_COMDB2) */
}

/*
** Shorthand for starting a new tree item that consists of a single label
*/
static void sqlite3TreeViewItem(TreeView *p, const char *zLabel,u8 moreFollows){
  p = sqlite3TreeViewPush(p, moreFollows);
  sqlite3TreeViewLine(p, "%s", zLabel);
}

/*
** Generate a human-readable description of a WITH clause.
*/
void sqlite3TreeViewWith(TreeView *pView, const With *pWith, u8 moreToFollow){
  int i;
  if( pWith==0 ) return;
  if( pWith->nCte==0 ) return;
  if( pWith->pOuter ){
    sqlite3TreeViewLine(pView, "WITH (0x%p, pOuter=0x%p)",pWith,pWith->pOuter);
  }else{
    sqlite3TreeViewLine(pView, "WITH (0x%p)", pWith);
  }
  if( pWith->nCte>0 ){
    pView = sqlite3TreeViewPush(pView, 1);
    for(i=0; i<pWith->nCte; i++){
      StrAccum x;
      char zLine[1000];
      const struct Cte *pCte = &pWith->a[i];
      sqlite3StrAccumInit(&x, 0, zLine, sizeof(zLine), 0);
      sqlite3_str_appendf(&x, "%s", pCte->zName);
      if( pCte->pCols && pCte->pCols->nExpr>0 ){
        char cSep = '(';
        int j;
        for(j=0; j<pCte->pCols->nExpr; j++){
          sqlite3_str_appendf(&x, "%c%s", cSep, pCte->pCols->a[j].zName);
          cSep = ',';
        }
        sqlite3_str_appendf(&x, ")");
      }
      sqlite3_str_appendf(&x, " AS");
      sqlite3StrAccumFinish(&x);
      sqlite3TreeViewItem(pView, zLine, i<pWith->nCte-1);
      sqlite3TreeViewSelect(pView, pCte->pSelect, 0);
      sqlite3TreeViewPop(pView);
    }
    sqlite3TreeViewPop(pView);
  }
}

/*
** Generate a human-readable description of a SrcList object.
*/
void sqlite3TreeViewSrcList(TreeView *pView, const SrcList *pSrc){
  int i;
  for(i=0; i<pSrc->nSrc; i++){
    const struct SrcList_item *pItem = &pSrc->a[i];
    StrAccum x;
    char zLine[100];
    sqlite3StrAccumInit(&x, 0, zLine, sizeof(zLine), 0);
    sqlite3_str_appendf(&x, "{%d,*}", pItem->iCursor);
    if( pItem->zDatabase ){
      sqlite3_str_appendf(&x, " %s.%s", pItem->zDatabase, pItem->zName);
    }else if( pItem->zName ){
      sqlite3_str_appendf(&x, " %s", pItem->zName);
    }
    if( pItem->pTab ){
      sqlite3_str_appendf(&x, " tab=%Q nCol=%d ptr=%p",
           pItem->pTab->zName, pItem->pTab->nCol, pItem->pTab);
    }
    if( pItem->zAlias ){
      sqlite3_str_appendf(&x, " (AS %s)", pItem->zAlias);
    }
    if( pItem->fg.jointype & JT_LEFT ){
      sqlite3_str_appendf(&x, " LEFT-JOIN");
    }
    sqlite3StrAccumFinish(&x);
    sqlite3TreeViewItem(pView, zLine, i<pSrc->nSrc-1); 
    if( pItem->pSelect ){
      sqlite3TreeViewSelect(pView, pItem->pSelect, 0);
    }
    if( pItem->fg.isTabFunc ){
      sqlite3TreeViewExprList(pView, pItem->u1.pFuncArg, 0, "func-args:");
    }
    sqlite3TreeViewPop(pView);
  }
}

/*
** Generate a human-readable description of a Select object.
*/
void sqlite3TreeViewSelect(TreeView *pView, const Select *p, u8 moreToFollow){
  int n = 0;
  int cnt = 0;
  if( p==0 ){
    sqlite3TreeViewLine(pView, "nil-SELECT");
    return;
  } 
  pView = sqlite3TreeViewPush(pView, moreToFollow);
  if( p->pWith ){
    sqlite3TreeViewWith(pView, p->pWith, 1);
    cnt = 1;
    sqlite3TreeViewPush(pView, 1);
  }
  do{
    sqlite3TreeViewLine(pView,
      "SELECT%s%s (%u/%p) selFlags=0x%x nSelectRow=%d",
      ((p->selFlags & SF_Distinct) ? " DISTINCT" : ""),
      ((p->selFlags & SF_Aggregate) ? " agg_flag" : ""),
      p->selId, p, p->selFlags,
      (int)p->nSelectRow
    );
    if( cnt++ ) sqlite3TreeViewPop(pView);
    if( p->pPrior ){
      n = 1000;
    }else{
      n = 0;
      if( p->pSrc && p->pSrc->nSrc ) n++;
      if( p->pWhere ) n++;
      if( p->pGroupBy ) n++;
      if( p->pHaving ) n++;
      if( p->pOrderBy ) n++;
      if( p->pLimit ) n++;
#ifndef SQLITE_OMIT_WINDOWFUNC
      if( p->pWin ) n++;
      if( p->pWinDefn ) n++;
#endif
    }
    sqlite3TreeViewExprList(pView, p->pEList, (n--)>0, "result-set");
#ifndef SQLITE_OMIT_WINDOWFUNC
    if( p->pWin ){
      Window *pX;
      pView = sqlite3TreeViewPush(pView, (n--)>0);
      sqlite3TreeViewLine(pView, "window-functions");
      for(pX=p->pWin; pX; pX=pX->pNextWin){
        sqlite3TreeViewWinFunc(pView, pX, pX->pNextWin!=0);
      }
      sqlite3TreeViewPop(pView);
    }
#endif
    if( p->pSrc && p->pSrc->nSrc ){
      pView = sqlite3TreeViewPush(pView, (n--)>0);
      sqlite3TreeViewLine(pView, "FROM");
      sqlite3TreeViewSrcList(pView, p->pSrc);
      sqlite3TreeViewPop(pView);
    }
    if( p->pWhere ){
      sqlite3TreeViewItem(pView, "WHERE", (n--)>0);
      sqlite3TreeViewExpr(pView, p->pWhere, 0);
      sqlite3TreeViewPop(pView);
    }
    if( p->pGroupBy ){
      sqlite3TreeViewExprList(pView, p->pGroupBy, (n--)>0, "GROUPBY");
    }
    if( p->pHaving ){
      sqlite3TreeViewItem(pView, "HAVING", (n--)>0);
      sqlite3TreeViewExpr(pView, p->pHaving, 0);
      sqlite3TreeViewPop(pView);
    }
#ifndef SQLITE_OMIT_WINDOWFUNC
    if( p->pWinDefn ){
      Window *pX;
      sqlite3TreeViewItem(pView, "WINDOW", (n--)>0);
      for(pX=p->pWinDefn; pX; pX=pX->pNextWin){
        sqlite3TreeViewWindow(pView, pX, pX->pNextWin!=0);
      }
      sqlite3TreeViewPop(pView);
    }
#endif
    if( p->pOrderBy ){
      sqlite3TreeViewExprList(pView, p->pOrderBy, (n--)>0, "ORDERBY");
    }
    if( p->pLimit ){
      sqlite3TreeViewItem(pView, "LIMIT", (n--)>0);
      sqlite3TreeViewExpr(pView, p->pLimit->pLeft, p->pLimit->pRight!=0);
      if( p->pLimit->pRight ){
        sqlite3TreeViewItem(pView, "OFFSET", (n--)>0);
        sqlite3TreeViewExpr(pView, p->pLimit->pRight, 0);
        sqlite3TreeViewPop(pView);
      }
      sqlite3TreeViewPop(pView);
    }
    if( p->pPrior ){
      const char *zOp = "UNION";
      switch( p->op ){
        case TK_ALL:         zOp = "UNION ALL";  break;
        case TK_INTERSECT:   zOp = "INTERSECT";  break;
        case TK_EXCEPT:      zOp = "EXCEPT";     break;
      }
      sqlite3TreeViewItem(pView, zOp, 1);
    }
    p = p->pPrior;
  }while( p!=0 );
  sqlite3TreeViewPop(pView);
}

#ifndef SQLITE_OMIT_WINDOWFUNC
/*
** Generate a description of starting or stopping bounds
*/
void sqlite3TreeViewBound(
  TreeView *pView,        /* View context */
  u8 eBound,              /* UNBOUNDED, CURRENT, PRECEDING, FOLLOWING */
  Expr *pExpr,            /* Value for PRECEDING or FOLLOWING */
  u8 moreToFollow         /* True if more to follow */
){
  switch( eBound ){
    case TK_UNBOUNDED: {
      sqlite3TreeViewItem(pView, "UNBOUNDED", moreToFollow);
      sqlite3TreeViewPop(pView);
      break;
    }
    case TK_CURRENT: {
      sqlite3TreeViewItem(pView, "CURRENT", moreToFollow);
      sqlite3TreeViewPop(pView);
      break;
    }
    case TK_PRECEDING: {
      sqlite3TreeViewItem(pView, "PRECEDING", moreToFollow);
      sqlite3TreeViewExpr(pView, pExpr, 0);
      sqlite3TreeViewPop(pView);
      break;
    }
    case TK_FOLLOWING: {
      sqlite3TreeViewItem(pView, "FOLLOWING", moreToFollow);
      sqlite3TreeViewExpr(pView, pExpr, 0);
      sqlite3TreeViewPop(pView);
      break;
    }
  }
}
#endif /* SQLITE_OMIT_WINDOWFUNC */

#ifndef SQLITE_OMIT_WINDOWFUNC
/*
** Generate a human-readable explanation for a Window object
*/
void sqlite3TreeViewWindow(TreeView *pView, const Window *pWin, u8 more){
  int nElement = 0;
  if( pWin->pFilter ){
    sqlite3TreeViewItem(pView, "FILTER", 1);
    sqlite3TreeViewExpr(pView, pWin->pFilter, 0);
    sqlite3TreeViewPop(pView);
  }
  pView = sqlite3TreeViewPush(pView, more);
  if( pWin->zName ){
    sqlite3TreeViewLine(pView, "OVER %s (%p)", pWin->zName, pWin);
  }else{
    sqlite3TreeViewLine(pView, "OVER (%p)", pWin);
  }
  if( pWin->zBase )    nElement++;
  if( pWin->pOrderBy ) nElement++;
  if( pWin->eFrmType ) nElement++;
  if( pWin->eExclude ) nElement++;
  if( pWin->zBase ){
    sqlite3TreeViewPush(pView, (--nElement)>0);
    sqlite3TreeViewLine(pView, "window: %s", pWin->zBase);
    sqlite3TreeViewPop(pView);
  }
  if( pWin->pPartition ){
    sqlite3TreeViewExprList(pView, pWin->pPartition, nElement>0,"PARTITION-BY");
  }
  if( pWin->pOrderBy ){
    sqlite3TreeViewExprList(pView, pWin->pOrderBy, (--nElement)>0, "ORDER-BY");
  }
  if( pWin->eFrmType ){
    char zBuf[30];
    const char *zFrmType = "ROWS";
    if( pWin->eFrmType==TK_RANGE ) zFrmType = "RANGE";
    if( pWin->eFrmType==TK_GROUPS ) zFrmType = "GROUPS";
    sqlite3_snprintf(sizeof(zBuf),zBuf,"%s%s",zFrmType,
        pWin->bImplicitFrame ? " (implied)" : "");
    sqlite3TreeViewItem(pView, zBuf, (--nElement)>0);
    sqlite3TreeViewBound(pView, pWin->eStart, pWin->pStart, 1);
    sqlite3TreeViewBound(pView, pWin->eEnd, pWin->pEnd, 0);
    sqlite3TreeViewPop(pView);
  }
  if( pWin->eExclude ){
    char zBuf[30];
    const char *zExclude;
    switch( pWin->eExclude ){
      case TK_NO:      zExclude = "NO OTHERS";   break;
      case TK_CURRENT: zExclude = "CURRENT ROW"; break;
      case TK_GROUP:   zExclude = "GROUP";       break;
      case TK_TIES:    zExclude = "TIES";        break;
      default:
        sqlite3_snprintf(sizeof(zBuf),zBuf,"invalid(%d)", pWin->eExclude);
        zExclude = zBuf;
        break;
    }
    sqlite3TreeViewPush(pView, 0);
    sqlite3TreeViewLine(pView, "EXCLUDE %s", zExclude);
    sqlite3TreeViewPop(pView);
  }
  sqlite3TreeViewPop(pView);
}
#endif /* SQLITE_OMIT_WINDOWFUNC */

#ifndef SQLITE_OMIT_WINDOWFUNC
/*
** Generate a human-readable explanation for a Window Function object
*/
void sqlite3TreeViewWinFunc(TreeView *pView, const Window *pWin, u8 more){
  pView = sqlite3TreeViewPush(pView, more);
  sqlite3TreeViewLine(pView, "WINFUNC %s(%d)",
                       pWin->pFunc->zName, pWin->pFunc->nArg);
  sqlite3TreeViewWindow(pView, pWin, 0);
  sqlite3TreeViewPop(pView);
}
#endif /* SQLITE_OMIT_WINDOWFUNC */

/*
** Generate a human-readable explanation of an expression tree.
*/
void sqlite3TreeViewExpr(TreeView *pView, const Expr *pExpr, u8 moreToFollow){
  const char *zBinOp = 0;   /* Binary operator */
  const char *zUniOp = 0;   /* Unary operator */
  char zFlgs[60];
  pView = sqlite3TreeViewPush(pView, moreToFollow);
  if( pExpr==0 ){
    sqlite3TreeViewLine(pView, "nil");
    sqlite3TreeViewPop(pView);
    return;
  }
  if( pExpr->flags ){
    if( ExprHasProperty(pExpr, EP_FromJoin) ){
      sqlite3_snprintf(sizeof(zFlgs),zFlgs,"  flags=0x%x iRJT=%d",
                       pExpr->flags, pExpr->iRightJoinTable);
    }else{
      sqlite3_snprintf(sizeof(zFlgs),zFlgs,"  flags=0x%x",pExpr->flags);
    }
  }else{
    zFlgs[0] = 0;
  }
  switch( pExpr->op ){
    case TK_AGG_COLUMN: {
      sqlite3TreeViewLine(pView, "AGG{%d:%d}%s",
            pExpr->iTable, pExpr->iColumn, zFlgs);
      break;
    }
    case TK_COLUMN: {
      if( pExpr->iTable<0 ){
        /* This only happens when coding check constraints */
        sqlite3TreeViewLine(pView, "COLUMN(%d)%s", pExpr->iColumn, zFlgs);
      }else{
        sqlite3TreeViewLine(pView, "{%d:%d}%s",
                             pExpr->iTable, pExpr->iColumn, zFlgs);
      }
      if( ExprHasProperty(pExpr, EP_FixedCol) ){
        sqlite3TreeViewExpr(pView, pExpr->pLeft, 0);
      }
      break;
    }
    case TK_INTEGER: {
      if( pExpr->flags & EP_IntValue ){
        sqlite3TreeViewLine(pView, "%d", pExpr->u.iValue);
      }else{
        sqlite3TreeViewLine(pView, "%s", pExpr->u.zToken);
      }
      break;
    }
#ifndef SQLITE_OMIT_FLOATING_POINT
    case TK_FLOAT: {
      sqlite3TreeViewLine(pView,"%s", pExpr->u.zToken);
      break;
    }
#endif
    case TK_STRING: {
      sqlite3TreeViewLine(pView,"%Q", pExpr->u.zToken);
      break;
    }
    case TK_NULL: {
      sqlite3TreeViewLine(pView,"NULL");
      break;
    }
    case TK_TRUEFALSE: {
      sqlite3TreeViewLine(pView,
         sqlite3ExprTruthValue(pExpr) ? "TRUE" : "FALSE");
      break;
    }
#ifndef SQLITE_OMIT_BLOB_LITERAL
    case TK_BLOB: {
      sqlite3TreeViewLine(pView,"%s", pExpr->u.zToken);
      break;
    }
#endif
    case TK_VARIABLE: {
      sqlite3TreeViewLine(pView,"VARIABLE(%s,%d)",
                          pExpr->u.zToken, pExpr->iColumn);
      break;
    }
    case TK_REGISTER: {
      sqlite3TreeViewLine(pView,"REGISTER(%d)", pExpr->iTable);
      break;
    }
    case TK_ID: {
      sqlite3TreeViewLine(pView,"ID \"%w\"", pExpr->u.zToken);
      break;
    }
#ifndef SQLITE_OMIT_CAST
    case TK_CAST: {
      /* Expressions of the form:   CAST(pLeft AS token) */
      sqlite3TreeViewLine(pView,"CAST %Q", pExpr->u.zToken);
      sqlite3TreeViewExpr(pView, pExpr->pLeft, 0);
      break;
    }
#endif /* SQLITE_OMIT_CAST */
    case TK_LT:      zBinOp = "LT";     break;
    case TK_LE:      zBinOp = "LE";     break;
    case TK_GT:      zBinOp = "GT";     break;
    case TK_GE:      zBinOp = "GE";     break;
    case TK_NE:      zBinOp = "NE";     break;
    case TK_EQ:      zBinOp = "EQ";     break;
    case TK_IS:      zBinOp = "IS";     break;
    case TK_ISNOT:   zBinOp = "ISNOT";  break;
    case TK_AND:     zBinOp = "AND";    break;
    case TK_OR:      zBinOp = "OR";     break;
    case TK_PLUS:    zBinOp = "ADD";    break;
    case TK_STAR:    zBinOp = "MUL";    break;
    case TK_MINUS:   zBinOp = "SUB";    break;
    case TK_REM:     zBinOp = "REM";    break;
    case TK_BITAND:  zBinOp = "BITAND"; break;
    case TK_BITOR:   zBinOp = "BITOR";  break;
    case TK_SLASH:   zBinOp = "DIV";    break;
    case TK_LSHIFT:  zBinOp = "LSHIFT"; break;
    case TK_RSHIFT:  zBinOp = "RSHIFT"; break;
    case TK_CONCAT:  zBinOp = "CONCAT"; break;
    case TK_DOT:     zBinOp = "DOT";    break;

    case TK_UMINUS:  zUniOp = "UMINUS"; break;
    case TK_UPLUS:   zUniOp = "UPLUS";  break;
    case TK_BITNOT:  zUniOp = "BITNOT"; break;
    case TK_NOT:     zUniOp = "NOT";    break;
    case TK_ISNULL:  zUniOp = "ISNULL"; break;
    case TK_NOTNULL: zUniOp = "NOTNULL"; break;

    case TK_TRUTH: {
      int x;
      const char *azOp[] = {
         "IS-FALSE", "IS-TRUE", "IS-NOT-FALSE", "IS-NOT-TRUE"
      };
      assert( pExpr->op2==TK_IS || pExpr->op2==TK_ISNOT );
      assert( pExpr->pRight );
      assert( pExpr->pRight->op==TK_TRUEFALSE );
      x = (pExpr->op2==TK_ISNOT)*2 + sqlite3ExprTruthValue(pExpr->pRight);
      zUniOp = azOp[x];
      break;
    }

    case TK_SPAN: {
      sqlite3TreeViewLine(pView, "SPAN %Q", pExpr->u.zToken);
      sqlite3TreeViewExpr(pView, pExpr->pLeft, 0);
      break;
    }

    case TK_COLLATE: {
      sqlite3TreeViewLine(pView, "COLLATE %Q", pExpr->u.zToken);
      sqlite3TreeViewExpr(pView, pExpr->pLeft, 0);
      break;
    }

    case TK_AGG_FUNCTION:
    case TK_FUNCTION: {
      ExprList *pFarg;       /* List of function arguments */
      Window *pWin;
      if( ExprHasProperty(pExpr, EP_TokenOnly) ){
        pFarg = 0;
        pWin = 0;
      }else{
        pFarg = pExpr->x.pList;
#ifndef SQLITE_OMIT_WINDOWFUNC
        pWin = pExpr->y.pWin;
#else
        pWin = 0;
#endif 
      }
      if( pExpr->op==TK_AGG_FUNCTION ){
        sqlite3TreeViewLine(pView, "AGG_FUNCTION%d %Q",
                             pExpr->op2, pExpr->u.zToken);
      }else{
        sqlite3TreeViewLine(pView, "FUNCTION %Q", pExpr->u.zToken);
      }
      if( pFarg ){
        sqlite3TreeViewExprList(pView, pFarg, pWin!=0, 0);
      }
#ifndef SQLITE_OMIT_WINDOWFUNC
      if( pWin ){
        sqlite3TreeViewWindow(pView, pWin, 0);
      }
#endif
      break;
    }
#ifndef SQLITE_OMIT_SUBQUERY
    case TK_EXISTS: {
      sqlite3TreeViewLine(pView, "EXISTS-expr flags=0x%x", pExpr->flags);
      sqlite3TreeViewSelect(pView, pExpr->x.pSelect, 0);
      break;
    }
    case TK_SELECT: {
      sqlite3TreeViewLine(pView, "SELECT-expr flags=0x%x", pExpr->flags);
      sqlite3TreeViewSelect(pView, pExpr->x.pSelect, 0);
      break;
    }
    case TK_IN: {
      sqlite3TreeViewLine(pView, "IN flags=0x%x", pExpr->flags);
      sqlite3TreeViewExpr(pView, pExpr->pLeft, 1);
      if( ExprHasProperty(pExpr, EP_xIsSelect) ){
        sqlite3TreeViewSelect(pView, pExpr->x.pSelect, 0);
      }else{
        sqlite3TreeViewExprList(pView, pExpr->x.pList, 0, 0);
      }
      break;
    }
#endif /* SQLITE_OMIT_SUBQUERY */

    /*
    **    x BETWEEN y AND z
    **
    ** This is equivalent to
    **
    **    x>=y AND x<=z
    **
    ** X is stored in pExpr->pLeft.
    ** Y is stored in pExpr->pList->a[0].pExpr.
    ** Z is stored in pExpr->pList->a[1].pExpr.
    */
    case TK_BETWEEN: {
      Expr *pX = pExpr->pLeft;
      Expr *pY = pExpr->x.pList->a[0].pExpr;
      Expr *pZ = pExpr->x.pList->a[1].pExpr;
      sqlite3TreeViewLine(pView, "BETWEEN");
      sqlite3TreeViewExpr(pView, pX, 1);
      sqlite3TreeViewExpr(pView, pY, 1);
      sqlite3TreeViewExpr(pView, pZ, 0);
      break;
    }
    case TK_TRIGGER: {
      /* If the opcode is TK_TRIGGER, then the expression is a reference
      ** to a column in the new.* or old.* pseudo-tables available to
      ** trigger programs. In this case Expr.iTable is set to 1 for the
      ** new.* pseudo-table, or 0 for the old.* pseudo-table. Expr.iColumn
      ** is set to the column of the pseudo-table to read, or to -1 to
      ** read the rowid field.
      */
      sqlite3TreeViewLine(pView, "%s(%d)", 
          pExpr->iTable ? "NEW" : "OLD", pExpr->iColumn);
      break;
    }
    case TK_CASE: {
      sqlite3TreeViewLine(pView, "CASE");
      sqlite3TreeViewExpr(pView, pExpr->pLeft, 1);
      sqlite3TreeViewExprList(pView, pExpr->x.pList, 0, 0);
      break;
    }
#ifndef SQLITE_OMIT_TRIGGER
    case TK_RAISE: {
      const char *zType = "unk";
      switch( pExpr->affinity ){
        case OE_Rollback:   zType = "rollback";  break;
        case OE_Abort:      zType = "abort";     break;
        case OE_Fail:       zType = "fail";      break;
        case OE_Ignore:     zType = "ignore";    break;
      }
      sqlite3TreeViewLine(pView, "RAISE %s(%Q)", zType, pExpr->u.zToken);
      break;
    }
#endif
    case TK_MATCH: {
      sqlite3TreeViewLine(pView, "MATCH {%d:%d}%s",
                          pExpr->iTable, pExpr->iColumn, zFlgs);
      sqlite3TreeViewExpr(pView, pExpr->pRight, 0);
      break;
    }
    case TK_VECTOR: {
      sqlite3TreeViewBareExprList(pView, pExpr->x.pList, "VECTOR");
      break;
    }
    case TK_SELECT_COLUMN: {
      sqlite3TreeViewLine(pView, "SELECT-COLUMN %d", pExpr->iColumn);
      sqlite3TreeViewSelect(pView, pExpr->pLeft->x.pSelect, 0);
      break;
    }
    case TK_IF_NULL_ROW: {
      sqlite3TreeViewLine(pView, "IF-NULL-ROW %d", pExpr->iTable);
      sqlite3TreeViewExpr(pView, pExpr->pLeft, 0);
      break;
    }
    default: {
      sqlite3TreeViewLine(pView, "op=%d", pExpr->op);
      break;
    }
  }
  if( zBinOp ){
    sqlite3TreeViewLine(pView, "%s%s", zBinOp, zFlgs);
    sqlite3TreeViewExpr(pView, pExpr->pLeft, 1);
    sqlite3TreeViewExpr(pView, pExpr->pRight, 0);
  }else if( zUniOp ){
    sqlite3TreeViewLine(pView, "%s%s", zUniOp, zFlgs);
    sqlite3TreeViewExpr(pView, pExpr->pLeft, 0);
  }
  sqlite3TreeViewPop(pView);
}


/*
** Generate a human-readable explanation of an expression list.
*/
void sqlite3TreeViewBareExprList(
  TreeView *pView,
  const ExprList *pList,
  const char *zLabel
){
  if( zLabel==0 || zLabel[0]==0 ) zLabel = "LIST";
  if( pList==0 ){
    sqlite3TreeViewLine(pView, "%s (empty)", zLabel);
  }else{
    int i;
    sqlite3TreeViewLine(pView, "%s", zLabel);
    for(i=0; i<pList->nExpr; i++){
      int j = pList->a[i].u.x.iOrderByCol;
      char *zName = pList->a[i].zName;
      int moreToFollow = i<pList->nExpr - 1;
      if( j || zName ){
        sqlite3TreeViewPush(pView, moreToFollow);
        moreToFollow = 0;
        sqlite3TreeViewLine(pView, 0);
        if( zName ){
          fprintf(stdout, "AS %s ", zName);
        }
        if( j ){
          fprintf(stdout, "iOrderByCol=%d", j);
        }
        fprintf(stdout, "\n");
        fflush(stdout);
      }
      sqlite3TreeViewExpr(pView, pList->a[i].pExpr, moreToFollow);
      if( j || zName ){
        sqlite3TreeViewPop(pView);
      }
    }
  }
}
void sqlite3TreeViewExprList(
  TreeView *pView,
  const ExprList *pList,
  u8 moreToFollow,
  const char *zLabel
){
  pView = sqlite3TreeViewPush(pView, moreToFollow);
  sqlite3TreeViewBareExprList(pView, pList, zLabel);
  sqlite3TreeViewPop(pView);
}


  

/*****************************************************************************
** Regenerate SQL text from a Select object.
*/
#if defined(SQLITE_BUILDING_FOR_COMDB2)
/*
** COMDB2 MODIFICATION: sqlite3ShowSelectAsSql() returns the text, obtained
** from sqlite3_malloc(), rather than printing it; the caller frees it with
** sqlite3_free().  From a debugger:
**
**      (gdb) printf "%s\n", sqlite3ShowSelectAsSql(p)
*/
#else /* defined(SQLITE_BUILDING_FOR_COMDB2) */
/*
** Intended for interactive use in a debugger:
**
**      (gdb) call sqlite3ShowSelectAsSql(p)
*/
#endif /* defined(SQLITE_BUILDING_FOR_COMDB2) */
/*
** This is not an API.  This code is subject to change or removal at any
** time.  This code is not present in production builds.  The SQLite core
** never uses this code.
**
** The output is on a single line and is intended to have the same
** meaning as the original SQL, though not the same text.  The parser
** (and later the resolver and optimizer) discard or rewrite information,
** so the following are only approximate:
**
**    *  Parentheses are regenerated from operator precedence.
**    *  Column references that have been resolved are shown as
**       ALIAS.COLUMN, looked up through the FROM clauses of the enclosing
**       SELECT statements.
**    *  A "*" that has already been expanded is shown expanded.
**    *  NATURAL joins that have been converted into USING, and the
**       ON-to-WHERE movement of the query flattener, show the converted
**       form.
**    *  Window-function rewrites (SF_WinRewrite) and other transformations
**       that synthesize new subqueries are shown as the transformed query.
**    *  Anything not understood is shown as <...>, which is not SQL.
*/
/*
** COMDB2 MODIFICATION: backported from SQLite trunk check-in 7919b2227b to
** the SQLite 3.28 data structures.  Differences from upstream:
**
**    *  ON clauses of outer joins, which sqliteProcessJoin() moves into the
**       WHERE clause (tagged with EP_FromJoin), are moved back into the ON
**       clause of their join.  For NATURAL and USING joins those terms are
**       omitted since the join syntax implies them.  The ON clauses of inner
**       joins are not tagged and so remain in the WHERE clause.
**    *  There is no NULLS FIRST/LAST, no MATERIALIZED, no co-routine VALUES
**       and no aggregate ORDER BY in this version of SQLite.
*/
#define ShowSqlUseXList(p)   (((p)->flags&EP_xIsSelect)==0)
#define ShowSqlUseXSelect(p) (((p)->flags&EP_xIsSelect)!=0)
#define ShowSqlUseYTab(p)    (((p)->flags&(EP_WinFunc|EP_Subrtn))==0)

typedef struct ShowSqlScope ShowSqlScope;
struct ShowSqlScope {
  const SrcList *pSrc;           /* A FROM clause that is in scope */
  const ShowSqlScope *pUp;       /* FROM clauses of enclosing SELECTs */
};
typedef struct ShowSql ShowSql;
struct ShowSql {
  sqlite3_str *pOut;             /* Append SQL text here */
  const ShowSqlScope *pScope;    /* Innermost FROM clause in scope */
  const Expr *pWhere;            /* WHERE clause of the current SELECT */
#if defined(SQLITE_BUILDING_FOR_COMDB2)
  int flags;                     /* SELECT2SQL_* */
  int failed;                    /* something was shown as <...> */
  Select2SqlVar xVar;            /* shows a bound parameter, or NULL */
  void *pVarArg;                 /* argument of xVar */
#endif /* defined(SQLITE_BUILDING_FOR_COMDB2) */
};

/* Something not understood is shown as <...>; it fails a SELECT2SQL_STRICT conversion */
#if defined(SQLITE_BUILDING_FOR_COMDB2)
#define showSqlFail(x) ((x)->failed = 1)
#else /* defined(SQLITE_BUILDING_FOR_COMDB2) */
#define showSqlFail(x)
#endif /* defined(SQLITE_BUILDING_FOR_COMDB2) */

/* Flags for showSqlExprList() */
#define SHOWSQL_ALIAS   0x01     /* Show AS names (result set) */
#define SHOWSQL_SORT    0x02     /* Show ASC/DESC/NULLS (ORDER BY) */

static void showSqlExpr(ShowSql*, const Expr*, int);
static void showSqlExprList(ShowSql*, const ExprList*, int);
static void showSqlSelect(ShowSql*, const Select*);
static void showSqlSrcList(ShowSql*, const SrcList*);

/* Operator precedences.  Larger numbers bind more tightly. */
#define SQLPREC_OR        1
#define SQLPREC_AND       2
#define SQLPREC_NOT       3
#define SQLPREC_EQ        4   /* = <> IS BETWEEN IN LIKE ISNULL ... */
#define SQLPREC_CMP       5   /* < <= > >= */
#define SQLPREC_BIT       7   /* & | << >> */
#define SQLPREC_ADD       8
#define SQLPREC_MUL       9
#define SQLPREC_CONCAT   10   /* || -> ->> */
#define SQLPREC_COLLATE  11
#define SQLPREC_UNARY    12   /* ~ + - */
#define SQLPREC_ATOM     99

/* Append the identifier z, with quotes if they are necessary */
static void showSqlId(sqlite3_str *p, const char *z){
  int i, n;
  int bOk;
  if( z==0 ){
    sqlite3_str_appendall(p, "<null-id>");
    return;
  }
  n = (int)strlen(z);
  bOk = n>0 && (sqlite3Isalpha(z[0]) || z[0]=='_');
  for(i=1; bOk && i<n; i++){
    if( !sqlite3Isalnum(z[i]) && z[i]!='_' && z[i]!='$' ) bOk = 0;
  }
  if( bOk && sqlite3_keyword_check(z, n) ) bOk = 0;
  if( bOk ){
    sqlite3_str_appendall(p, z);
  }else{
    sqlite3_str_appendf(p, "\"%w\"", z);
  }
}

/* Append a name in upper-case */
static void showSqlUpper(sqlite3_str *p, const char *z){
  for(; *z; z++){
    sqlite3_str_appendchar(p, 1, (char)sqlite3Toupper(*z));
  }
}

static void showSqlIdList(sqlite3_str *p, const IdList *pIds){
  int i;
  if( pIds==0 ) return;
  for(i=0; i<pIds->nId; i++){
    if( i ) sqlite3_str_append(p, ",", 1);
    showSqlId(p, pIds->a[i].zName);
  }
}

/* Find the FROM-clause entry with cursor number iCursor, if it is in scope */
static const struct SrcList_item *showSqlFindSrc(const ShowSqlScope *pScope, int iCursor){
  for(; pScope; pScope=pScope->pUp){
    const SrcList *pSrc = pScope->pSrc;
    int i;
    if( pSrc==0 ) continue;
    for(i=0; i<pSrc->nSrc; i++){
      if( pSrc->a[i].iCursor==iCursor ) return &pSrc->a[i];
    }
  }
  return 0;
}

/* A resolved column reference: ALIAS.COLUMN */
static void showSqlColumn(ShowSql *x, const Expr *pExpr){
  sqlite3_str *p = x->pOut;
  const Table *pTab;
  const struct SrcList_item *pItem;
  const char *zQual = 0;
  int iCol = pExpr->iColumn;
  if( pExpr->iTable<0 || !ShowSqlUseYTab(pExpr) || pExpr->y.pTab==0 ){
    sqlite3_str_appendf(p, "<column %d:%d>", pExpr->iTable, iCol);
    showSqlFail(x);
    return;
  }
  pTab = pExpr->y.pTab;
  pItem = showSqlFindSrc(x->pScope, pExpr->iTable);
#if defined(SQLITE_BUILDING_FOR_COMDB2)
  if( x->flags & SELECT2SQL_NO_QUAL ){
    /* the bare column name */
  }else if( pItem && pItem->zAlias==0 && pItem->pSelect && pItem->zName
   && (x->flags & SELECT2SQL_VIEW_NAMES) ){
    zQual = pItem->zName;           /* shown by its view name */
  }else
#endif /* defined(SQLITE_BUILDING_FOR_COMDB2) */
  if( pItem==0 ){
    zQual = pTab->zName;
  }else if( pItem->zAlias ){
    zQual = pItem->zAlias;
  }else if( pItem->pSelect==0 ){
    zQual = pItem->zName ? pItem->zName : pTab->zName;
  }
  if( zQual ){
    showSqlId(p, zQual);
    sqlite3_str_append(p, ".", 1);
  }
  if( iCol<0 && pTab->iPKey>=0 && pTab->iPKey<pTab->nCol ){
    showSqlId(p, pTab->aCol[pTab->iPKey].zName);   /* INTEGER PRIMARY KEY */
  }else if( iCol<0 ){
    sqlite3_str_appendall(p, "rowid");
  }else if( iCol<pTab->nCol ){
    showSqlId(p, pTab->aCol[iCol].zName);
  }else{
    sqlite3_str_appendf(p, "<col%d>", iCol);
    showSqlFail(x);
  }
}

#ifndef SQLITE_OMIT_WINDOWFUNC
/* One end of a window frame */
static void showSqlBound(ShowSql *x, u8 eBound, const Expr *pExpr, int bEnd){
  sqlite3_str *p = x->pOut;
  switch( eBound ){
    case TK_UNBOUNDED:
      sqlite3_str_appendall(p, bEnd ? "UNBOUNDED FOLLOWING"
                                    : "UNBOUNDED PRECEDING");
      break;
    case TK_CURRENT:
      sqlite3_str_appendall(p, "CURRENT ROW");
      break;
    case TK_PRECEDING:
      showSqlExpr(x, pExpr, 0);
      sqlite3_str_appendall(p, " PRECEDING");
      break;
    case TK_FOLLOWING:
      showSqlExpr(x, pExpr, 0);
      sqlite3_str_appendall(p, " FOLLOWING");
      break;
  }
}

/* The parenthesized body of a window definition */
static void showSqlWindowSpec(ShowSql *x, const Window *pWin){
  sqlite3_str *p = x->pOut;
  const char *zSep = "";
  sqlite3_str_append(p, "(", 1);
  if( pWin->zBase ){
    showSqlId(p, pWin->zBase);
    zSep = " ";
  }
  if( pWin->pPartition ){
    sqlite3_str_appendf(p, "%sPARTITION BY ", zSep);
    showSqlExprList(x, pWin->pPartition, 0);
    zSep = " ";
  }
  if( pWin->pOrderBy ){
    sqlite3_str_appendf(p, "%sORDER BY ", zSep);
    showSqlExprList(x, pWin->pOrderBy, SHOWSQL_SORT);
    zSep = " ";
  }
  if( pWin->eFrmType!=0 && pWin->eFrmType!=TK_FILTER
   && !pWin->bImplicitFrame
  ){
    const char *zType = "ROWS";
    if( pWin->eFrmType==TK_RANGE ) zType = "RANGE";
    if( pWin->eFrmType==TK_GROUPS ) zType = "GROUPS";
    sqlite3_str_appendf(p, "%s%s BETWEEN ", zSep, zType);
    showSqlBound(x, pWin->eStart, pWin->pStart, 0);
    sqlite3_str_appendall(p, " AND ");
    showSqlBound(x, pWin->eEnd, pWin->pEnd, 1);
    zSep = " ";
  }
  if( pWin->eExclude ){
    const char *zExclude = "<unknown>";
    switch( pWin->eExclude ){
      case TK_NO:      zExclude = "NO OTHERS";   break;
      case TK_CURRENT: zExclude = "CURRENT ROW"; break;
      case TK_GROUP:   zExclude = "GROUP";       break;
      case TK_TIES:    zExclude = "TIES";        break;
      default:         showSqlFail(x);           break;
    }
    sqlite3_str_appendf(p, "%sEXCLUDE %s", zSep, zExclude);
  }
  sqlite3_str_append(p, ")", 1);
}

/* The FILTER and OVER clauses that follow a window-function call */
static void showSqlOver(ShowSql *x, const Window *pWin){
  sqlite3_str *p = x->pOut;
  if( pWin->pFilter ){
    sqlite3_str_appendall(p, " FILTER (WHERE ");
    showSqlExpr(x, pWin->pFilter, 0);
    sqlite3_str_append(p, ")", 1);
  }
  if( pWin->eFrmType==TK_FILTER ) return;
  sqlite3_str_appendall(p, " OVER ");
  if( pWin->zName && !pWin->zBase && !pWin->pPartition && !pWin->pOrderBy
   && pWin->eFrmType==0
  ){
    showSqlId(p, pWin->zName);     /* OVER name */
  }else{
    showSqlWindowSpec(x, pWin);
  }
}
#endif /* SQLITE_OMIT_WINDOWFUNC */

/* Operator table for simple binary operators */
static const struct ShowSqlBinOp {
  u8 op;                  /* Expr.op value */
  u8 prec;                /* Precedence */
  const char *z;          /* Text of the operator */
} aShowSqlBinOp[] = {
  { TK_OR,      SQLPREC_OR,     "OR"     },
  { TK_AND,     SQLPREC_AND,    "AND"    },
  { TK_EQ,      SQLPREC_EQ,     "="      },
  { TK_NE,      SQLPREC_EQ,     "<>"     },
  { TK_IS,      SQLPREC_EQ,     "IS"     },
  { TK_ISNOT,   SQLPREC_EQ,     "IS NOT" },
  { TK_LT,      SQLPREC_CMP,    "<"      },
  { TK_LE,      SQLPREC_CMP,    "<="     },
  { TK_GT,      SQLPREC_CMP,    ">"      },
  { TK_GE,      SQLPREC_CMP,    ">="     },
  { TK_BITAND,  SQLPREC_BIT,    "&"      },
  { TK_BITOR,   SQLPREC_BIT,    "|"      },
  { TK_LSHIFT,  SQLPREC_BIT,    "<<"     },
  { TK_RSHIFT,  SQLPREC_BIT,    ">>"     },
  { TK_PLUS,    SQLPREC_ADD,    "+"      },
  { TK_MINUS,   SQLPREC_ADD,    "-"      },
  { TK_STAR,    SQLPREC_MUL,    "*"      },
  { TK_SLASH,   SQLPREC_MUL,    "/"      },
  { TK_REM,     SQLPREC_MUL,    "%"      },
  { TK_CONCAT,  SQLPREC_CONCAT, "||"     },
};

static const struct ShowSqlBinOp *showSqlFindBinOp(int op){
  int i;
  for(i=0; i<(int)(sizeof(aShowSqlBinOp)/sizeof(aShowSqlBinOp[0])); i++){
    if( aShowSqlBinOp[i].op==op ) return &aShowSqlBinOp[i];
  }
  return 0;
}

/*
** Return true if pExpr is a function call that is really an infix operator
** like LIKE, GLOB, REGEXP, MATCH, -> or ->>.  The arguments of the
** function are in reverse order for the keyword operators.
*/
#if defined(SQLITE_BUILDING_FOR_COMDB2)
/* a function that is a keyword operator: LIKE, GLOB, REGEXP, MATCH */
static int showSqlIsKeywordFunc(const char *z){
  return z && (sqlite3StrICmp(z, "like")==0 || sqlite3StrICmp(z, "glob")==0
            || sqlite3StrICmp(z, "regexp")==0 || sqlite3StrICmp(z, "match")==0);
}
#endif /* defined(SQLITE_BUILDING_FOR_COMDB2) */

static int showSqlIsInfixFunc(const ShowSql *x, const Expr *pExpr){
  if( pExpr->op!=TK_FUNCTION ) return 0;
  if( ExprHasProperty(pExpr, EP_TokenOnly) ) return 0;
  if( !ShowSqlUseXList(pExpr) || pExpr->x.pList==0 ) return 0;
  if( pExpr->x.pList->nExpr<2 || pExpr->x.pList->nExpr>3 ) return 0;
  if( ExprHasProperty(pExpr, EP_WinFunc) ) return 0;
  if( pExpr->u.zToken==0 ) return 0;
  if( pExpr->u.zToken[0]=='-' ) return pExpr->x.pList->nExpr==2;
#if defined(SQLITE_BUILDING_FOR_COMDB2)
  /* canonical: an operator, written as a function call or not */
  if( (x->flags & SELECT2SQL_CANONICAL) && showSqlIsKeywordFunc(pExpr->u.zToken) ){
    return 1;
  }
#endif /* defined(SQLITE_BUILDING_FOR_COMDB2) */
  return ExprHasProperty(pExpr, EP_InfixFunc);
}

/*
** Show the infix-operator function pFunc (LIKE, GLOB, REGEXP, MATCH, -> or
** ->>) as an operator.  "X LIKE Y ESCAPE Z" is stored as like(Y,X,Z).
** If bNot, then show the negated operator, as in "X NOT LIKE Y".
*/
static void showSqlInfix(ShowSql *x, const Expr *pFunc, int bNot){
  sqlite3_str *p = x->pOut;
  const ExprList *pList = pFunc->x.pList;
  if( pFunc->u.zToken[0]=='-' ){
    showSqlExpr(x, pList->a[0].pExpr, SQLPREC_CONCAT);
    sqlite3_str_appendf(p, " %s ", pFunc->u.zToken);
    showSqlExpr(x, pList->a[1].pExpr, SQLPREC_CONCAT+1);
  }else{
    showSqlExpr(x, pList->a[1].pExpr, SQLPREC_CMP);
    sqlite3_str_appendall(p, bNot ? " NOT " : " ");
    showSqlUpper(p, pFunc->u.zToken);
    sqlite3_str_append(p, " ", 1);
    showSqlExpr(x, pList->a[0].pExpr, SQLPREC_CMP);
    if( pList->nExpr==3 ){
      sqlite3_str_appendall(p, " ESCAPE ");
      showSqlExpr(x, pList->a[2].pExpr, SQLPREC_CMP);
    }
  }
}

/*
** The parser sets EP_InfixFunc on the TK_NOT, not on the function, for
** "X NOT LIKE Y".  Return true if pExpr is such a TK_NOT.
*/
static int showSqlIsNotInfix(const ShowSql *x, const Expr *pExpr){
  int bInfix = ExprHasProperty(pExpr, EP_InfixFunc);
#if defined(SQLITE_BUILDING_FOR_COMDB2)
  /* canonical: NOT like(Y,X) is X NOT LIKE Y */
  if( (x->flags & SELECT2SQL_CANONICAL) && pExpr->pLeft
   && pExpr->pLeft->op==TK_FUNCTION && !ExprHasProperty(pExpr->pLeft, EP_TokenOnly)
   && showSqlIsKeywordFunc(pExpr->pLeft->u.zToken)
  ){
    bInfix = 1;
  }
#endif /* defined(SQLITE_BUILDING_FOR_COMDB2) */
  return pExpr->op==TK_NOT && bInfix
      && pExpr->pLeft!=0 && pExpr->pLeft->op==TK_FUNCTION
      && !ExprHasProperty(pExpr->pLeft, EP_TokenOnly)
      && ShowSqlUseXList(pExpr->pLeft) && pExpr->pLeft->x.pList!=0
      && pExpr->pLeft->x.pList->nExpr>=2 && pExpr->pLeft->x.pList->nExpr<=3
      && pExpr->pLeft->u.zToken!=0;
}

/* Skip operators that have no SQL syntax of their own */
static const Expr *showSqlSkip(const Expr *p){
  while( p ){
    if( p->op==TK_SPAN || p->op==TK_IF_NULL_ROW
     || (p->op==TK_COLLATE && !ExprHasProperty(p, EP_Collate))
    ){
      p = p->pLeft;
    }else{
      break;
    }
  }
  return p;
}

/* Return the precedence of the outermost operator of pExpr.  The argument
** must already have been passed through showSqlSkip(). */
static int showSqlPrec(const ShowSql *x, const Expr *pExpr){
  const struct ShowSqlBinOp *pOp;
  if( (pOp = showSqlFindBinOp(pExpr->op))!=0 ) return pOp->prec;
  switch( pExpr->op ){
    case TK_NOT:      return showSqlIsNotInfix(x, pExpr) ? SQLPREC_EQ
                                                      : SQLPREC_NOT;
    case TK_ISNULL:
    case TK_NOTNULL:
    case TK_TRUTH:
    case TK_BETWEEN:
    case TK_IN:       return SQLPREC_EQ;
    case TK_COLLATE:  return SQLPREC_COLLATE;
    case TK_UMINUS:
    case TK_UPLUS:
    case TK_BITNOT:   return SQLPREC_UNARY;
    case TK_FUNCTION: {
      if( showSqlIsInfixFunc(x, pExpr) ){
        return pExpr->u.zToken[0]=='-' ? SQLPREC_CONCAT : SQLPREC_EQ;
      }
      break;
    }
  }
  return SQLPREC_ATOM;
}

/*
** Append SQL for the expression pExpr.  Put parentheses around it if its
** top-level operator binds less tightly than minPrec.
*/
static void showSqlExpr(ShowSql *x, const Expr *pExpr, int minPrec){
  sqlite3_str *p = x->pOut;
  const struct ShowSqlBinOp *pOp;
  int prec;
  pExpr = showSqlSkip(pExpr);
  if( pExpr==0 ){
    sqlite3_str_appendall(p, "NULL");
    return;
  }
  prec = showSqlPrec(x, pExpr);
  if( prec<minPrec ) sqlite3_str_append(p, "(", 1);

  if( (pOp = showSqlFindBinOp(pExpr->op))!=0 ){
    /* All of these operators are left-associative */
    showSqlExpr(x, pExpr->pLeft, prec);
    sqlite3_str_appendf(p, " %s ", pOp->z);
    showSqlExpr(x, pExpr->pRight, prec+1);
  }else{
    switch( pExpr->op ){
      case TK_COLUMN:
      case TK_AGG_COLUMN: {
        if( pExpr->op==TK_COLUMN ){
          showSqlColumn(x, pExpr);
        }else{
          sqlite3_str_appendf(p, "<agg-column %d:%d>",
                              pExpr->iTable, pExpr->iColumn);
          showSqlFail(x);
        }
        break;
      }
      case TK_INTEGER: {
        if( pExpr->flags & EP_IntValue ){
          sqlite3_str_appendf(p, "%d", pExpr->u.iValue);
        }else{
          sqlite3_str_appendall(p, pExpr->u.zToken);
        }
        break;
      }
      case TK_FLOAT:
      case TK_BLOB: {
        /* The token text is the literal, including the x'..' of a blob */
        sqlite3_str_appendall(p, pExpr->u.zToken);
        break;
      }
      case TK_STRING: {
        sqlite3_str_appendf(p, "%Q", pExpr->u.zToken);
        break;
      }
      case TK_NULL: {
        sqlite3_str_appendall(p, "NULL");
        break;
      }
      case TK_TRUEFALSE: {
        sqlite3_str_appendall(p, sqlite3ExprTruthValue(pExpr)?"TRUE":"FALSE");
        break;
      }
      case TK_VARIABLE: {
#if defined(SQLITE_BUILDING_FOR_COMDB2)
        if( x->xVar ){
          if( x->xVar(x->pVarArg, pExpr, p) ) showSqlFail(x);
          break;
        }
#endif /* defined(SQLITE_BUILDING_FOR_COMDB2) */
        if( pExpr->u.zToken ){
          sqlite3_str_appendall(p, pExpr->u.zToken);
        }else{
          sqlite3_str_appendf(p, "?%d", pExpr->iColumn);
        }
        break;
      }
      case TK_ID: {
        showSqlId(p, pExpr->u.zToken);
        break;
      }
      case TK_DOT: {
        showSqlExpr(x, pExpr->pLeft, SQLPREC_ATOM);
        sqlite3_str_append(p, ".", 1);
        showSqlExpr(x, pExpr->pRight, SQLPREC_ATOM);
        break;
      }
      case TK_ASTERISK: {
        sqlite3_str_append(p, "*", 1);
        break;
      }
#ifndef SQLITE_OMIT_CAST
      case TK_CAST: {
        sqlite3_str_appendall(p, "CAST(");
        showSqlExpr(x, pExpr->pLeft, 0);
        sqlite3_str_appendall(p, " AS ");
        sqlite3_str_appendall(p, pExpr->u.zToken);
        sqlite3_str_append(p, ")", 1);
        break;
      }
#endif
      case TK_COLLATE: {
        showSqlExpr(x, pExpr->pLeft, SQLPREC_COLLATE);
        sqlite3_str_appendall(p, " COLLATE ");
        showSqlId(p, pExpr->u.zToken);
        break;
      }
      case TK_NOT: {
        if( showSqlIsNotInfix(x, pExpr) ){
          showSqlInfix(x, pExpr->pLeft, 1);
          break;
        }
        sqlite3_str_appendall(p, "NOT ");
        showSqlExpr(x, pExpr->pLeft, SQLPREC_NOT);
        break;
      }
      case TK_UMINUS:
      case TK_UPLUS:
      case TK_BITNOT: {
        char cOp = pExpr->op==TK_UMINUS ? '-' : pExpr->op==TK_UPLUS ? '+' : '~';
        ShowSql y = *x;
        char *zArg;
        y.pOut = sqlite3_str_new(0);
        showSqlExpr(&y, pExpr->pLeft, SQLPREC_UNARY);
        zArg = sqlite3_str_finish(y.pOut);
#if defined(SQLITE_BUILDING_FOR_COMDB2)
        if( y.failed || zArg==0 ) showSqlFail(x);
#endif /* defined(SQLITE_BUILDING_FOR_COMDB2) */
        /* Avoid forming "--", which starts an SQL comment */
        sqlite3_str_appendf(p, "%c%s%s", cOp,
                            (cOp=='-' && zArg && zArg[0]=='-') ? " " : "",
                            zArg ? zArg : "");
        sqlite3_free(zArg);
        break;
      }
      case TK_ISNULL:
      case TK_NOTNULL: {
        showSqlExpr(x, pExpr->pLeft, SQLPREC_CMP);
        sqlite3_str_appendall(p,
             pExpr->op==TK_ISNULL ? " IS NULL" : " IS NOT NULL");
        break;
      }
      case TK_TRUTH: {
        static const char *const azOp[] = {
           " IS FALSE", " IS TRUE", " IS NOT FALSE", " IS NOT TRUE"
        };
        int i = (pExpr->op2==TK_ISNOT)*2
                   + (pExpr->pRight ? sqlite3ExprTruthValue(
                                  showSqlSkip(pExpr->pRight)) : 0);
        showSqlExpr(x, pExpr->pLeft, SQLPREC_CMP);
        sqlite3_str_appendall(p, azOp[i]);
        break;
      }
      case TK_BETWEEN: {
        assert( ShowSqlUseXList(pExpr) );
        showSqlExpr(x, pExpr->pLeft, SQLPREC_CMP);
        sqlite3_str_appendall(p, " BETWEEN ");
        showSqlExpr(x, pExpr->x.pList->a[0].pExpr, SQLPREC_CMP);
        sqlite3_str_appendall(p, " AND ");
        showSqlExpr(x, pExpr->x.pList->a[1].pExpr, SQLPREC_CMP);
        break;
      }
      case TK_VECTOR: {
        assert( ShowSqlUseXList(pExpr) );
        sqlite3_str_append(p, "(", 1);
        showSqlExprList(x, pExpr->x.pList, 0);
        sqlite3_str_append(p, ")", 1);
        break;
      }
      case TK_CASE: {
        const ExprList *pList = pExpr->x.pList;
        int i;
        assert( ShowSqlUseXList(pExpr) );
        sqlite3_str_appendall(p, "CASE");
        if( pExpr->pLeft ){
          sqlite3_str_append(p, " ", 1);
          showSqlExpr(x, pExpr->pLeft, 0);
        }
        for(i=0; i+1<pList->nExpr; i+=2){
          sqlite3_str_appendall(p, " WHEN ");
          showSqlExpr(x, pList->a[i].pExpr, 0);
          sqlite3_str_appendall(p, " THEN ");
          showSqlExpr(x, pList->a[i+1].pExpr, 0);
        }
        if( i<pList->nExpr ){
          sqlite3_str_appendall(p, " ELSE ");
          showSqlExpr(x, pList->a[i].pExpr, 0);
        }
        sqlite3_str_appendall(p, " END");
        break;
      }
      case TK_AGG_FUNCTION:
      case TK_FUNCTION: {
        const ExprList *pFarg = 0;
#ifndef SQLITE_OMIT_WINDOWFUNC
        const Window *pWin = 0;
#endif
        if( showSqlIsInfixFunc(x, pExpr) ){
          showSqlInfix(x, pExpr, 0);
          break;
        }
        if( !ExprHasProperty(pExpr, EP_TokenOnly) ){
          assert( ShowSqlUseXList(pExpr) );
          pFarg = pExpr->x.pList;
#ifndef SQLITE_OMIT_WINDOWFUNC
          if( ExprHasProperty(pExpr, EP_WinFunc) ) pWin = pExpr->y.pWin;
#endif
        }
        sqlite3_str_appendall(p, pExpr->u.zToken);
        sqlite3_str_append(p, "(", 1);
        if( ExprHasProperty(pExpr, EP_Distinct) ){
          sqlite3_str_appendall(p, "DISTINCT ");
        }
        if( pFarg ){
          showSqlExprList(x, pFarg, 0);
          if( pExpr->pLeft && pExpr->pLeft->op==TK_ORDER ){
            sqlite3_str_appendall(p, " ORDER BY ");
            showSqlExprList(x, pExpr->pLeft->x.pList, SHOWSQL_SORT);
          }
        }else if( sqlite3StrICmp(pExpr->u.zToken, "count")==0 ){
          sqlite3_str_append(p, "*", 1);
        }
        sqlite3_str_append(p, ")", 1);
#ifndef SQLITE_OMIT_WINDOWFUNC
        if( pWin ) showSqlOver(x, pWin);
#endif
        break;
      }
#ifndef SQLITE_OMIT_SUBQUERY
      case TK_EXISTS: {
        assert( ShowSqlUseXSelect(pExpr) );
        sqlite3_str_appendall(p, "EXISTS(");
        showSqlSelect(x, pExpr->x.pSelect);
        sqlite3_str_append(p, ")", 1);
        break;
      }
      case TK_SELECT: {
        assert( ShowSqlUseXSelect(pExpr) );
        sqlite3_str_append(p, "(", 1);
        showSqlSelect(x, pExpr->x.pSelect);
        sqlite3_str_append(p, ")", 1);
        break;
      }
      case TK_IN: {
        showSqlExpr(x, pExpr->pLeft, SQLPREC_CMP);
        sqlite3_str_appendall(p, " IN (");
        if( ShowSqlUseXSelect(pExpr) ){
          showSqlSelect(x, pExpr->x.pSelect);
        }else{
          showSqlExprList(x, pExpr->x.pList, 0);
        }
        sqlite3_str_append(p, ")", 1);
        break;
      }
#endif /* SQLITE_OMIT_SUBQUERY */
      default: {
        sqlite3_str_appendf(p, "<op=%d>", pExpr->op);
        showSqlFail(x);
        break;
      }
    }
  }
  if( prec<minPrec ) sqlite3_str_append(p, ")", 1);
}

/* Append a comma-separated list of expressions */
static void showSqlExprList(ShowSql *x, const ExprList *pList, int flags){
  sqlite3_str *p = x->pOut;
  int i;
  if( pList==0 ) return;
  for(i=0; i<pList->nExpr; i++){
    const struct ExprList_item *pItem = &pList->a[i];
    if( i ) sqlite3_str_append(p, ",", 1);
#if defined(SQLITE_BUILDING_FOR_COMDB2)
    if( (flags & SHOWSQL_SORT)!=0 && (x->flags & SELECT2SQL_ORDER_ORDINAL)!=0
     && pItem->u.x.iOrderByCol>0
    ){
      sqlite3_str_appendf(p, "%d", pItem->u.x.iOrderByCol);
    }else
#endif /* defined(SQLITE_BUILDING_FOR_COMDB2) */
    showSqlExpr(x, pItem->pExpr, 0);
#if defined(SQLITE_BUILDING_FOR_COMDB2)
    if( x->flags & SELECT2SQL_NO_ALIAS ){
      /* no column names */
    }else
#endif /* defined(SQLITE_BUILDING_FOR_COMDB2) */
    if( (flags & SHOWSQL_ALIAS)!=0
     && pItem->zName && !pItem->bSpanIsTab
    ){
      sqlite3_str_appendall(p, " AS ");
      showSqlId(p, pItem->zName);
    }
#if defined(SQLITE_BUILDING_FOR_COMDB2)
    /* name the column as generateColumnNames() would: an expression, not a
    ** column reference, by its original text */
    else if( (flags & SHOWSQL_ALIAS)!=0 && (x->flags & SELECT2SQL_SPAN_ALIAS)!=0
     && pItem->zName==0 && pItem->zSpan && pItem->pExpr->op!=TK_COLUMN
    ){
      sqlite3_str_appendall(p, " AS ");
      showSqlId(p, pItem->zSpan);
    }
#endif /* defined(SQLITE_BUILDING_FOR_COMDB2) */
    if( flags & SHOWSQL_SORT ){
      if( pItem->sortOrder==SQLITE_SO_DESC ) sqlite3_str_appendall(p, " DESC");
    }
  }
}

/*
** COMDB2 MODIFICATION.  Return the cursor of the outer join, in the
** innermost FROM clause in scope, that the WHERE term pTerm came from (its
** ON clause, or a term generated for NATURAL or USING).  Return -1 if pTerm
** is an ordinary WHERE term.
*/
static int showSqlJoinCursor(const ShowSql *x, const Expr *pTerm){
  const SrcList *pSrc;
  int i;
  if( pTerm==0 || !ExprHasProperty(pTerm, EP_FromJoin) ) return -1;
  if( x->pScope==0 || (pSrc = x->pScope->pSrc)==0 ) return -1;
  for(i=1; i<pSrc->nSrc; i++){
    if( pSrc->a[i].iCursor==pTerm->iRightJoinTable ){
      return pTerm->iRightJoinTable;
    }
  }
  return -1;
}

/*
** COMDB2 MODIFICATION.  Return true if the AND-connected terms of pWhere
** include one that belongs to join cursor iCursor (or, for iCursor==-1,
** an ordinary WHERE term).
*/
static int showSqlHasJoinTerm(const ShowSql *x, const Expr *pWhere,
                              int iCursor){
  int iTerm;
  if( pWhere==0 ) return 0;
  iTerm = showSqlJoinCursor(x, pWhere);
  if( pWhere->op==TK_AND && iTerm<0 ){
    return showSqlHasJoinTerm(x, pWhere->pLeft, iCursor)
        || showSqlHasJoinTerm(x, pWhere->pRight, iCursor);
  }
  return iTerm==iCursor;
}

#if defined(SQLITE_BUILDING_FOR_COMDB2)
/*
** Return true if a term of the AND-connected terms of pWhere that belongs to
** join cursor iCursor, met before pTerm, is the same as pTerm.
*/
static int showSqlEqualBefore(
  const ShowSql *x,
  const Expr *pWhere,
  const Expr *pTerm,
  int iCursor,
  int *pbStop
){
  int iTerm;
  if( pWhere==0 || *pbStop ) return 0;
  iTerm = showSqlJoinCursor(x, pWhere);
  if( pWhere->op==TK_AND && iTerm<0 ){
    return showSqlEqualBefore(x, pWhere->pLeft, pTerm, iCursor, pbStop)
        || showSqlEqualBefore(x, pWhere->pRight, pTerm, iCursor, pbStop);
  }
  if( pWhere==pTerm ){
    *pbStop = 1;
    return 0;
  }
  return iTerm==iCursor && sqlite3ExprCompare(0, (Expr*)pWhere, (Expr*)pTerm, -1)==0;
}
#endif /* defined(SQLITE_BUILDING_FOR_COMDB2) */

/*
** COMDB2 MODIFICATION.  Append the AND-connected terms of pWhere that
** belong to join cursor iCursor (or, for iCursor==-1, the ordinary WHERE
** terms), separated by AND.  *pbFirst is true until a term is written.
*/
static void showSqlWhereTerms(
  ShowSql *x,
  const Expr *pWhere,
  int iCursor,
  int *pbFirst
){
  int iTerm;
  if( pWhere==0 ) return;
  iTerm = showSqlJoinCursor(x, pWhere);
  if( pWhere->op==TK_AND && iTerm<0 ){
    showSqlWhereTerms(x, pWhere->pLeft, iCursor, pbFirst);
    showSqlWhereTerms(x, pWhere->pRight, iCursor, pbFirst);
    return;
  }
  if( iTerm!=iCursor ) return;
#if defined(SQLITE_BUILDING_FOR_COMDB2)
  /* canonical: a term once, as a USING or NATURAL join adds its terms again */
  if( x->flags & SELECT2SQL_CANONICAL ){
    int bStop = 0;
    if( showSqlEqualBefore(x, x->pWhere, pWhere, iCursor, &bStop) ) return;
  }
#endif /* defined(SQLITE_BUILDING_FOR_COMDB2) */
  if( !*pbFirst ) sqlite3_str_appendall(x->pOut, " AND ");
  *pbFirst = 0;
  showSqlExpr(x, pWhere, SQLPREC_AND);
}

/*
** COMDB2 MODIFICATION.  Return true if the nested-FROM SELECT pSub has
** ordinary WHERE terms (from the ON clauses of inner joins), in which case
** it cannot be shown as a bare parenthesized join.
*/
static int showSqlHasNestedWhere(const ShowSql *x, const Select *pSub){
  ShowSql y = *x;
  ShowSqlScope scope;
  scope.pSrc = pSub->pSrc;
  scope.pUp = x->pScope;
  y.pScope = &scope;
  y.pWhere = pSub->pWhere;
  return showSqlHasJoinTerm(&y, pSub->pWhere, -1);
}

/* Append the FROM clause (without the FROM keyword) */
static void showSqlSrcList(ShowSql *x, const SrcList *pSrc){
  sqlite3_str *p = x->pOut;
  int i;
  if( pSrc==0 ) return;
  for(i=0; i<pSrc->nSrc; i++){
    const struct SrcList_item *pItem = &pSrc->a[i];
    int jt = pItem->fg.jointype;
    int bConstraint = pItem->pUsing!=0 || pItem->pOn!=0
                   || showSqlHasJoinTerm(x, x->pWhere, pItem->iCursor);
#if defined(SQLITE_BUILDING_FOR_COMDB2)
    /* canonical: an inner join is a comma join, its conditions are in WHERE */
    int bCanonInner = (x->flags & SELECT2SQL_CANONICAL)!=0
                   && (jt & (JT_LEFT|JT_RIGHT))==0;
    if( i>0 && bCanonInner ){
      sqlite3_str_appendall(p, ", ");
    }else
#endif /* defined(SQLITE_BUILDING_FOR_COMDB2) */
    if( i>0 ){
      if( jt & JT_NATURAL ) sqlite3_str_appendall(p, " NATURAL");
      if( (jt & (JT_LEFT|JT_RIGHT))==(JT_LEFT|JT_RIGHT) ){
        sqlite3_str_appendall(p, " FULL JOIN ");
      }else if( jt & JT_LEFT ){
        sqlite3_str_appendall(p, " LEFT JOIN ");
      }else if( jt & JT_RIGHT ){
        sqlite3_str_appendall(p, " RIGHT JOIN ");
      }else if( jt & JT_CROSS ){
        sqlite3_str_appendall(p, " CROSS JOIN ");
      }else if( bConstraint || (jt & JT_NATURAL) ){
        sqlite3_str_appendall(p, " JOIN ");
      }else{
        sqlite3_str_appendall(p, ", ");
      }
    }
#if defined(SQLITE_BUILDING_FOR_COMDB2)
    /* a view, as the legacy dohsql converter shows it: by name */
    if( pItem->pSelect && !(pItem->zName && (x->flags & SELECT2SQL_VIEW_NAMES)) ){
#else /* defined(SQLITE_BUILDING_FOR_COMDB2) */
    if( pItem->pSelect ){
#endif /* defined(SQLITE_BUILDING_FOR_COMDB2) */
      sqlite3_str_append(p, "(", 1);
      if( (pItem->pSelect->selFlags & SF_NestedFrom)!=0
       && !showSqlHasNestedWhere(x, pItem->pSelect)
      ){
        /* A parenthesized join:  FROM (a JOIN b).  COMDB2 MODIFICATION:
        ** its outer-join ON clauses are in the WHERE clause of the
        ** nested SELECT. */
        const Select *pSub = pItem->pSelect;
        const Expr *pSavedWhere = x->pWhere;
        ShowSqlScope scope;
        scope.pSrc = pSub->pSrc;
        scope.pUp = x->pScope;
        x->pScope = &scope;
        x->pWhere = pSub->pWhere;
        showSqlSrcList(x, pSub->pSrc);
        x->pScope = scope.pUp;
        x->pWhere = pSavedWhere;
      }else{
        showSqlSelect(x, pItem->pSelect);
      }
      sqlite3_str_append(p, ")", 1);
    }else{
      if( pItem->zDatabase ){
        showSqlId(p, pItem->zDatabase);
        sqlite3_str_append(p, ".", 1);
      }
      showSqlId(p, pItem->zName);
      if( pItem->fg.isTabFunc ){
        sqlite3_str_append(p, "(", 1);
        showSqlExprList(x, pItem->u1.pFuncArg, 0);
        sqlite3_str_append(p, ")", 1);
      }
    }
    if( pItem->zAlias ){
      sqlite3_str_appendall(p, " AS ");
      showSqlId(p, pItem->zAlias);
    }
    if( pItem->fg.isIndexedBy ){
      sqlite3_str_appendall(p, " INDEXED BY ");
      showSqlId(p, pItem->u1.zIndexedBy);
    }else if( pItem->fg.notIndexed ){
      sqlite3_str_appendall(p, " NOT INDEXED");
    }
#if defined(SQLITE_BUILDING_FOR_COMDB2)
    if( bCanonInner ){
      /* its conditions are in WHERE */
    }else
#endif /* defined(SQLITE_BUILDING_FOR_COMDB2) */
    if( i>0 && !(jt & JT_NATURAL) ){
      if( pItem->pUsing ){
        sqlite3_str_appendall(p, " USING(");
        showSqlIdList(p, pItem->pUsing);
        sqlite3_str_append(p, ")", 1);
      }else if( pItem->pOn ){
        sqlite3_str_appendall(p, " ON ");
        showSqlExpr(x, pItem->pOn, 0);
      }else if( showSqlHasJoinTerm(x, x->pWhere, pItem->iCursor) ){
        int bFirst = 1;
        sqlite3_str_appendall(p, " ON ");
        showSqlWhereTerms(x, x->pWhere, pItem->iCursor, &bFirst);
      }
    }
  }
}

/* Append a WITH clause, followed by a space */
static void showSqlWith(ShowSql *x, const With *pWith){
  sqlite3_str *p = x->pOut;
  int i;
  int bRecursive = 0;
  if( pWith==0 || pWith->nCte<=0 ) return;
  for(i=0; i<pWith->nCte; i++){
    const Select *pS;
    for(pS=pWith->a[i].pSelect; pS; pS=pS->pPrior){
      if( pS->selFlags & SF_Recursive ) bRecursive = 1;
    }
  }
  sqlite3_str_appendall(p, bRecursive ? "WITH RECURSIVE " : "WITH ");
  for(i=0; i<pWith->nCte; i++){
    const struct Cte *pCte = &pWith->a[i];
    if( i ) sqlite3_str_append(p, ",", 1);
    showSqlId(p, pCte->zName);
    if( pCte->pCols && pCte->pCols->nExpr>0 ){
      int j;
      sqlite3_str_append(p, "(", 1);
      for(j=0; j<pCte->pCols->nExpr; j++){
        if( j ) sqlite3_str_append(p, ",", 1);
        showSqlId(p, pCte->pCols->a[j].zName);
      }
      sqlite3_str_append(p, ")", 1);
    }
    sqlite3_str_appendall(p, " AS ");
    sqlite3_str_append(p, "(", 1);
    showSqlSelect(x, pCte->pSelect);
    sqlite3_str_append(p, ")", 1);
  }
  sqlite3_str_append(p, " ", 1);
}

/* ORDER BY and LIMIT clauses of p, with a leading space */
static void showSqlTail(ShowSql *x, const Select *p){
  sqlite3_str *p2 = x->pOut;
  if( p->pOrderBy ){
    sqlite3_str_appendall(p2, " ORDER BY ");
    showSqlExprList(x, p->pOrderBy, SHOWSQL_SORT);
  }
  if( p->pLimit ){
    sqlite3_str_appendall(p2, " LIMIT ");
    showSqlExpr(x, p->pLimit->pLeft, 0);
    if( p->pLimit->pRight ){
      sqlite3_str_appendall(p2, " OFFSET ");
      showSqlExpr(x, p->pLimit->pRight, 0);
    }
  }
}

/*
** One simple SELECT, without ORDER BY and LIMIT and without any
** compound-select operator.  If bValuesCont is true then this term is a
** continuation of a multi-row VALUES clause and so omits the keyword.
*/
static void showSqlCore(ShowSql *x, const Select *p, int bValuesCont){
  sqlite3_str *s = x->pOut;
  ShowSqlScope scope;
  const Expr *pSavedWhere = x->pWhere;
  scope.pSrc = p->pSrc;
  scope.pUp = x->pScope;
  x->pScope = &scope;
  x->pWhere = p->pWhere;
  if( (p->selFlags & SF_Values)!=0 && p->pEList!=0 ){
    /* One row of a VALUES clause */
    if( !bValuesCont ) sqlite3_str_appendall(s, "VALUES");
    sqlite3_str_append(s, "(", 1);
    showSqlExprList(x, p->pEList, 0);
    sqlite3_str_append(s, ")", 1);
  }else{
    sqlite3_str_appendall(s, "SELECT ");
    if( p->selFlags & SF_Distinct ) sqlite3_str_appendall(s, "DISTINCT ");
    if( p->pEList ){
      showSqlExprList(x, p->pEList, SHOWSQL_ALIAS);
    }else{
      sqlite3_str_append(s, "*", 1);
    }
    if( p->pSrc && p->pSrc->nSrc>0 ){
      sqlite3_str_appendall(s, " FROM ");
      showSqlSrcList(x, p->pSrc);
    }
    if( p->pWhere && showSqlHasJoinTerm(x, p->pWhere, -1) ){
      int bFirst = 1;
      sqlite3_str_appendall(s, " WHERE ");
      showSqlWhereTerms(x, p->pWhere, -1, &bFirst);
    }
    if( p->pGroupBy ){
      sqlite3_str_appendall(s, " GROUP BY ");
      showSqlExprList(x, p->pGroupBy, 0);
    }
    if( p->pHaving ){
      sqlite3_str_appendall(s, " HAVING ");
      showSqlExpr(x, p->pHaving, 0);
    }
#ifndef SQLITE_OMIT_WINDOWFUNC
    if( p->pWinDefn ){
      const Window *pWin;
      sqlite3_str_appendall(s, " WINDOW ");
      for(pWin=p->pWinDefn; pWin; pWin=pWin->pNextWin){
        if( pWin!=p->pWinDefn ) sqlite3_str_append(s, ",", 1);
        showSqlId(s, pWin->zName);
        sqlite3_str_appendall(s, " AS ");
        showSqlWindowSpec(x, pWin);
      }
    }
#endif
  }
  x->pScope = scope.pUp;
  x->pWhere = pSavedWhere;
}

/*
** Show the terms of a compound SELECT, from left to right.  Only the
** right-most term pTop carries the ORDER BY and LIMIT of the whole
** compound.  Should some other term have its own, it is wrapped in
** a subquery.
*/
static void showSqlTerms(ShowSql *x, const Select *p, const Select *pTop){
  sqlite3_str *s = x->pOut;
  int bValuesCont = 0;
  if( p->pPrior ){
    const char *zOp = "UNION";
    showSqlTerms(x, p->pPrior, pTop);
    switch( p->op ){
      case TK_ALL:         zOp = "UNION ALL";  break;
      case TK_INTERSECT:   zOp = "INTERSECT";  break;
      case TK_EXCEPT:      zOp = "EXCEPT";     break;
    }
    if( p->op==TK_ALL
     && (p->selFlags & SF_Values)!=0 && (p->pPrior->selFlags & SF_Values)!=0
    ){
      sqlite3_str_append(s, ",", 1);
      bValuesCont = 1;
    }else{
      sqlite3_str_appendf(s, " %s ", zOp);
    }
  }
  if( p!=pTop && (p->pOrderBy || p->pLimit) ){
    sqlite3_str_appendall(s, "SELECT * FROM (");
    showSqlCore(x, p, bValuesCont);
    showSqlTail(x, p);
    sqlite3_str_append(s, ")", 1);
  }else{
    showSqlCore(x, p, bValuesCont);
  }
}

/* Append a complete SELECT statement. */
static void showSqlSelect(ShowSql *x, const Select *p){
  ShowSqlScope scope;
  if( p==0 ){
    sqlite3_str_appendall(x->pOut, "<nil-select>");
    showSqlFail(x);
    return;
  }
  showSqlWith(x, p->pWith);
  showSqlTerms(x, p, p);
  /* The ORDER BY and LIMIT of a compound refer to its result columns, but
  ** the FROM clause of the right-most term is as good a scope as any. */
  scope.pSrc = p->pSrc;
  scope.pUp = x->pScope;
  x->pScope = &scope;
  showSqlTail(x, p);
  x->pScope = scope.pUp;
}

#if defined(SQLITE_BUILDING_FOR_COMDB2)
/* Finish the text of x: NULL if out of memory, or if strict and it failed */
static char *showSqlFinish(ShowSql *x){
  char *z = sqlite3_str_finish(x->pOut);
  if( z && x->failed && (x->flags & SELECT2SQL_STRICT) ){
    sqlite3_free(z);
    z = 0;
  }
  return z;
}

/*
** Return SQL text that has (approximately) the meaning of the Select object p,
** obtained from sqlite3_malloc(), or NULL if out of memory.  The caller frees
** it with sqlite3_free().  See the comment above for limitations.
**
** flags are SELECT2SQL_*: with SELECT2SQL_STRICT, anything not understood
** returns NULL rather than show as <...>.  xVar, if not NULL, shows each bound
** parameter; it returns nonzero to fail the conversion.
*/
char *sqlite3SelectToSql(const Select *p, int flags, Select2SqlVar xVar, void *pVarArg){
  ShowSql x;
  memset(&x, 0, sizeof(x));
  x.pOut = sqlite3_str_new(0);
  x.flags = flags;
  x.xVar = xVar;
  x.pVarArg = pVarArg;
  if( p && (flags & SELECT2SQL_NO_TAIL) ){
    /* the caller adds its own ORDER BY and LIMIT */
    showSqlWith(&x, p->pWith);
    showSqlTerms(&x, p, p);
  }else{
    showSqlSelect(&x, p);
  }
  return showSqlFinish(&x);
}

/*
** Return SQL text for the expression pExpr, resolved within the FROM clause
** of pScope (may be NULL), as sqlite3SelectToSql() shows it.
*/
char *sqlite3ExprToSql(const Select *pScope, const Expr *pExpr, int flags,
                       Select2SqlVar xVar, void *pVarArg){
  ShowSql x;
  ShowSqlScope scope;
  memset(&x, 0, sizeof(x));
  x.pOut = sqlite3_str_new(0);
  x.flags = flags;
  x.xVar = xVar;
  x.pVarArg = pVarArg;
  if( pScope ){
    scope.pSrc = pScope->pSrc;
    scope.pUp = 0;
    x.pScope = &scope;
  }
  showSqlExpr(&x, pExpr, 0);
  return showSqlFinish(&x);
}

/* SQL text for the Select object p, for debugging; see sqlite3SelectToSql() */
char *sqlite3ShowSelectAsSql(const Select *p){
  return sqlite3SelectToSql(p, 0, 0, 0);
}
#else /* defined(SQLITE_BUILDING_FOR_COMDB2) */
/*
** Print on standard output SQL text that has (approximately) the meaning of
** the Select object p.  See the comment above for limitations.
*/
void sqlite3ShowSelectAsSql(const Select *p){
  ShowSql x;
  char *z;
  x.pOut = sqlite3_str_new(0);
  x.pScope = 0;
  x.pWhere = 0;
  showSqlSelect(&x, p);
  z = sqlite3_str_finish(x.pOut);
  fprintf(stdout, "%s;\n", z ? z : "<out of memory>");
  fflush(stdout);
  sqlite3_free(z);
}
#endif /* defined(SQLITE_BUILDING_FOR_COMDB2) */
/* End of sqlite3ShowSelectAsSql()
******************************************************************************/

#endif /* defined(SQLITE_BUILDING_FOR_COMDB2) || defined(SQLITE_DEBUG) */
