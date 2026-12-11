/*
   Copyright 2026, Bloomberg Finance L.P.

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

#ifndef _BT_NOLOCK_H_
#define	_BT_NOLOCK_H_

/* Results of __bam_nolock_touch (bt_nolock.c) */
enum {
	BT_NOLOCK_OK = 0,	/* the leaf was brought into the buffer pool */
	BT_NOLOCK_NOPAGE,	/* a page could not be had (past the file end) */
	BT_NOLOCK_BADPAGE,	/* not a btree page of the expected level */
	BT_NOLOCK_BADENTRY,	/* entry count, offset or length off the page */
	BT_NOLOCK_UNSUPPORTED,	/* an overflow key, or not the default compare */
	BT_NOLOCK_NRESULTS
};

int __bam_nolock_touch(DB *, const DBT *);
int __bam_nolock_leaf(DB *, const DBT *, db_pgno_t *);

#ifdef COMDB2_TEST
int __bam_nolock_fuzz(DB *, int, unsigned int, u_int64_t *);
#endif

#endif
