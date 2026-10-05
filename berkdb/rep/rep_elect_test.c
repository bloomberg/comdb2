/*
 * Election vote tally regression tests.
 *
 * The debug_rep_elect_test tunable runs one scenario at startup, while a
 * replicant whose peers never come up waits for a master.  The test plays
 * the peers by feeding forged VOTE1s to __rep_process_message, then checks
 * the vote1 tally.
 *
 * tally_full: peers fill the tally to its allocated size, then we tally our
 * own vote the way __rep_elect does.  This used to write past the tally.
 *
 * grow_keeps_votes: a peer reporting more sites makes the tally grow.  The
 * votes already counted must still be in the grown tally.
 */

#include "db_config.h"

#include <sys/types.h>
#include <errno.h>
#include <stdio.h>
#include <string.h>

#include "db_int.h"
#include "dbinc/db_swap.h"
#include "dbinc/log.h"
#include "logmsg.h"
#include "intern_strings.h"

#define	NPEERS	3

/* Feed __rep_process_message a vote1 from a forged peer. */
static void
inject_vote1(dbenv, from, nsites)
	DB_ENV *dbenv;
	char *from;
	int nsites;
{
	DB_LOG *dblp;
	DB_REP *db_rep;
	DBT control, rec;
	DB_LSN ret_lsn;
	REP *rep;
	REP_CONTROL rp;
	REP_VOTE_INFO vi;
	REP_GEN_VOTE_INFO vig;
	u_int32_t commit_gen, egen, newgen;
	char *eid, *newmaster;
	int ret;

	db_rep = dbenv->rep_handle;
	rep = db_rep->region;
	dblp = dbenv->lg_handle;

	memset(&rp, 0, sizeof(rp));
	rp.rep_version = DB_REPVERSION;
	rp.log_version = DB_LOGVERSION;
	R_LOCK(dbenv, &dblp->reginfo);
	rp.lsn = ((LOG *)dblp->reginfo.primary)->lsn;
	R_UNLOCK(dbenv, &dblp->reginfo);
	MUTEX_LOCK(dbenv, db_rep->rep_mutexp);
	rp.gen = rep->gen;
	egen = rep->egen;
	MUTEX_UNLOCK(dbenv, db_rep->rep_mutexp);

	memset(&control, 0, sizeof(control));
	control.data = &rp;
	control.size = sizeof(rp);
	memset(&rec, 0, sizeof(rec));

	if (dbenv->attr.elect_highest_committed_gen) {
		memset(&vig, 0, sizeof(vig));
		vig.egen = egen;
		vig.nsites = nsites;
		vig.priority = 1;
		if (LOG_SWAPPED())
			__rep_gen_vote_info_swap(&vig);
		rp.rectype = REP_GEN_VOTE1;
		rec.data = &vig;
		rec.size = sizeof(vig);
	} else {
		memset(&vi, 0, sizeof(vi));
		vi.egen = egen;
		vi.nsites = nsites;
		vi.priority = 1;
		if (LOG_SWAPPED())
			__rep_vote_info_swap(&vi);
		rp.rectype = REP_VOTE1;
		rec.data = &vi;
		rec.size = sizeof(vi);
	}
	if (LOG_SWAPPED())
		__rep_control_swap(&rp);

	eid = from;
	ret = dbenv->rep_process_message(dbenv, &control, &rec, &eid, &ret_lsn,
	    &commit_gen, &newgen, &newmaster, 1);
	logmsg(LOGMSG_USER, "rep_elect_test: vote1 from %s nsites %d "
	    "returned %d\n", from, nsites, ret);
}

/*
 * Check that the vote1 tally fits its allocation and holds exactly the
 * expected voters.  Called with rep_mutexp held.
 */
static int
check_tally(dbenv, rep, when, voters, nvoters)
	DB_ENV *dbenv;
	REP *rep;
	const char *when;
	char **voters;
	int nvoters;
{
	REP_VTALLY *tally;
	int i;

	logmsg(LOGMSG_USER, "rep_elect_test: %s: sites %d nsites %d "
	    "asites %d\n", when, rep->sites, rep->nsites, rep->asites);
	if (rep->sites > rep->asites) {
		logmsg(LOGMSG_USER, "rep_elect_test: FAIL: tally overflow: "
		    "sites %d > asites %d\n", rep->sites, rep->asites);
		return (1);
	}
	if (rep->sites != nvoters) {
		logmsg(LOGMSG_USER, "rep_elect_test: FAIL: sites %d, "
		    "expected %d\n", rep->sites, nvoters);
		return (1);
	}
	tally = R_ADDR((REGINFO *)dbenv->reginfo, rep->tally_off);
	for (i = 0; i < nvoters; i++)
		if (tally[i].eid != voters[i]) {
			logmsg(LOGMSG_USER, "rep_elect_test: FAIL: tally[%d] "
			    "is %s, expected %s\n", i,
			    tally[i].eid ? tally[i].eid : "(null)", voters[i]);
			return (1);
		}
	return (0);
}

/*
 * __rep_elect_test --
 *	Run an election tally test scenario.  Returns 0 if it passed.
 *
 * PUBLIC: int __rep_elect_test __P((DB_ENV *, const char *));
 */
int
__rep_elect_test(dbenv, scenario)
	DB_ENV *dbenv;
	const char *scenario;
{
	DB_REP *db_rep;
	REP *rep;
	int (*can_vote) __P((DB_ENV *, const char *));
	char *voters[NPEERS + 1], name[64];
	int asites, bad, full, i;

	full = strcmp(scenario, "tally_full") == 0;
	if (!full && strcmp(scenario, "grow_keeps_votes") != 0) {
		logmsg(LOGMSG_USER, "rep_elect_test: unknown scenario '%s'\n",
		    scenario);
		return (EINVAL);
	}
	db_rep = dbenv->rep_handle;
	rep = db_rep->region;
	for (i = 0; i < NPEERS; i++) {
		snprintf(name, sizeof(name), "rep-elect-test-peer-%d", i + 1);
		voters[i] = intern(name);
	}

	/* Votes are only taken from sanctioned nodes; our peers are forged. */
	can_vote = dbenv->rep_can_vote;
	dbenv->rep_can_vote = NULL;
	asites = 0;

	if (full) {
		/* Every peer says there are NPEERS sites: the tally is full. */
		for (i = 0; i < NPEERS; i++)
			inject_vote1(dbenv, voters[i], NPEERS);
	} else {
		/* The last peer knows more sites than fit in the tally. */
		for (i = 0; i < NPEERS - 1; i++)
			inject_vote1(dbenv, voters[i], NPEERS - 1);
		asites = rep->asites;
		inject_vote1(dbenv, voters[NPEERS - 1], 2 * NPEERS);
	}

	MUTEX_LOCK(dbenv, db_rep->rep_mutexp);
	bad = check_tally(dbenv, rep, "peers voted", voters, NPEERS);
	if (!bad && (full ? rep->asites != NPEERS : rep->asites <= asites)) {
		logmsg(LOGMSG_USER, "rep_elect_test: FAIL: setup: asites %d\n",
		    rep->asites);
		bad = 1;
	}
	if (full && !bad) {
		/* Tally our own vote, as __rep_elect does. */
		voters[NPEERS] = rep->eid;
		(void)__rep_tally(dbenv, rep, rep->eid, &rep->sites,
		    rep->egen, rep->tally_off, __func__, __LINE__);
		bad = check_tally(dbenv, rep, "we voted", voters, NPEERS + 1);
	}
	__rep_elect_done(dbenv, rep, 0, __func__, __LINE__);
	MUTEX_UNLOCK(dbenv, db_rep->rep_mutexp);

	dbenv->rep_can_vote = can_vote;
	logmsg(LOGMSG_USER, "rep_elect_test: %s %s\n", scenario,
	    bad ? "FAILED" : "PASSED");
	return (bad);
}
