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

#ifndef _OSQLSESSION_H_
#define _OSQLSESSION_H_

#include "comdb2.h"
#include "errstat.h"
#include "comdb2uuid.h"
#include "sqloffload.h"

typedef struct osql_req osql_req_t;
typedef struct osql_uuid_req osql_uuid_req_t;

/**
 * Creates an sock osql session and add it to the repository
 * Returns created object if success, NULL otherwise
 *
 */
osql_sess_t *osql_sess_create(const char *sql, int sqlen, char *tzname, int type, unsigned long long rqid, uuid_t uuid,
                              const char *host, int is_reorder_on, int is_final);

/**
 * Terminates an in-use osql session (for which we could potentially
 * receive message from sql thread).
 * Returns 0 if success
 *
 * NOTE: it is possible to inline clean a request on master bounce,
 * which starts by unlinking the session first, and freeing bplog afterwards
 */
int osql_sess_close(osql_sess_t **sess, int is_linked);

/**
 * Register client
 * Prevent temporary the session destruction
 * Returns -1 if the session is dispatched
 *
 */
int osql_sess_addclient(osql_sess_t *sess);

/**
 * Unregister client
 *
 */
int osql_sess_remclient(osql_sess_t *sess);

/**
 * Log query to the reqlog
 */
void osql_sess_reqlogquery(osql_sess_t *sess, struct reqlogger *reqlog);

/**
 * Session information
 * Return malloc-ed string:
 * sess_type rqid uuid local/remote host
 *
 */
#define OSQL_SESS_INFO_LEN 256
char *osql_sess_info(osql_sess_t *sess);

/**
 * Handles a new op received for session "uuid"
 * It saves the packet in the local bplog
 * Return 0 if success
 * Set found if the session is found or not
 *
 */
int osql_sess_rcvop(uuid_t uuid, int type, void *data, int datalen, int *found);

int osql_sess_queryid(osql_sess_t *sess);

/**
 * Terminate a session if the session is not yet completed/dispatched
 * and the node matches the session source;
 * Return
 *    0 if session can be terminated by caller
 *    1 otherwise (if session was already dispatched, node mismatch)
 *
 * NOTE: this should be called under osql repository lock
 */
int osql_sess_try_terminate(osql_sess_t *psess, const char *node);

/**
 * Cancel a dispatched session that no writer thread has started yet.
 * Returns 1 if cancelled.  Call under the osql repository lock.
 */
int osql_sess_cancel(osql_sess_t *psess);

/**
 * Claim a dispatched session for a writer thread.
 * Returns 0 if it may run, 1 if it was cancelled.
 */
int osql_sess_start(osql_sess_t *psess);

int osql_sess_is_cancelled(osql_sess_t *psess);

/**
 * Save a schema change object inside session
 *
 */
int osql_sess_save_sc(osql_sess_t *sess, char *rpl, int rplen);

/**
 * Save the list of schema changes serialized into llmeta
 *
 */
int osql_sess_save_sc_list(osql_sess_t *sess);

/**
 * Remove sc list from llmeta
 *
 */
int osql_delete_sc_list_int(uuid_t uuid, tran_type *trans, const char *f, int l);
/* mark the 2pc sc_list of uuid may_vote: from here it may vote yes */
int osql_sc_list_mark_may_vote(uuid_t uuid);
#define osql_delete_sc_list(uuid, trans) osql_delete_sc_list_int((uuid), (trans), __func__, __LINE__)

/**
 * Coordinator has asked this participant to prepare it's osql schedule
 */
int osql_prepare(const char *dist_txnid, const char *coordinator_dbname, const char *coordinator_tier,
                 const char *coordinator_master);

/**
 * Coordinator has asked this participant to discard it's osql schedule
 */
int osql_discard(const char *dist_txnid);

/**
 * The 32-bit id comdb2_locks.client_id carries for this session
 */
uint32_t osql_sess_client_id(unsigned long long rqid, uuid_t uuid);

/**
 * Latch the client behind this write, and the statement it is applying,
 * for comdb2_active_osqls. Diagnostic only.
 */
void osql_sess_set_clientinfo(osql_sess_t *sess, const char *taskname, int pid);
void osql_sess_set_fingerprint(osql_sess_t *sess, const unsigned char *fingerprint);

#endif
