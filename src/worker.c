#include <errno.h>
#include <inttypes.h>
#include <string.h>
#include <unistd.h>

#define PG_PRELUDE_IMPL
#include "pg_prelude.h"

#include "curl_prelude.h"

#include "core.h"
#include "errors.h"
#include "event.h"
#include "util.h"

#include <storage/pmsignal.h>

#define MIN_LIBCURL_VERSION_NUM                                                                    \
  0x075300 // This is the 7.83.0 version in hex as defined in curl/curlver.h
#define REQUIRED_LIBCURL_ERR_MSG                                                                   \
  "libcurl >= 7.83.0 is required, we use the curl_easy_nextheader() function added in this "       \
  "version"
_Static_assert(LIBCURL_VERSION_NUM,
               REQUIRED_LIBCURL_ERR_MSG); // test for older libcurl versions that don't even have
                                          // LIBCURL_VERSION_NUM defined (e.g. libcurl 6.5).
_Static_assert(LIBCURL_VERSION_NUM >= MIN_LIBCURL_VERSION_NUM, REQUIRED_LIBCURL_ERR_MSG);

PG_MODULE_MAGIC;

typedef enum {
  WORKER_WAIT_NO_TIMEOUT,
  WORKER_WAIT_ONE_SECOND,
} WorkerWait;

typedef enum {
  EXTENSION_LOCKED,
  EXTENSION_NOT_LOADED,
  EXTENSION_LOCK_CONFLICT, // another session holds or waits for a lock on the tables
} ExtensionLock;

static NetShared  *net_shared              = NULL;
static WorkerSlot *my_slot                 = NULL; // only set in the worker process
static CURLM      *curl_mhandle            = NULL;
static bool        curl_global_initialized = false;

static const int    curl_handle_event_timeout_ms = 1000;
static const int    net_worker_restart_time_sec  = 1;
static const int    net_max_backoff_sec          = 60;
static const uint32 net_max_connect_failures     = 16; // keeps the backoff shift in range
static const long   no_timeout                   = -1L;
static bool         connecting                   = false;
static bool         wake_commit_cb_active        = false;
static bool         wake_commit_cb_registered    = false;
static const size_t total_extension_tables       = 2;

static char *guc_ttl;
static int   guc_batch_size;
static char *guc_database_name;
static char *guc_username;
static int   guc_retry_base_delay_milliseconds;
static int   guc_retry_max_delay_milliseconds;

#if PG15_GTE
static shmem_request_hook_type prev_shmem_request_hook = NULL;
#endif

static shmem_startup_hook_type prev_shmem_startup_hook = NULL;
static volatile sig_atomic_t   got_sighup              = false;

void _PG_init(void);

#if PG_VERSION_NUM >= 180000
PGDLLEXPORT pg_noreturn void pg_net_worker(Datum main_arg);
#else
PGDLLEXPORT void pg_net_worker(Datum main_arg) pg_attribute_noreturn();
#endif

/*
 * Set the shared latch.
 *
 * It avoids a narrow race condition in which the latch is set to
 * NULL by the pg_net background worker between checking the latch
 * pointer for null and calling SetLatch. To avoid this race the
 * latch in the WorkerSlot struct is marked as a volatile
 * pointer. This volatile pointer is then loaded once in this
 * function and only that loaded value is then checked for NULL
 * and passed to SetLatch.
 */
static void SetSharedLatch(WorkerSlot *slot) {
  Latch *latch = slot->latch;
  if (latch) SetLatch(latch);
}

// a slot is in use while a worker is registered for it or owns it
static bool is_active(WorkerSlot *slot) {
  return pg_atomic_read_u32(&slot->registered) || pg_atomic_read_u32(&slot->pid);
}

PG_FUNCTION_INFO_V1(worker_restart);
Datum worker_restart(__attribute__((unused)) PG_FUNCTION_ARGS) {
  bool result = DatumGetBool(DirectFunctionCall1(pg_reload_conf, (Datum)NULL)); // reload the config

  Latch *latches[NET_MAX_DATABASES];
  int    nlatches = 0;

  SpinLockAcquire(&net_shared->mutex);
  for (int i = 0; i < NET_MAX_DATABASES; i++) {
    WorkerSlot *slot = &net_shared->slots[i];
    if (!is_active(slot)) continue;

    pg_atomic_write_u32(&slot->connect_failures, 0);
    pg_atomic_write_u32(&slot->got_restart, 1);
    pg_atomic_fetch_add_u32(&slot->restarts, 1);
    if (slot->latch) latches[nlatches++] = slot->latch;
  }
  SpinLockRelease(&net_shared->mutex);

  for (int i = 0; i < nlatches; i++)
    SetLatch(latches[i]);

  PG_RETURN_BOOL(result); // TODO is not necessary to return a bool here, but we do it to maintain
                          // backward compatibility
}

// The restarts a slot had when the caller started to wait
typedef struct {
  uint32 requested;
  uint32 served;
} RestartSnapshot;

// unused, running, or unable to connect until something changes, with no restart pending
static bool is_settled(WorkerSlot *slot, RestartSnapshot before) {
  if (!is_active(slot)) return true;

  // restarts that keep coming must not hold back a caller whose own ones are served
  uint32 served = pg_atomic_read_u32(&slot->restarts_served);
  if (served != before.served && (int32)(served - before.requested) >= 0) return true;

  if (pg_atomic_read_u32(&slot->got_restart)) return false;
  pg_read_barrier(); // pairs with take_restart()

  uint32 status = pg_atomic_read_u32(&slot->status);
  return status == WS_RUNNING || status == WS_UNAVAILABLE;
}

// PostgreSQL 15 and older can miss the exit of a worker and then start its successor only at the
// next wake up of the postmaster.
static void nudge_postmaster(void) {
#if PG_VERSION_NUM < 160000
  SendPostmasterSignal(PMSIGNAL_BACKGROUND_WORKER_CHANGE);
#endif
}

static void wait_until_settled(WorkerSlot *slot, RestartSnapshot before) {
  if (is_settled(slot, before)) // fast return without sleeping, in case condition is fulfilled
    return;

  ConditionVariablePrepareToSleep(&net_shared->cv);
  while (!is_settled(slot, before)) {
    // the timeout bounds the cost of a missed broadcast
    if (ConditionVariableTimedSleep(&net_shared->cv, 1000, PG_WAIT_EXTENSION)) nudge_postmaster();
  }
  ConditionVariableCancelSleep();
}

PG_FUNCTION_INFO_V1(wait_until_running);
Datum wait_until_running(__attribute__((unused)) PG_FUNCTION_ARGS) {
  RestartSnapshot before[NET_MAX_DATABASES];

  for (int i = 0; i < NET_MAX_DATABASES; i++) {
    before[i].served    = pg_atomic_read_u32(&net_shared->slots[i].restarts_served);
    before[i].requested = pg_atomic_read_u32(&net_shared->slots[i].restarts);
  }

  // the first worker registers the others before it settles
  for (int i = 0; i < NET_MAX_DATABASES; i++)
    wait_until_settled(&net_shared->slots[i], before[i]);

  PG_RETURN_VOID();
}

// the slot of the worker connected to this backend's database, NULL if there is none
static WorkerSlot *find_database_slot(void) {
  static int cached = 0;

  // a worker publishes its database before its first scan, which sees what was committed earlier
  pg_memory_barrier();

  for (int n = 0; n < NET_MAX_DATABASES; n++) {
    int i = (cached + n) % NET_MAX_DATABASES;
    if (pg_atomic_read_u32(&net_shared->slots[i].dboid) == MyDatabaseId) {
      cached = i;
      return &net_shared->slots[i];
    }
  }

  return NULL;
}

// only wake at commit time to prevent excessive and unnecessary wakes.
// e.g only one wake when doing `select
// net.http_get('http://localhost:8080/pathological?status=200') from generate_series(1,100000);`
static void wake_at_commit(XactEvent event, __attribute__((unused)) void *arg) {
  elog(DEBUG2, "pg_net xact callback received: %s", xact_event_name(event));

  switch (event) {
  case XACT_EVENT_COMMIT:
  case XACT_EVENT_PARALLEL_COMMIT:
    if (wake_commit_cb_active) {
      WorkerSlot *slot     = find_database_slot();
      uint32      expected = 0;
      bool success = slot && pg_atomic_compare_exchange_u32(&slot->should_wake, &expected, 1);

      if (!slot) { // the worker may be one the postmaster has not restarted
        static TimestampTz nudged_at = 0;
        TimestampTz        now       = GetCurrentTimestamp();
        if (TimestampDifferenceExceeds(nudged_at, now, 1000)) {
          nudge_postmaster();
          nudged_at = now;
        }
      }

      if (success) {
        // only wake the worker on first put, so if many concurrent wakes come we only
        // wake once
        SetSharedLatch(slot);
      }

      wake_commit_cb_active = false;
    }
    break;
  // TODO: `PREPARE TRANSACTION 'xx';` and `COMMIT PREPARED TRANSACTION 'xx';` do not wake the
  // worker automatically, they require a manual `net.wake()` These are disabled by default and
  // rarely used, see `max_prepared_transactions`
  // https://www.postgresql.org/docs/17/runtime-config-resource.html#GUC-MAX-PREPARED-TRANSACTIONS
  case XACT_EVENT_PREPARE:
  // abort the callback on rollback
  case XACT_EVENT_ABORT:
  case XACT_EVENT_PARALLEL_ABORT: wake_commit_cb_active = false; break;
  default                       : break;
  }
}

// Whether the list the workers last read is current and does not name the database. A listed
// database can be without a worker for a while, during a restart or between failed connects.
static bool is_unlisted(const char *database) {
  WorkerSlot *first = &net_shared->slots[0];

  SpinLockAcquire(&net_shared->mutex);
  bool unlisted = net_shared->list_read && !pg_atomic_read_u32(&first->got_restart) &&
                  net_shared->list_restarts == pg_atomic_read_u32(&first->restarts);
  for (int i = 0; unlisted && i < net_shared->nlisted; i++)
    unlisted = strcmp(net_shared->listed[i], database) != 0;
  // a worker restarted on its own may have read a newer list
  for (int i = 0; unlisted && i < NET_MAX_DATABASES; i++)
    unlisted = strcmp(net_shared->slots[i].dbname, database) != 0;
  SpinLockRelease(&net_shared->mutex);

  return unlisted;
}

static void warn_if_unlisted(void) {
  static bool warned = false;

  if (warned || find_database_slot()) return;

  const char *database = get_database_name(MyDatabaseId);
  if (!database || !is_unlisted(database)) return;

  ereport(WARNING,
          errmsg("database \"%s\" has no pg_net worker, queued requests are not sent", database),
          errhint("The database must be listed in pg_net.database_name. net.worker_restart() "
                  "applies a changed list."));
  warned = true;
}

PG_FUNCTION_INFO_V1(wake);
Datum wake(__attribute__((unused)) PG_FUNCTION_ARGS) {
  // RegisterXactCallback appends a new entry to a backend-wide list on every call and never
  // deduplicates, so it must be called at most once per backend. Otherwise every transaction that
  // calls wake() leaks one entry in TopMemoryContext and CallXactCallbacks gets slower on every
  // transaction of this backend for the rest of its life. `wake_commit_cb_active` is the
  // per-transaction gate that decides whether the callback does anything at commit.
  if (!wake_commit_cb_registered) {
    RegisterXactCallback(wake_at_commit, NULL);
    wake_commit_cb_registered = true;
  }

  // once per transaction is enough, one transaction can queue many requests
  if (!wake_commit_cb_active) warn_if_unlisted();

  wake_commit_cb_active = true;

  PG_RETURN_VOID();
}

static void handle_sigterm(PG_SIGNAL_PARAMS) {
  int save_errno = errno;
  pg_atomic_write_u32(&my_slot->got_restart, 1);
  SetSharedLatch(my_slot);
  errno = save_errno;
}

static void handle_sighup(PG_SIGNAL_PARAMS) {
  int save_errno = errno;
  got_sighup     = true;
  SetSharedLatch(my_slot);
  errno = save_errno;
}

static void publish_state(WorkerStatus s) {
  if (s == WS_RUNNING || s == WS_UNAVAILABLE)
    pg_atomic_write_u32(&my_slot->restarts_served, pg_atomic_read_u32(&my_slot->restarts_taken));
  pg_atomic_write_u32(&my_slot->status, (uint32)s);
  ConditionVariableBroadcast(&net_shared->cv);
}

// The caller must exit if this returns true
static bool take_restart(void) {
  if (!pg_atomic_read_u32(&my_slot->got_restart)) return false;

  // a waiter that sees the flag clear must not see this process as running
  pg_atomic_exchange_u32(&my_slot->status, WS_EXITED);

  SpinLockAcquire(&net_shared->mutex);
  pg_atomic_exchange_u32(&my_slot->got_restart, 0);
  pg_atomic_write_u32(&my_slot->restarts_taken, pg_atomic_read_u32(&my_slot->restarts));
  SpinLockRelease(&net_shared->mutex);

  return true;
}

// Runs on every exit, a FATAL included, while the process can still broadcast
static void net_before_shmem_exit(__attribute__((unused)) int   code,
                                  __attribute__((unused)) Datum arg) {
  if (!my_slot) return;

  uint32 failures = pg_atomic_read_u32(&my_slot->connect_failures);
  if (connecting && failures < net_max_connect_failures)
    // loses against a concurrent reset by net.worker_restart()
    pg_atomic_compare_exchange_u32(&my_slot->connect_failures, &failures, failures + 1);

  bool retries_at_once = false;
  if (connecting) {
    // before the flag is taken: this process did not apply it, so it must not count as served
    publish_state(WS_UNAVAILABLE);
    // the next process is the restart, a flag left set would make it skip its wait
    bool restarting = take_restart();
    // it may be a SIGTERM, which keeps the count, so the next process can still back off
    retries_at_once = restarting && pg_atomic_read_u32(&my_slot->connect_failures) < 2;
  }

  // also when terminated while it waits to connect again
  publish_state(!retries_at_once && (connecting || failures > 0) ? WS_UNAVAILABLE : WS_EXITED);
}

static void net_on_exit(__attribute__((unused)) int code, __attribute__((unused)) Datum arg) {
  if (!my_slot) return;

  pg_atomic_write_u32(&my_slot->dboid, InvalidOid);
  pg_atomic_write_u32(&my_slot->should_wake,
                      1); // ensure the remaining work will continue since we'll restart

  my_slot->latch = NULL;

  if (curl_mhandle) {
    curl_multi_cleanup(curl_mhandle);
    curl_mhandle = NULL;
  }
  if (curl_global_initialized) {
    curl_global_cleanup();
    curl_global_initialized = false;
  }

  // Must be closed after curl cleanup functions because they depend
  // on epfd being valid
  event_monitor_close();

  pg_atomic_write_u32(&my_slot->pid, 0); // releases the slot and the database name
}

// wait according to the wait type while ensuring interrupts are processed while waiting
static void wait_while_processing_interrupts(WorkerWait ww, bool *should_restart) {
  switch (ww) {
  case WORKER_WAIT_NO_TIMEOUT:
    WaitLatch(MyLatch, WL_LATCH_SET | WL_EXIT_ON_PM_DEATH, no_timeout, PG_WAIT_EXTENSION);
    ResetLatch(MyLatch);
    break;
  case WORKER_WAIT_ONE_SECOND:
    WaitLatch(MyLatch, WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH, 1000, PG_WAIT_EXTENSION);
    ResetLatch(MyLatch);
    break;
  }

  CHECK_FOR_INTERRUPTS();

  if (got_sighup) {
    got_sighup = false;
    ProcessConfigFile(PGC_SIGHUP);
  }

  if (take_restart()) {
    *should_restart = true;
  }
}

// A failed connect is FATAL, so the wait before the next attempt happens in the next process.
static void wait_before_connecting(void) {
  // Leave a pending restart to the main loop, which first processes a batch. Exiting here would
  // stop all processing while restarts keep coming.
  if (pg_atomic_read_u32(&my_slot->got_restart)) return;

  bool   should_restart = false;
  uint32 failures       = pg_atomic_read_u32(&my_slot->connect_failures);

  // the postmaster's restart delay already covers the start of each interval
  double wait_ms = 0;
  if (failures > 0)
    wait_ms = (Min(net_max_backoff_sec, 1 << Min(failures - 1, 6)) - net_worker_restart_time_sec) *
              1000.0;

  instr_time start, elapsed;
  INSTR_TIME_SET_CURRENT(start);
  elapsed = start;
  INSTR_TIME_SUBTRACT(elapsed, start);

  while (!should_restart && INSTR_TIME_GET_MILLISEC(elapsed) < wait_ms) {
    wait_while_processing_interrupts(WORKER_WAIT_ONE_SECOND, &should_restart);
    INSTR_TIME_SET_CURRENT(elapsed);
    INSTR_TIME_SUBTRACT(elapsed, start);
  }

  if (should_restart) proc_exit(EXIT_FAILURE);
}

// Splits a pg_net.database_name value into names that point into `raw`, which is modified.
// Returns NULL, or what is wrong with the value.
static const char *split_database_names(char *raw, List **names) {
  if (!SplitGUCList(raw, ',', names)) return "List syntax is invalid.";

  if (list_length(*names) > NET_MAX_DATABASES)
    return psprintf("At most %d databases can be listed.", NET_MAX_DATABASES);

  for (int i = 0; i < list_length(*names); i++) {
    const char *name = list_nth(*names, i);

    if (name[0] == '\0') return "A database name is empty.";
    if (strlen(name) >= NAMEDATALEN) return psprintf("Database name \"%s\" is too long.", name);

    for (int j = 0; j < i; j++)
      if (strcmp(name, list_nth(*names, j)) == 0)
        return psprintf("Database \"%s\" is listed more than once.", name);
  }

  return NULL;
}

static BackgroundWorker net_worker(int slot_index) {
  return (BackgroundWorker){
    .bgw_flags         = BGWORKER_SHMEM_ACCESS | BGWORKER_BACKEND_DATABASE_CONNECTION,
    .bgw_start_time    = BgWorkerStart_RecoveryFinished,
    .bgw_library_name  = "pg_net",
    .bgw_function_name = "pg_net_worker",
    .bgw_name          = "pg_net " EXTVERSION " worker",
    .bgw_restart_time  = net_worker_restart_time_sec,
    .bgw_main_arg      = Int32GetDatum(slot_index),
  };
}

// Takes ownership of the slot. Ends the process if the slot has an owner already or if the list no
// longer needs it.
static void claim_slot(int slot_index, int ndatabases) {
  WorkerSlot *slot = &net_shared->slots[slot_index];
  // the static worker of the first slot is never a duplicate or surplus
  bool dynamic = slot_index > 0;
  bool surplus = dynamic && slot_index >= ndatabases;

  SpinLockAcquire(&net_shared->mutex);

  // a crash restart keeps the registrations, so the first worker can register a second one
  if (dynamic && pg_atomic_read_u32(&slot->pid)) {
    SpinLockRelease(&net_shared->mutex);
    proc_exit(EXIT_SUCCESS); // the postmaster forgets a worker that exits successfully
  }

  pg_atomic_write_u32(&slot->pid, (uint32)MyProcPid);
  pg_atomic_write_u32(&slot->registered, 1);
  slot->dbname[0] = '\0';
  slot->latch     = &MyProc->procLatch;

  // a pending restart means the list may be newer than the one this process has
  if (surplus && !pg_atomic_read_u32(&slot->got_restart)) {
    pg_atomic_write_u32(&slot->status, WS_NOT_YET);
    pg_atomic_write_u32(&slot->should_wake, 1);
    pg_atomic_write_u32(&slot->connect_failures, 0);
    pg_atomic_write_u32(&slot->registered, 0);
    pg_atomic_write_u32(&slot->pid, 0);
    slot->latch = NULL;
    SpinLockRelease(&net_shared->mutex);

    ConditionVariableBroadcast(&net_shared->cv);
    proc_exit(EXIT_SUCCESS);
  }

  SpinLockRelease(&net_shared->mutex);

  my_slot = slot;

  if (surplus) {
    publish_state(WS_UNAVAILABLE); // it has nothing to serve, so earlier restarts are done
    take_restart();                // the next process applies this one
    proc_exit(EXIT_FAILURE);
  }
}

static void register_workers(List *databases) {
  for (int i = 1; i < list_length(databases); i++) {
    WorkerSlot *slot = &net_shared->slots[i];

    SpinLockAcquire(&net_shared->mutex);
    bool registered = pg_atomic_exchange_u32(&slot->registered, 1);
    SpinLockRelease(&net_shared->mutex);

    if (registered) continue;

    BackgroundWorker worker = net_worker(i);
    if (!RegisterDynamicBackgroundWorker(&worker, NULL)) {
      SpinLockAcquire(&net_shared->mutex);
      pg_atomic_write_u32(&slot->registered, 0);
      SpinLockRelease(&net_shared->mutex);
      ConditionVariableBroadcast(&net_shared->cv);

      ereport(WARNING,
              errmsg("could not start a pg_net worker for database \"%s\"",
                     (char *)list_nth(databases, i)),
              errhint("Raise max_worker_processes, which needs a server restart."));
    }
  }
}

static void publish_list(List *databases) {
  SpinLockAcquire(&net_shared->mutex);
  net_shared->nlisted = list_length(databases);
  for (int i = 0; i < net_shared->nlisted; i++)
    strlcpy(net_shared->listed[i], list_nth(databases, i), NAMEDATALEN);
  // the list is as old as this process, a restart asked for since its fork does not count
  net_shared->list_restarts = pg_atomic_read_u32(&my_slot->restarts_taken);
  net_shared->list_read     = true;
  SpinLockRelease(&net_shared->mutex);
}

// Two workers connected to one database would send its requests twice. After the list is reordered
// the previous worker of the database can still be running, so ask it to restart and wait for it.
static void acquire_database_name(const char *name) {
  uint32 asked   = 0; // pid of the holder that was asked to restart
  bool   waiting = false;

  for (;;) {
    uint32 holder = 0;
    Latch *latch  = NULL;

    SpinLockAcquire(&net_shared->mutex);
    for (int i = 0; i < NET_MAX_DATABASES && !holder; i++) {
      WorkerSlot *other = &net_shared->slots[i];
      uint32      pid   = pg_atomic_read_u32(&other->pid);

      if (other == my_slot || !pid || strcmp(other->dbname, name) != 0) continue;

      holder = pid;
      if (pid != asked && pg_atomic_read_u32(&other->status) != WS_EXITED) {
        pg_atomic_write_u32(&other->got_restart, 1);
        latch = other->latch;
        asked = pid;
      }
    }
    if (!holder) strlcpy(my_slot->dbname, name, NAMEDATALEN);
    SpinLockRelease(&net_shared->mutex);

    if (!holder) return;
    if (latch) SetLatch(latch);

    if (!waiting) {
      publish_state(WS_NOT_YET);
      ereport(LOG, errmsg("waiting for another pg_net worker to leave database \"%s\"", name));
      waiting = true;
    }

    bool should_restart = false;
    wait_while_processing_interrupts(WORKER_WAIT_ONE_SECOND, &should_restart);
    if (should_restart) proc_exit(EXIT_FAILURE);
  }
}

// An empty list serves no database, wait for a restart that brings a new one
static void wait_for_a_database(void) {
  ereport(LOG, errmsg("pg_net.database_name is empty, no database is served"));
  publish_state(WS_UNAVAILABLE);

  // a flag set before the slot was claimed comes without a latch
  bool should_restart = take_restart();
  while (!should_restart)
    wait_while_processing_interrupts(WORKER_WAIT_NO_TIMEOUT, &should_restart);

  proc_exit(EXIT_FAILURE);
}

static ExtensionLock lock_extension(Oid ext_table_oids[static total_extension_tables]) {
  Oid net_oid = get_namespace_oid("net", true);

  if (!OidIsValid(net_oid)) {
    return EXTENSION_NOT_LOADED;
  }

  Oid queue_oid = get_relname_relid("http_request_queue", net_oid);
  Oid resp_oid  = get_relname_relid("_http_response", net_oid);

  /*
   * The "net" schema can exist without the extension tables, e.g. when another
   * extension is installed into a schema named "net". ConditionalLockRelationOid
   * doesn't validate the oid, so locking InvalidOid would succeed and the worker
   * would crash loop on the queries that follow.
   */
  if (!OidIsValid(queue_oid) || !OidIsValid(resp_oid)) {
    ereport(WARNING,
            errmsg("schema \"net\" exists in database \"%s\" but the pg_net extension tables are "
                   "missing, skipping request processing",
                   get_database_name(MyDatabaseId)),
            errhint("The schema \"net\" might be used by another extension or be left over from a "
                    "partially dropped pg_net installation."));
    return EXTENSION_NOT_LOADED;
  }

  bool is_locked = ConditionalLockRelationOid(queue_oid, AccessShareLock) &&
                   ConditionalLockRelationOid(resp_oid, AccessShareLock);

  if (is_locked) {
    ext_table_oids[0] = queue_oid;
    ext_table_oids[1] = resp_oid;
  }

  return is_locked ? EXTENSION_LOCKED : EXTENSION_LOCK_CONFLICT;
}

// The worker queries columns added on 0.21.0, when they're missing the extension was not updated
// after the library was upgraded. Processing requests would only produce errors in that state.
static bool is_extension_outdated(Oid queue_oid) {
  return get_attnum(queue_oid, "next_attempt_at") == InvalidAttrNumber;
}

static void unlock_extension(Oid ext_table_oids[static total_extension_tables]) {
  UnlockRelationOid(ext_table_oids[0], AccessShareLock);
  UnlockRelationOid(ext_table_oids[1], AccessShareLock);
}

void pg_net_worker(Datum main_arg) {
  int slot_index = DatumGetInt32(main_arg);

  on_proc_exit(net_on_exit, 0);
  before_shmem_exit(net_before_shmem_exit, 0);

  pqsignal(SIGTERM, handle_sigterm);
  pqsignal(SIGHUP, handle_sighup);

  // the check hook has accepted the value
  List *databases = NIL;
  (void)split_database_names(MemoryContextStrdup(TopMemoryContext, guc_database_name), &databases);

  claim_slot(slot_index, list_length(databases));

  // the handlers need the slot, signals stay blocked until it is claimed
  BackgroundWorkerUnblockSignals();

  if (slot_index == 0) publish_list(databases);

  if (databases == NIL) wait_for_a_database();

  // before connecting, a missing first database must not stop the others
  if (slot_index == 0) register_workers(databases);

  wait_before_connecting();

  const char *database_name = list_nth(databases, slot_index);
  acquire_database_name(database_name);

  connecting = true;
  BackgroundWorkerInitializeConnection(database_name, guc_username, 0);
  connecting = false;
  pg_atomic_write_u32(&my_slot->connect_failures, 0);
  // an exchange is a full barrier, a commit from now on either finds this slot or is scanned
  pg_atomic_exchange_u32(&my_slot->dboid, MyDatabaseId);

  pgstat_report_appname("pg_net " EXTVERSION); // set appname for pg_stat_activity

  elog(INFO,
       "pg_net worker started with a config of: pg_net.ttl=%s, pg_net.batch_size=%d, "
       "pg_net.username=%s, pg_net.database_name=%s, "
       "pg_net.retry_base_delay_milliseconds=%d, pg_net.retry_max_delay_milliseconds=%d",
       guc_ttl, guc_batch_size, guc_username, database_name, guc_retry_base_delay_milliseconds,
       guc_retry_max_delay_milliseconds);

  int curl_ret = curl_global_init(CURL_GLOBAL_ALL);
  if (curl_ret != CURLE_OK)
    ereport(ERROR, errmsg("curl_global_init() returned %s\n", curl_easy_strerror(curl_ret)));
  curl_global_initialized = true;

  event_monitor_init();

  curl_mhandle = curl_multi_init();
  if (!curl_mhandle) ereport(ERROR, errmsg("curl_multi_init()"));

  set_curl_mhandle(curl_mhandle);

  publish_state(WS_RUNNING);

  // Initial state: we go straight into the outer loop and wait for a wake.
  pgstat_report_activity(STATE_IDLE, NULL);

  bool worker_should_restart = false;

  do {

    uint32 expected = 1;
    if (!pg_atomic_compare_exchange_u32(&my_slot->should_wake, &expected, 0)) {
      elog(DEBUG1, "pg_net worker waiting for wake");
      wait_while_processing_interrupts(WORKER_WAIT_NO_TIMEOUT, &worker_should_restart);
      continue;
    }

    pgstat_report_activity(STATE_RUNNING, NULL);

    uint64 requests_consumed  = 0;
    uint64 expired_responses  = 0;
    bool   scheduled_requests = false;
    bool   extension_outdated = false;
    bool   warned_on_outdated = false;
    bool   lock_conflict      = false;

    do {
      lock_conflict = false;

      SetCurrentStatementStartTimestamp();
      StartTransactionCommand();
      PushActiveSnapshot(GetTransactionSnapshot());

      Oid ext_table_oids[total_extension_tables];

      ExtensionLock extension_lock = lock_extension(ext_table_oids);

      if (extension_lock == EXTENSION_NOT_LOADED) {
        elog(DEBUG1, "pg_net extension not loaded");
        PopActiveSnapshot();
        AbortCurrentTransaction();
        break;
      }

      if (extension_lock == EXTENSION_LOCK_CONFLICT) {
        elog(DEBUG1, "pg_net extension tables are locked, retrying");
        lock_conflict = true;
        PopActiveSnapshot();
        AbortCurrentTransaction(); // releases the first lock if only the second one failed

        wait_while_processing_interrupts(WORKER_WAIT_ONE_SECOND, &worker_should_restart);
        continue;
      }

      extension_outdated = is_extension_outdated(ext_table_oids[0]);

      if (extension_outdated) { // keep the requests queued until the extension is updated
        if (!warned_on_outdated) {
          ereport(WARNING,
                  errmsg("the pg_net extension in database \"%s\" is older than its loaded library",
                         get_database_name(MyDatabaseId)),
                  errdetail("requests are left on the queue until the extension is updated"),
                  errhint("run \"alter extension pg_net update\" to update it to " EXTVERSION "."));
          warned_on_outdated = true;
        }

        unlock_extension(ext_table_oids);
        PopActiveSnapshot();
        AbortCurrentTransaction();

        wait_while_processing_interrupts(WORKER_WAIT_ONE_SECOND, &worker_should_restart);
        continue;
      }

      int ret = SPI_connect();
      if (ret != SPI_OK_CONNECT) elog(ERROR, "SPI_connect failed with error %d", ret);

      expired_responses = delete_expired_responses(guc_ttl, guc_batch_size);

      elog(DEBUG1, "Deleted " UINT64_FORMAT " expired rows", expired_responses);

      requests_consumed = consume_request_queue(guc_batch_size);

      elog(DEBUG1, "Consumed " UINT64_FORMAT " request rows", requests_consumed);

      if (requests_consumed > 0) {
        CurlHandle *handles = palloc(mul_size(sizeof(CurlHandle), requests_consumed));

        // insert_rejected_response() runs SPI, which resets SPI_tuptable, so keep our own pointer
        // to the consumed rows
        SPITupleTable *queue_rows = SPI_tuptable;

        // initialize curl handles
        int running_handles = 0;
        for (size_t j = 0; j < requests_consumed; j++) {
          init_curl_handle(&handles[j],
                           get_request_queue_row(queue_rows->vals[j], queue_rows->tupdesc));

          if (handles[j].rejected_reason) {
            insert_rejected_response(&handles[j]);
            continue;
          }

          EREPORT_MULTI(curl_multi_add_handle(curl_mhandle, handles[j].ez_handle));
          running_handles++;
        }

        // start curl event loop
        int   maxevents = requests_consumed + 1; // 1 extra for the timer
        event events[maxevents];

        // run while there are curl handles, some won't finish in a single iteration
        // since they could be slow and waiting for a timeout
        while (running_handles > 0) {
          int nfds = wait_event(events, maxevents, curl_handle_event_timeout_ms);

          if (nfds < 0) {
            int save_errno = errno;
            // EINTR is returned when a signal is delivered to the process while
            // it's waiting inside `wait_event` (`epoll_wait`/`kqueue` to be precise).
            // This could be SIGTRAP from GDB or SIGHUP from a pg_reload_conf call (or
            // any other signal). In any case, we need to retry the `wait_event` call,
            // hence we continue.
            if (save_errno == EINTR) {
              elog(DEBUG1, "wait_event() got %s, continuing", strerror(save_errno));
              continue;
            } else {
              ereport(ERROR, errmsg("wait_event() failed: %s", strerror(save_errno)));
              break;
            }
          }

          for (int i = 0; i < nfds; i++) {
            if (is_timer(events[i])) {
              EREPORT_MULTI(
                  curl_multi_socket_action(curl_mhandle, CURL_SOCKET_TIMEOUT, 0, &running_handles));
            } else {
              int curl_event = get_curl_event(events[i]);
              int sockfd     = get_socket_fd(events[i]);

              EREPORT_MULTI(
                  curl_multi_socket_action(curl_mhandle, sockfd, curl_event, &running_handles));
            }
          }

          // insert finished responses
          CURLMsg *msg       = NULL;
          int      msgs_left = 0;
          while ((msg = curl_multi_info_read(curl_mhandle, &msgs_left))) {
            if (msg->msg == CURLMSG_DONE) {
              CurlHandle *handle = NULL;
              EREPORT_CURL_GETINFO(msg->easy_handle, CURLINFO_PRIVATE, &handle);
              complete_request(handle, msg->data.result,
                               (RetryPolicy){guc_retry_base_delay_milliseconds,
                                             guc_retry_max_delay_milliseconds});
            } else {
              ereport(ERROR, errmsg("curl_multi_info_read(), CURLMsg=%d\n", msg->msg));
            }
          }

          elog(DEBUG1, "Pending curl running_handles: %d", running_handles);
        }

        // cleanup
        for (uint64 i = 0; i < requests_consumed; i++) {
          if (!handles[i].rejected_reason) {
            EREPORT_MULTI(curl_multi_remove_handle(curl_mhandle, handles[i].ez_handle));
          }

          curl_easy_cleanup(handles[i].ez_handle);

          pfree_handle(&handles[i]);
        }

        pfree(handles);
      }

      // requests retried on this batch are scheduled for a later time, keep the worker going so
      // they're picked up when they're due
      scheduled_requests = queue_has_scheduled_requests();

      ret = SPI_finish();
      if (ret != SPI_OK_FINISH) elog(ERROR, "SPI_finish failed with error %d", ret);

      unlock_extension(ext_table_oids);

      PopActiveSnapshot();
      CommitTransactionCommand();

      // Background workers that modify tables must flush their pending
      // pgstat counters themselves. Regular user backends do this
      // automatically after each query via the main loop in
      // tcop/postgres.c; background workers have no equivalent. Without
      // this call, per-write counters (n_tup_ins, n_tup_del,
      // n_mod_since_analyze) for the worker's writes never reach shared
      // stats.
      pgstat_report_stat(false);

      // slow down queue processing to avoid using too much CPU
      wait_while_processing_interrupts(WORKER_WAIT_ONE_SECOND, &worker_should_restart);

    } while (!worker_should_restart &&
             (lock_conflict || requests_consumed > 0 || expired_responses > 0 ||
              scheduled_requests || extension_outdated));

    // Inner loop drained; back to waiting for the next wake.
    pgstat_report_activity(STATE_IDLE, NULL);

  } while (!worker_should_restart);

  // causing a failure on exit will make the postmaster process restart the bg worker
  proc_exit(EXIT_FAILURE);
}

// Syntax only, it also runs in the postmaster where the catalogs can't be read
static bool check_database_name(char **newval, __attribute__((unused)) void **extra,
                                __attribute__((unused)) GucSource source) {
  if (*newval == NULL) return true;

  char       *raw     = pstrdup(*newval);
  List       *names   = NIL;
  const char *problem = split_database_names(raw, &names);

  if (problem) GUC_check_errdetail("%s", problem);

  list_free(names);
  pfree(raw);

  return problem == NULL;
}

// GUC check hook for pg_net.ttl. The value is parsed with interval_in so that an invalid value is
// rejected at SET/ALTER SYSTEM/config-reload time instead of making the worker fail when it tries
// to delete expired responses. Negative intervals are rejected too since they'd expire every
// response immediately.
static bool check_ttl(char **newval, __attribute__((unused)) void **extra,
                      __attribute__((unused)) GucSource source) {
  if (*newval == NULL) return true;

  MemoryContext ccxt      = CurrentMemoryContext;
  Datum         ttl_datum = (Datum)0;
  bool          parsed    = false;

  PG_TRY();
  {
    ttl_datum = DirectFunctionCall3(interval_in, CStringGetDatum(*newval),
                                    ObjectIdGetDatum(InvalidOid), Int32GetDatum(-1));
    parsed    = true;
  }
  PG_CATCH();
  {
    MemoryContextSwitchTo(ccxt);
    ErrorData *edata = CopyErrorData();
    FlushErrorState();
    GUC_check_errdetail("%s", edata->message);
    FreeErrorData(edata);
  }
  PG_END_TRY();

  if (!parsed) return false;

  Datum zero = DirectFunctionCall3(interval_in, CStringGetDatum("0"), ObjectIdGetDatum(InvalidOid),
                                   Int32GetDatum(-1));

  if (DatumGetInt32(DirectFunctionCall2(interval_cmp, ttl_datum, zero)) < 0) {
    GUC_check_errdetail("\"%s\" is a negative interval", *newval);
    return false;
  }

  return true;
}

static Size net_memsize(void) {
  return MAXALIGN(sizeof(NetShared));
}

#if PG15_GTE
static void net_shmem_request(void) {
  if (prev_shmem_request_hook) prev_shmem_request_hook();

  RequestAddinShmemSpace(net_memsize());
}
#endif

static void net_shmem_startup(void) {
  if (prev_shmem_startup_hook) prev_shmem_startup_hook();

  bool found;

  LWLockAcquire(AddinShmemInitLock, LW_EXCLUSIVE);

  net_shared = ShmemInitStruct("pg_net worker state", sizeof(NetShared), &found);

  if (!found) {
    for (int i = 0; i < NET_MAX_DATABASES; i++) {
      WorkerSlot *slot = &net_shared->slots[i];
      pg_atomic_init_u32(&slot->got_restart, 0);
      pg_atomic_init_u32(&slot->restarts, 0);
      pg_atomic_init_u32(&slot->restarts_taken, 0);
      pg_atomic_init_u32(&slot->restarts_served, 0);
      pg_atomic_init_u32(&slot->status, WS_NOT_YET);
      pg_atomic_init_u32(&slot->connect_failures, 0);
      pg_atomic_init_u32(&slot->dboid, InvalidOid);
      pg_atomic_init_u32(&slot->should_wake, 1);
      pg_atomic_init_u32(&slot->pid, 0);
      pg_atomic_init_u32(&slot->registered, i == 0); // the static worker
      slot->latch     = NULL;
      slot->dbname[0] = '\0';
    }

    net_shared->list_read = false;

    SpinLockInit(&net_shared->mutex);

    ConditionVariableInit(&net_shared->cv);
  }

  LWLockRelease(AddinShmemInitLock);
}

void _PG_init(void) {
  if (IsBinaryUpgrade) {
    return;
  }

  if (!process_shared_preload_libraries_in_progress) {
    ereport(ERROR, errmsg("pg_net is not in shared_preload_libraries"),
            errhint("Add pg_net to the shared_preload_libraries "
                    "configuration variable in postgresql.conf."));
  }

  BackgroundWorker worker = net_worker(0);
  RegisterBackgroundWorker(&worker);

#if PG15_GTE
  prev_shmem_request_hook = shmem_request_hook;
  shmem_request_hook      = net_shmem_request;
#else
  RequestAddinShmemSpace(net_memsize());
#endif

  prev_shmem_startup_hook = shmem_startup_hook;
  shmem_startup_hook      = net_shmem_startup;

  DefineCustomStringVariable("pg_net.ttl", "time to live for request/response rows",
                             "should be a valid, non-negative interval", &guc_ttl, "6 hours",
                             PGC_SIGHUP, 0, check_ttl, NULL, NULL);

  DefineCustomIntVariable(
      "pg_net.batch_size", "number of requests executed in one iteration of the background worker",
      NULL, &guc_batch_size, 200, 0, PG_INT16_MAX, PGC_SIGHUP, 0, NULL, NULL, NULL);

  DefineCustomIntVariable(
      "pg_net.max_timeout_ms", "upper bound for the timeout_milliseconds of a request", NULL,
      &guc_max_timeout_ms, DEFAULT_MAX_TIMEOUT_MS, 1, PG_INT32_MAX, PGC_SUSET, 0, NULL, NULL, NULL);

  DefineCustomIntVariable(
      "pg_net.max_idle_conn_age",
      "max idle time in seconds a pooled connection stays eligible for reuse", NULL,
      &guc_max_idle_conn_age, DEFAULT_MAX_IDLE_CONN_AGE, 1, PG_INT32_MAX, PGC_SIGHUP, GUC_UNIT_S, NULL, NULL, NULL);

  DefineCustomIntVariable(
      "pg_net.retry_base_delay_milliseconds", "base delay before retrying a failed request",
      "the delay doubles on every attempt, up to "
      "pg_net.retry_max_delay_milliseconds",
      &guc_retry_base_delay_milliseconds, 1000, 0, 3600000, PGC_SIGHUP, 0, NULL, NULL, NULL);

  DefineCustomIntVariable(
      "pg_net.retry_max_delay_milliseconds", "maximum delay before retrying a failed request",
      "also caps the delay asked for by a Retry-After response header",
      &guc_retry_max_delay_milliseconds, 60000, 0, 86400000, PGC_SIGHUP, 0, NULL, NULL, NULL);

  DefineCustomStringVariable("pg_net.database_name", "Databases to serve, separated by commas",
                             NULL, &guc_database_name, "postgres", PGC_SU_BACKEND, 0,
                             check_database_name, NULL, NULL);

  DefineCustomStringVariable("pg_net.username", "Connection user for the worker", NULL,
                             &guc_username, NULL, PGC_SU_BACKEND, 0, NULL, NULL, NULL);
}
