#include "postgres.h"

#include "fmgr.h"
#include "postmaster/bgworker.h"

PG_MODULE_MAGIC;

PG_FUNCTION_INFO_V1(start_pg_net_worker);

// Starts a worker for a slot, whether or not the slot already has one
Datum start_pg_net_worker(PG_FUNCTION_ARGS) {
  BackgroundWorker worker = {
      .bgw_flags         = BGWORKER_SHMEM_ACCESS | BGWORKER_BACKEND_DATABASE_CONNECTION,
      .bgw_start_time    = BgWorkerStart_RecoveryFinished,
      .bgw_restart_time  = 1,
      .bgw_library_name  = "pg_net",
      .bgw_function_name = "pg_net_worker",
      .bgw_name          = "pg_net duplicate",
      .bgw_main_arg      = PG_GETARG_DATUM(0),
  };
  PG_RETURN_BOOL(RegisterDynamicBackgroundWorker(&worker, NULL));
}
