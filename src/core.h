#ifndef CORE_H
#define CORE_H

#define DEFAULT_MAX_TIMEOUT_MS 600000
// seconds, same as libcurl's default for CURLOPT_MAXAGE_CONN
#define DEFAULT_MAX_IDLE_CONN_AGE 118
// worker state slots in shared memory, one per listed database
#define NET_MAX_DATABASES 32

// pg_net.max_timeout_ms
extern int guc_max_timeout_ms;

// pg_net.max_idle_conn_age
extern int guc_max_idle_conn_age;

typedef enum {
  WS_NOT_YET = 1,
  WS_RUNNING,
  WS_EXITED,
  WS_UNAVAILABLE, // no database connection until something changes
} WorkerStatus;

// The state of one background worker stored in shared memory.
// It is used to communicate between the background worker process
// and other backends.
typedef struct {
  pg_atomic_uint32 got_restart;
  pg_atomic_uint32 should_wake;
  pg_atomic_uint32 status;
  pg_atomic_uint32 connect_failures; // consecutive failed connects
  pg_atomic_uint32 dboid;            // of the database the owner serves, InvalidOid if none
  pg_atomic_uint32 pid;              // of the process that owns the slot, 0 if none does
  pg_atomic_uint32 registered;       // the postmaster knows a worker for this slot
  pg_atomic_uint32 restarts;         // number of restarts requested by net.worker_restart()
  pg_atomic_uint32 restarts_taken;   // the last one a process of this slot has left for
  pg_atomic_uint32 restarts_served;  // the last one whose next process has settled
  Latch *volatile latch;
  char dbname[NAMEDATALEN]; // the database the owner is allowed to connect to
} WorkerSlot;

typedef struct {
  slock_t           mutex; // for claiming slots and database names
  ConditionVariable cv;    // required to publish the state of the workers to other backends
  WorkerSlot        slots[NET_MAX_DATABASES];

  // the list the first worker last read, under mutex
  bool   list_read;
  uint32 list_restarts; // the restarts it had been asked for by then
  int    nlisted;
  char   listed[NET_MAX_DATABASES][NAMEDATALEN];
} NetShared;

// A row coming from the http_request_queue
typedef struct {
  int64         id;
  Datum         method;
  Datum         url;
  int32         timeout_milliseconds;
  NullableDatum headersBin;
  NullableDatum bodyBin;
  int32         attempts;
  int32         max_retries;
  NullableDatum headersJson; // the raw jsonb headers, only needed to requeue a retried request
} RequestQueueRow;

// How long to wait before retrying a failed request
typedef struct {
  int base_delay_milliseconds;
  int max_delay_milliseconds;
} RetryPolicy;

// The curl easy handle plus additional data, this acts for both the request and
// response cycle
typedef struct {
  int64              id;
  StringInfo         body;
  struct curl_slist *request_headers;
  int32              timeout_milliseconds;
  char              *url;
  char              *req_body;
  char              *method;
  CURL              *ez_handle;
  char              *rejected_reason; // set when the request must not be sent
  // attempts made for this request, including the one this handle is doing
  int32 attempts;
  int32 max_retries;
  // copies of the queue row columns, only kept when the request can be retried
  NullableDatum headersJson;
  NullableDatum bodyBin;
} CurlHandle;

uint64 delete_expired_responses(char *ttl, int batch_size);

uint64 consume_request_queue(const int batch_size);

RequestQueueRow get_request_queue_row(HeapTuple spi_tupval, TupleDesc spi_tupdesc);

void set_curl_mhandle(CURLM *curl_mhandle);

// inserts the response, or requeues the request when the failure is retryable
void complete_request(CurlHandle *handle, CURLcode curl_return_code, RetryPolicy policy);

bool queue_has_scheduled_requests(void);
void insert_rejected_response(CurlHandle *handle);

void init_curl_handle(CurlHandle *handle, RequestQueueRow row);

void pfree_handle(CurlHandle *handle);

#endif
