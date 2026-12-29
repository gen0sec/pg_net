#define _GNU_SOURCE

#include <dlfcn.h>
#include <sys/select.h>
#include <unistd.h>

// Preloaded into the server: the postmaster always sleeps for a minute, as after a missed exit
static pid_t postmaster;

__attribute__((constructor)) static void remember_postmaster(void) {
  postmaster = getpid();
}

int select(int n, fd_set *readfds, fd_set *writefds, fd_set *exceptfds, struct timeval *timeout) {
  static int (*next)(int, fd_set *, fd_set *, fd_set *, struct timeval *);
  struct timeval minute = {.tv_sec = 60};

  if (!next)
    next = (int (*)(int, fd_set *, fd_set *, fd_set *, struct timeval *))dlsym(RTLD_NEXT, "select");
  // a select() without descriptors is a plain sleep
  if (n > 0 && timeout && getpid() == postmaster) timeout = &minute;
  return next(n, readfds, writefds, exceptfds, timeout);
}
