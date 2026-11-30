/* The shell recurses deeply during SQL parse/codegen, and doltlite's
** prolly-tree cursor stack adds another layer on top. The default
** 8MB main-thread stack overflows on pathological queries, so we
** hand the shell off to a worker thread with a 256MB stack and just
** wait for it to return. */

#include <pthread.h>
#include <stdlib.h>

extern int sqlite3_shell_main(int argc, char **argv);

struct ShellArgs {
  int argc;
  char **argv;
  int rc;
};

static void *shell_thread(void *arg){
  struct ShellArgs *sa = (struct ShellArgs *)arg;
  sa->rc = sqlite3_shell_main(sa->argc, sa->argv);
  return NULL;
}

int main(int argc, char **argv){
  pthread_t th;
  pthread_attr_t attr;
  struct ShellArgs sa;
  int rc;

  sa.argc = argc;
  sa.argv = argv;
  sa.rc = 0;

  if( pthread_attr_init(&attr)!=0 ){
    return sqlite3_shell_main(argc, argv);
  }
  if( pthread_attr_setstacksize(&attr, (size_t)256 * 1024 * 1024)!=0 ){
    pthread_attr_destroy(&attr);
    return sqlite3_shell_main(argc, argv);
  }
  rc = pthread_create(&th, &attr, shell_thread, &sa);
  pthread_attr_destroy(&attr);
  if( rc!=0 ){
    return sqlite3_shell_main(argc, argv);
  }
  pthread_join(th, NULL);

  return sa.rc;
}
