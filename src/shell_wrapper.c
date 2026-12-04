/* The shell recurses deeply during SQL parse/codegen, and doltlite's
** prolly-tree cursor stack adds another layer on top. The default
** 8MB main-thread stack overflows on pathological queries, so we
** hand the shell off to a worker thread with a 256MB stack and just
** wait for it to return. */

#include <pthread.h>
#include <stdlib.h>
#include <string.h>
#include "sqlite3.h"

extern int sqlite3_shell_main(int argc, char **argv);

#if !defined(_WIN32) && !defined(__EMSCRIPTEN__) && defined(DOLTLITE_PROLLY)
#include <unistd.h>
#include <sys/wait.h>

/* dolt_commit -S in the shell: gpg, or DOLTLITE_GPG_PROGRAM, writes a
** detached armored signature of its standard input to standard output. */
static int shellGpgSign(
  void *pArg,
  const char *zKey,
  const unsigned char *pPayload,
  int nPayload,
  unsigned char **ppSig,
  int *pnSig,
  char **pzErr
){
  const char *zProgram = getenv("DOLTLITE_GPG_PROGRAM");
  int aIn[2], aOut[2];
  unsigned char *pSig = 0;
  int nSig = 0;
  int status = 0;
  pid_t pid;
  (void)pArg;
  if( !zProgram || !zProgram[0] ) zProgram = "gpg";
  if( pipe(aIn)!=0 ) return SQLITE_ERROR;
  if( pipe(aOut)!=0 ){ close(aIn[0]); close(aIn[1]); return SQLITE_ERROR; }
  pid = fork();
  if( pid<0 ){
    close(aIn[0]); close(aIn[1]); close(aOut[0]); close(aOut[1]);
    return SQLITE_ERROR;
  }
  if( pid==0 ){
    const char *azArg[8];
    int n = 0;
    azArg[n++] = zProgram;
    azArg[n++] = "--batch";
    azArg[n++] = "--armor";
    azArg[n++] = "--detach-sign";
    if( zKey && zKey[0] ){
      azArg[n++] = "--local-user";
      azArg[n++] = zKey;
    }
    azArg[n] = 0;
    dup2(aIn[0], 0);
    dup2(aOut[1], 1);
    close(aIn[0]); close(aIn[1]); close(aOut[0]); close(aOut[1]);
    execvp(zProgram, (char*const*)azArg);
    _exit(127);
  }
  close(aIn[0]);
  close(aOut[1]);
  while( nPayload>0 ){
    ssize_t n = write(aIn[1], pPayload, (size_t)nPayload);
    if( n<=0 ) break;
    pPayload += n;
    nPayload -= (int)n;
  }
  close(aIn[1]);
  for(;;){
    unsigned char *pNew = sqlite3_realloc(pSig, nSig + 4096);
    ssize_t n;
    if( !pNew ){ sqlite3_free(pSig); pSig = 0; nSig = 0; break; }
    pSig = pNew;
    n = read(aOut[0], pSig + nSig, 4096);
    if( n<=0 ) break;
    nSig += (int)n;
  }
  close(aOut[0]);
  while( waitpid(pid, &status, 0)<0 ){}
  if( !pSig || nSig==0 || !WIFEXITED(status) || WEXITSTATUS(status)!=0 ){
    sqlite3_free(pSig);
    *pzErr = sqlite3_mprintf(
        WIFEXITED(status) && WEXITSTATUS(status)==127
          ? "commit signing failed: cannot run %s"
          : "commit signing failed: %s did not produce a signature",
        zProgram);
    return SQLITE_ERROR;
  }
  *ppSig = pSig;
  *pnSig = nSig;
  return SQLITE_OK;
}

#define SHELL_HAS_SIGNER 1
#endif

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
#ifdef SHELL_HAS_SIGNER
  doltlite_commit_signer(0, shellGpgSign, 0);
#endif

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
