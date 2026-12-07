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

/* Run gpg, or DOLTLITE_GPG_PROGRAM, with azArg after the program name. pIn
** goes to its standard input and pExtra, when given, to descriptor 3. Its
** standard output, and standard error too when bStderr, come back in *ppOut.
** Returns the exit status, or -1 when the program could not be started. */
static int shellRunGpg(
  const char **azArg,
  const unsigned char *pIn, int nIn,
  const unsigned char *pExtra, int nExtra,
  int bStderr,
  unsigned char **ppOut, int *pnOut,
  const char **pzProgram
){
  const char *zProgram = getenv("DOLTLITE_GPG_PROGRAM");
  const char *azExec[12];
  int aIn[2], aOut[2], aExtra[2] = {-1, -1};
  unsigned char *pOut = 0;
  int nOut = 0;
  int status = 0;
  int n = 0;
  pid_t pid;
  if( !zProgram || !zProgram[0] ) zProgram = "gpg";
  *pzProgram = zProgram;
  *ppOut = 0;
  *pnOut = 0;
  azExec[n++] = zProgram;
  while( *azArg && n<11 ) azExec[n++] = *azArg++;
  azExec[n] = 0;
  if( pipe(aIn)!=0 ) return -1;
  if( pipe(aOut)!=0 ){ close(aIn[0]); close(aIn[1]); return -1; }
  if( pExtra && pipe(aExtra)!=0 ){
    close(aIn[0]); close(aIn[1]); close(aOut[0]); close(aOut[1]);
    return -1;
  }
  pid = fork();
  if( pid<0 ){
    close(aIn[0]); close(aIn[1]); close(aOut[0]); close(aOut[1]);
    if( pExtra ){ close(aExtra[0]); close(aExtra[1]); }
    return -1;
  }
  if( pid==0 ){
    int i;
    int aFd[6];
    aFd[0] = aIn[0]; aFd[1] = aIn[1]; aFd[2] = aOut[0]; aFd[3] = aOut[1];
    aFd[4] = aExtra[0]; aFd[5] = aExtra[1];
    dup2(aIn[0], 0);
    dup2(aOut[1], 1);
    if( bStderr ) dup2(aOut[1], 2);
    /* The standard descriptors are in place, so 3 is free to replace. */
    if( pExtra && aExtra[0]!=3 && dup2(aExtra[0], 3)<0 ) _exit(127);
    for(i=0; i<6; i++){
      if( aFd[i]>3 || (aFd[i]==3 && !pExtra) ) close(aFd[i]);
    }
    execvp(zProgram, (char*const*)azExec);
    _exit(127);
  }
  close(aIn[0]);
  close(aOut[1]);
  if( pExtra ){
    /* A signature is far below the pipe buffer, so this cannot block. */
    close(aExtra[0]);
    while( nExtra>0 ){
      ssize_t w = write(aExtra[1], pExtra, (size_t)nExtra);
      if( w<=0 ) break;
      pExtra += w;
      nExtra -= (int)w;
    }
    close(aExtra[1]);
  }
  while( nIn>0 ){
    ssize_t w = write(aIn[1], pIn, (size_t)nIn);
    if( w<=0 ) break;
    pIn += w;
    nIn -= (int)w;
  }
  close(aIn[1]);
  for(;;){
    unsigned char *pNew = sqlite3_realloc(pOut, nOut + 4096);
    ssize_t r;
    if( !pNew ){ sqlite3_free(pOut); pOut = 0; nOut = 0; break; }
    pOut = pNew;
    r = read(aOut[0], pOut + nOut, 4096);
    if( r<=0 ) break;
    nOut += (int)r;
  }
  close(aOut[0]);
  while( waitpid(pid, &status, 0)<0 ){}
  *ppOut = pOut;
  *pnOut = nOut;
  return WIFEXITED(status) ? WEXITSTATUS(status) : -1;
}

/* dolt_commit -S in the shell: the program writes a detached armored
** signature of its standard input to standard output. */
static int shellGpgSign(
  void *pArg,
  const char *zKey,
  const unsigned char *pPayload,
  int nPayload,
  unsigned char **ppSig,
  int *pnSig,
  char **pzErr
){
  const char *azArg[6];
  const char *zProgram;
  unsigned char *pSig = 0;
  int nSig = 0;
  int n = 0;
  int status;
  (void)pArg;
  azArg[n++] = "--batch";
  azArg[n++] = "--armor";
  azArg[n++] = "--detach-sign";
  if( zKey && zKey[0] ){
    azArg[n++] = "--local-user";
    azArg[n++] = zKey;
  }
  azArg[n] = 0;
  status = shellRunGpg(azArg, pPayload, nPayload, 0, 0, 0, &pSig, &nSig,
                       &zProgram);
  if( !pSig || nSig==0 || status!=0 ){
    sqlite3_free(pSig);
    *pzErr = sqlite3_mprintf(
        status==127
          ? "commit signing failed: cannot run %s"
          : "commit signing failed: %s did not produce a signature",
        zProgram);
    return SQLITE_ERROR;
  }
  *ppSig = pSig;
  *pnSig = nSig;
  return SQLITE_OK;
}

/* dolt_log.signature in the shell: the program checks the signature it reads
** from descriptor 3 against its standard input, and what it prints is the
** result, for a bad signature as much as a good one. */
static int shellGpgVerify(
  void *pArg,
  const unsigned char *pPayload,
  int nPayload,
  const unsigned char *pSig,
  int nSig,
  char **pzResult
){
  static const char *azArg[] = { "--batch", "--verify", "/dev/fd/3", "-", 0 };
  const char *zProgram;
  unsigned char *pOut = 0;
  int nOut = 0;
  int status;
  (void)pArg;
  status = shellRunGpg(azArg, pPayload, nPayload, pSig, nSig, 1, &pOut, &nOut,
                       &zProgram);
  if( status<0 || status==127 ){
    sqlite3_free(pOut);
    *pzResult = sqlite3_mprintf(
        "commit signature verification failed: cannot run %s", zProgram);
    return SQLITE_ERROR;
  }
  *pzResult = sqlite3_mprintf("%.*s", nOut, pOut ? (const char*)pOut : "");
  sqlite3_free(pOut);
  return *pzResult ? SQLITE_OK : SQLITE_NOMEM;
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
  doltlite_commit_verifier(0, shellGpgVerify, 0);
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
