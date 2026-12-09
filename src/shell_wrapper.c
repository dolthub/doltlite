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

#if !defined(__EMSCRIPTEN__) && defined(DOLTLITE_PROLLY)

/* Where the program finds the signature it is asked to check. */
static const char zShellSigArg[] = "/dev/fd/3";

#ifdef _WIN32
#include <windows.h>
#include <wchar.h>

static wchar_t *shellWide(const char *z){
  int n = MultiByteToWideChar(CP_UTF8, 0, z, -1, 0, 0);
  wchar_t *w = n>0 ? sqlite3_malloc64(sizeof(wchar_t)*(sqlite3_uint64)n) : 0;
  if( w ) MultiByteToWideChar(CP_UTF8, 0, z, -1, w, n);
  return w;
}

/* One argument as the Microsoft C runtime will split it back out. */
static void shellQuoteArg(sqlite3_str *p, const char *z){
  int nSlash = 0;
  sqlite3_str_appendchar(p, 1, '"');
  for(; *z; z++){
    if( *z=='\\' ){
      nSlash++;
    }else{
      if( *z=='"' ) sqlite3_str_appendchar(p, nSlash+1, '\\');
      nSlash = 0;
    }
    sqlite3_str_appendchar(p, 1, *z);
  }
  sqlite3_str_appendchar(p, nSlash, '\\');
  sqlite3_str_appendchar(p, 1, '"');
}

/* CreateProcess hands a batch file to cmd.exe, which parses the arguments
** again by rules no quoting here can satisfy. */
static int shellIsBatchFile(const char *z){
  size_t n = strlen(z);
  return n>=4 && (sqlite3_stricmp(&z[n-4], ".bat")==0
               || sqlite3_stricmp(&z[n-4], ".cmd")==0);
}

static void shellWriteAll(HANDLE h, const unsigned char *p, int n){
  while( n>0 ){
    DWORD w = 0;
    if( !WriteFile(h, p, (DWORD)n, &w, 0) || w==0 ) break;
    p += w;
    n -= (int)w;
  }
}

/* Run gpg, or DOLTLITE_GPG_PROGRAM, with azArg after the program name. pIn
** goes to its standard input. pExtra, when given, goes to a temporary file
** whose name replaces zShellSigArg. Its standard output, and standard error
** too when bStderr, come back in *ppOut. Returns the exit status, 127 when
** the program could not be started, or -1. */
static int shellRunGpg(
  const char **azArg,
  const unsigned char *pIn, int nIn,
  const unsigned char *pExtra, int nExtra,
  int bStderr,
  unsigned char **ppOut, int *pnOut,
  const char **pzProgram
){
  static char zProgBuf[1024];
  const wchar_t *wEnv = _wgetenv(L"DOLTLITE_GPG_PROGRAM");
  const char *zProgram = "gpg";
  SECURITY_ATTRIBUTES sa;
  STARTUPINFOEXW si;
  PROCESS_INFORMATION pi;
  HANDLE hInRd = 0, hInWr = 0, hOutRd = 0, hOutWr = 0, hErr = 0;
  HANDLE aInherit[3];
  SIZE_T nAttr = 0;
  LPPROC_THREAD_ATTRIBUTE_LIST pAttr = 0;
  sqlite3_str *pCmd = 0;
  char *zCmd = 0;
  wchar_t *wCmd = 0;
  wchar_t wSig[MAX_PATH+1];
  char zSig[MAX_PATH*4];
  unsigned char *pOut = 0;
  int nOut = 0;
  int nInherit = 0;
  int rc = -1;
  DWORD code = 0;

  wSig[0] = 0;
  zSig[0] = 0;
  if( wEnv && wEnv[0]
   && WideCharToMultiByte(CP_UTF8, 0, wEnv, -1, zProgBuf, sizeof(zProgBuf),
                          0, 0)>0 ){
    zProgram = zProgBuf;
  }
  *pzProgram = zProgram;
  *ppOut = 0;
  *pnOut = 0;
  if( shellIsBatchFile(zProgram) ) return 127;

  if( pExtra ){
    wchar_t wDir[MAX_PATH+1];
    HANDLE h;
    DWORD n = GetTempPathW(MAX_PATH+1, wDir);
    if( n==0 || n>MAX_PATH || !GetTempFileNameW(wDir, L"dls", 0, wSig) ){
      wSig[0] = 0;
      return -1;
    }
    h = CreateFileW(wSig, GENERIC_WRITE, 0, 0, CREATE_ALWAYS,
                    FILE_ATTRIBUTE_TEMPORARY, 0);
    if( h==INVALID_HANDLE_VALUE ) goto run_done;
    shellWriteAll(h, pExtra, nExtra);
    CloseHandle(h);
    if( WideCharToMultiByte(CP_UTF8, 0, wSig, -1, zSig, sizeof(zSig), 0, 0)
          <=0 ){
      goto run_done;
    }
  }

  pCmd = sqlite3_str_new(0);
  shellQuoteArg(pCmd, zProgram);
  for(; *azArg; azArg++){
    sqlite3_str_appendchar(pCmd, 1, ' ');
    shellQuoteArg(pCmd, *azArg==zShellSigArg ? zSig : *azArg);
  }
  zCmd = sqlite3_str_finish(pCmd);
  wCmd = zCmd ? shellWide(zCmd) : 0;
  if( !wCmd ) goto run_done;

  memset(&sa, 0, sizeof(sa));
  sa.nLength = sizeof(sa);
  sa.bInheritHandle = TRUE;
  if( !CreatePipe(&hInRd, &hInWr, &sa, 0) ){ hInRd = hInWr = 0; goto run_done; }
  if( !CreatePipe(&hOutRd, &hOutWr, &sa, 0) ){
    hOutRd = hOutWr = 0;
    goto run_done;
  }
  SetHandleInformation(hInWr, HANDLE_FLAG_INHERIT, 0);
  SetHandleInformation(hOutRd, HANDLE_FLAG_INHERIT, 0);
  if( !bStderr ){
    HANDLE hStd = GetStdHandle(STD_ERROR_HANDLE);
    if( !hStd || hStd==INVALID_HANDLE_VALUE
     || !DuplicateHandle(GetCurrentProcess(), hStd, GetCurrentProcess(),
                         &hErr, 0, TRUE, DUPLICATE_SAME_ACCESS) ){
      hErr = CreateFileW(L"NUL", GENERIC_WRITE,
                         FILE_SHARE_READ|FILE_SHARE_WRITE, &sa, OPEN_EXISTING,
                         0, 0);
      if( hErr==INVALID_HANDLE_VALUE ){ hErr = 0; goto run_done; }
    }
  }

  /* Only these reach the child, and through it whatever agent it starts. */
  aInherit[nInherit++] = hInRd;
  aInherit[nInherit++] = hOutWr;
  if( hErr ) aInherit[nInherit++] = hErr;
  InitializeProcThreadAttributeList(0, 1, 0, &nAttr);
  pAttr = (LPPROC_THREAD_ATTRIBUTE_LIST)sqlite3_malloc64(nAttr);
  if( !pAttr ) goto run_done;
  if( !InitializeProcThreadAttributeList(pAttr, 1, 0, &nAttr) ){
    sqlite3_free(pAttr);
    pAttr = 0;
    goto run_done;
  }
  if( !UpdateProcThreadAttribute(pAttr, 0, PROC_THREAD_ATTRIBUTE_HANDLE_LIST,
                                 aInherit, sizeof(HANDLE)*(SIZE_T)nInherit,
                                 0, 0) ){
    goto run_done;
  }
  memset(&si, 0, sizeof(si));
  si.StartupInfo.cb = sizeof(si);
  si.StartupInfo.dwFlags = STARTF_USESTDHANDLES;
  si.StartupInfo.hStdInput = hInRd;
  si.StartupInfo.hStdOutput = hOutWr;
  si.StartupInfo.hStdError = hErr ? hErr : hOutWr;
  si.lpAttributeList = pAttr;
  memset(&pi, 0, sizeof(pi));
  if( !CreateProcessW(0, wCmd, 0, 0, TRUE, EXTENDED_STARTUPINFO_PRESENT, 0, 0,
                      &si.StartupInfo, &pi) ){
    rc = 127;
    goto run_done;
  }
  CloseHandle(pi.hThread);
  CloseHandle(hInRd); hInRd = 0;
  CloseHandle(hOutWr); hOutWr = 0;
  shellWriteAll(hInWr, pIn, nIn);
  CloseHandle(hInWr); hInWr = 0;
  for(;;){
    unsigned char *pNew = sqlite3_realloc(pOut, nOut + 4096);
    DWORD r = 0;
    if( !pNew ){ sqlite3_free(pOut); pOut = 0; nOut = 0; break; }
    pOut = pNew;
    if( !ReadFile(hOutRd, pOut + nOut, 4096, &r, 0) || r==0 ) break;
    nOut += (int)r;
  }
  WaitForSingleObject(pi.hProcess, INFINITE);
  rc = GetExitCodeProcess(pi.hProcess, &code) ? (int)code : -1;
  CloseHandle(pi.hProcess);
  *ppOut = pOut;
  *pnOut = nOut;

run_done:
  if( pAttr ){
    DeleteProcThreadAttributeList(pAttr);
    sqlite3_free(pAttr);
  }
  if( hInRd ) CloseHandle(hInRd);
  if( hInWr ) CloseHandle(hInWr);
  if( hOutRd ) CloseHandle(hOutRd);
  if( hOutWr ) CloseHandle(hOutWr);
  if( hErr ) CloseHandle(hErr);
  sqlite3_free(wCmd);
  sqlite3_free(zCmd);
  if( wSig[0] ) DeleteFileW(wSig);
  return rc;
}

#else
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
#endif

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

/* dolt_log.signature in the shell: the program checks the signature against
** its standard input, and what it prints is the result, for a bad signature
** as much as a good one. */
static int shellGpgVerify(
  void *pArg,
  const unsigned char *pPayload,
  int nPayload,
  const unsigned char *pSig,
  int nSig,
  char **pzResult
){
  static const char *azArg[] = { "--batch", "--verify", zShellSigArg, "-", 0 };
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
