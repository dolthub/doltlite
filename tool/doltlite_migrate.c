/*
** doltlite-migrate: standalone C tool to rebuild a DoltLite database in a
** newer storage format.
**
** Both the source-format engine and target-format engine are loaded dynamically
** with local symbol scope (RTLD_LOCAL on Unix, LoadLibrary on Windows), so:
**   - the current doltlite engine carries zero legacy format reader code,
**   - this binary carries zero sqlite3_* symbols and works across future
**     format upgrades (v12 -> v13, v13 -> v14, ...), and
**   - commits are replayed in-process with bound parameters (no per-commit
**     subprocess spawning or shell/JSON escaping).
**
** Usage:
**   doltlite-migrate [options] <old.db> <new.db>
**   doltlite-migrate [options] --from-remote <url> <new.db>
*/

#if !defined(_WIN32)
# if defined(__APPLE__) && !defined(_DARWIN_C_SOURCE)
#  define _DARWIN_C_SOURCE 1
# endif
# ifndef _XOPEN_SOURCE
#  define _XOPEN_SOURCE 700
# endif
# ifndef _POSIX_C_SOURCE
#  define _POSIX_C_SOURCE 200809L
# endif
#endif

#include <errno.h>
#include <limits.h>
#include <stdarg.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#if defined(_WIN32)
# define WIN32_LEAN_AND_MEAN
# include <windows.h>
# include <direct.h>
# include <io.h>
# define MIG_PATH_SEP '\\'
# define MIG_LIB_EXT ".dll"
#else
# include <dlfcn.h>
# include <sys/stat.h>
# include <unistd.h>
# if defined(__APPLE__)
#  include <mach-o/dyld.h>
#  define MIG_LIB_EXT ".dylib"
# else
#  define MIG_LIB_EXT ".so"
# endif
# define MIG_PATH_SEP '/'
#endif

/* Minimal SQLite C API ABI definitions (no sqlite3.h dependency). */
typedef struct sqlite3 sqlite3;
typedef struct sqlite3_stmt sqlite3_stmt;
typedef int64_t sqlite3_int64;
typedef void (*sqlite3_destructor_type)(void *);

#define SQLITE_OK          0
#define SQLITE_ROW       100
#define SQLITE_DONE      101
#define SQLITE_INTEGER     1
#define SQLITE_FLOAT       2
#define SQLITE_TEXT        3
#define SQLITE_BLOB        4
#define SQLITE_NULL        5
#define SQLITE_OPEN_READONLY   0x00000001
#define SQLITE_OPEN_READWRITE  0x00000002
#define SQLITE_OPEN_CREATE     0x00000004
#define SQLITE_DBCONFIG_ENABLE_TRIGGER 1003
#define SQLITE_TRANSIENT ((sqlite3_destructor_type)-1)

#define SCRATCH_BRANCH "dolt_migrate_scratch"

typedef struct EngineApi EngineApi;
struct EngineApi {
  void *hLib;
  char *zPath;
  int (*open_v2)(const char*, sqlite3**, int, const char*);
  int (*close_v2)(sqlite3*);
  int (*close_v1)(sqlite3*);
  int (*prepare_v2)(sqlite3*, const char*, int, sqlite3_stmt**, const char**);
  int (*step)(sqlite3_stmt*);
  int (*finalize)(sqlite3_stmt*);
  int (*bind_text)(sqlite3_stmt*, int, const char*, int, sqlite3_destructor_type);
  int (*bind_int64)(sqlite3_stmt*, int, sqlite3_int64);
  int (*column_count)(sqlite3_stmt*);
  int (*column_type)(sqlite3_stmt*, int);
  const unsigned char *(*column_text)(sqlite3_stmt*, int);
  const void *(*column_blob)(sqlite3_stmt*, int);
  int (*column_bytes)(sqlite3_stmt*, int);
  sqlite3_int64 (*column_int64)(sqlite3_stmt*, int);
  double (*column_double)(sqlite3_stmt*, int);
  const char *(*errmsg)(sqlite3*);
  int (*exec)(sqlite3*, const char*, int(*)(void*,int,char**,char**), void*, char**);
  void (*free_fn)(void*);
  int (*db_config)(sqlite3*, int, ...);
};

/* Raw byte string (safe for non-UTF-8 TEXT, CRLF, and embedded bytes). */
typedef struct Bytes Bytes;
struct Bytes {
  char *p;
  int n;
};

typedef struct BytesList BytesList;
struct BytesList {
  Bytes *a;
  int n;
  int cap;
};

typedef struct BranchEntry BranchEntry;
struct BranchEntry {
  Bytes name;
  Bytes hash;
  int fromRemote;
};

typedef struct BranchList BranchList;
struct BranchList {
  BranchEntry *a;
  int n;
  int cap;
};

typedef struct TagEntry TagEntry;
struct TagEntry {
  Bytes name;
  Bytes hash;
  Bytes tagger;
  Bytes email;
  sqlite3_int64 timestamp;
  Bytes message;
};

typedef struct TagList TagList;
struct TagList {
  TagEntry *a;
  int n;
  int cap;
};

typedef struct RemoteEntry RemoteEntry;
struct RemoteEntry {
  Bytes name;
  Bytes url;
};

typedef struct RemoteList RemoteList;
struct RemoteList {
  RemoteEntry *a;
  int n;
  int cap;
};

typedef struct CommitNode CommitNode;
struct CommitNode {
  Bytes hash;
  int *aParent;
  int nParent;
  int capParent;
  Bytes mappedHash;
  int visited; /* 0=unvisited, 1=visiting, 2=done */
};

typedef struct CommitGraph CommitGraph;
struct CommitGraph {
  CommitNode *a;
  int n;
  int cap;
  int *aHash;   /* open-addressed hash table: slot -> index in a[], or -1 */
  int nHash;    /* power-of-two capacity of aHash */
  int *aOrder;
  int nOrder;
};

typedef struct SchemaRow SchemaRow;
struct SchemaRow {
  Bytes type;
  Bytes name;
  Bytes tblName;
  Bytes sql;
};

typedef struct SchemaList SchemaList;
struct SchemaList {
  SchemaRow *a;
  int n;
  int cap;
};

typedef enum VerifyMode {
  VERIFY_NONE = 0,
  VERIFY_TIPS = 1,
  VERIFY_ALL  = 2
} VerifyMode;

typedef struct MigrateOpts MigrateOpts;
struct MigrateOpts {
  const char *zOldPath;
  const char *zNewPath;
  const char *zOldLib;
  const char *zNewLib;
  const char *zFromRemote;
  const char *zRemoteUrl;
  const char *zPushUrl;
  const char *zCommitMap;
  int fromFormat;
  int includeRemoteBranches;
  int dropRemotes;
  int forceSameFormat;
  int quiet;
  VerifyMode verify;
};

static char gErrBuf[4096];

static void setErr(const char *zFmt, ...){
  va_list ap;
  va_start(ap, zFmt);
  vsnprintf(gErrBuf, sizeof(gErrBuf), zFmt, ap);
  va_end(ap);
}

static void *xmalloc(size_t n){
  void *p = malloc(n ? n : 1);
  if( !p ){
    fprintf(stderr, "error: out of memory\n");
    exit(1);
  }
  return p;
}

static void *xrealloc(void *ptr, size_t n){
  void *p = realloc(ptr, n ? n : 1);
  if( !p ){
    fprintf(stderr, "error: out of memory\n");
    exit(1);
  }
  return p;
}

static char *xstrdup(const char *s){
  size_t n = s ? strlen(s) : 0;
  char *p = (char*)xmalloc(n + 1);
  if( n ) memcpy(p, s, n);
  p[n] = '\0';
  return p;
}

static Bytes bytesDup(const void *p, int n){
  Bytes b;
  if( n < 0 ) n = 0;
  b.p = (char*)xmalloc((size_t)n + 1);
  if( n > 0 && p ) memcpy(b.p, p, (size_t)n);
  b.p[n] = '\0';
  b.n = n;
  return b;
}

static Bytes bytesFromStr(const char *s){
  return bytesDup(s ? s : "", s ? (int)strlen(s) : 0);
}

static void bytesFree(Bytes *b){
  free(b->p);
  b->p = 0;
  b->n = 0;
}

static int bytesCmp(const Bytes *a, const Bytes *b){
  int m = a->n < b->n ? a->n : b->n;
  int c = m > 0 ? memcmp(a->p, b->p, (size_t)m) : 0;
  if( c != 0 ) return c;
  return a->n - b->n;
}

static int bytesEq(const Bytes *a, const Bytes *b){
  return a->n == b->n && (a->n == 0 || memcmp(a->p, b->p, (size_t)a->n) == 0);
}

static int bytesEqStr(const Bytes *a, const char *s){
  size_t n = strlen(s);
  return (size_t)a->n == n && (n == 0 || memcmp(a->p, s, n) == 0);
}

static void bytesListPush(BytesList *list, Bytes b){
  if( list->n == list->cap ){
    list->cap = list->cap ? list->cap * 2 : 16;
    list->a = (Bytes*)xrealloc(list->a, (size_t)list->cap * sizeof(Bytes));
  }
  list->a[list->n++] = b;
}

static void bytesListFree(BytesList *list){
  int i;
  for(i = 0; i < list->n; i++) bytesFree(&list->a[i]);
  free(list->a);
  list->a = 0;
  list->n = list->cap = 0;
}

static int bytesListContains(const BytesList *list, const Bytes *target){
  int i;
  for(i = 0; i < list->n; i++){
    if( bytesEq(&list->a[i], target) ) return 1;
  }
  return 0;
}

static void branchListPush(BranchList *list, Bytes name, Bytes hash, int fromRemote){
  if( list->n == list->cap ){
    list->cap = list->cap ? list->cap * 2 : 16;
    list->a = (BranchEntry*)xrealloc(list->a, (size_t)list->cap * sizeof(BranchEntry));
  }
  list->a[list->n].name = name;
  list->a[list->n].hash = hash;
  list->a[list->n].fromRemote = fromRemote;
  list->n++;
}

static int branchListFind(const BranchList *list, const Bytes *name){
  int i;
  for(i = 0; i < list->n; i++){
    if( bytesEq(&list->a[i].name, name) ) return i;
  }
  return -1;
}

static void branchListFree(BranchList *list){
  int i;
  for(i = 0; i < list->n; i++){
    bytesFree(&list->a[i].name);
    bytesFree(&list->a[i].hash);
  }
  free(list->a);
  list->a = 0;
  list->n = list->cap = 0;
}

static int cmpBranchEntry(const void *pa, const void *pb){
  const BranchEntry *a = (const BranchEntry*)pa;
  const BranchEntry *b = (const BranchEntry*)pb;
  return bytesCmp(&a->name, &b->name);
}

static void tagListPush(TagList *list, TagEntry e){
  if( list->n == list->cap ){
    list->cap = list->cap ? list->cap * 2 : 8;
    list->a = (TagEntry*)xrealloc(list->a, (size_t)list->cap * sizeof(TagEntry));
  }
  list->a[list->n++] = e;
}

static void tagListFree(TagList *list){
  int i;
  for(i = 0; i < list->n; i++){
    bytesFree(&list->a[i].name);
    bytesFree(&list->a[i].hash);
    bytesFree(&list->a[i].tagger);
    bytesFree(&list->a[i].email);
    bytesFree(&list->a[i].message);
  }
  free(list->a);
  list->a = 0;
  list->n = list->cap = 0;
}

static void remoteListPush(RemoteList *list, Bytes name, Bytes url){
  if( list->n == list->cap ){
    list->cap = list->cap ? list->cap * 2 : 4;
    list->a = (RemoteEntry*)xrealloc(list->a, (size_t)list->cap * sizeof(RemoteEntry));
  }
  list->a[list->n].name = name;
  list->a[list->n].url = url;
  list->n++;
}

static void remoteListFree(RemoteList *list){
  int i;
  for(i = 0; i < list->n; i++){
    bytesFree(&list->a[i].name);
    bytesFree(&list->a[i].url);
  }
  free(list->a);
  list->a = 0;
  list->n = list->cap = 0;
}

static void schemaListPush(SchemaList *list, SchemaRow r){
  if( list->n == list->cap ){
    list->cap = list->cap ? list->cap * 2 : 16;
    list->a = (SchemaRow*)xrealloc(list->a, (size_t)list->cap * sizeof(SchemaRow));
  }
  list->a[list->n++] = r;
}

static void schemaListFree(SchemaList *list){
  int i;
  for(i = 0; i < list->n; i++){
    bytesFree(&list->a[i].type);
    bytesFree(&list->a[i].name);
    bytesFree(&list->a[i].tblName);
    bytesFree(&list->a[i].sql);
  }
  free(list->a);
  list->a = 0;
  list->n = list->cap = 0;
}

/* ---------- OS / Path / Dynamic Library Helpers ---------- */

#if defined(_WIN32)
static wchar_t *utf8ToWide(const char *zUtf8){
  int n;
  wchar_t *w;
  if( !zUtf8 ) return 0;
  n = MultiByteToWideChar(CP_UTF8, 0, zUtf8, -1, NULL, 0);
  if( n <= 0 ) return 0;
  w = (wchar_t*)xmalloc((size_t)n * sizeof(wchar_t));
  if( MultiByteToWideChar(CP_UTF8, 0, zUtf8, -1, w, n) <= 0 ){
    free(w);
    return 0;
  }
  return w;
}

static char *wideToUtf8(const wchar_t *wStr){
  int n;
  char *z;
  if( !wStr ) return 0;
  n = WideCharToMultiByte(CP_UTF8, 0, wStr, -1, NULL, 0, NULL, NULL);
  if( n <= 0 ) return 0;
  z = (char*)xmalloc((size_t)n);
  if( WideCharToMultiByte(CP_UTF8, 0, wStr, -1, z, n, NULL, NULL) <= 0 ){
    free(z);
    return 0;
  }
  return z;
}
#endif

static FILE *osFopen(const char *zPath, const char *zMode){
#if defined(_WIN32)
  wchar_t *wPath = utf8ToWide(zPath);
  wchar_t *wMode = utf8ToWide(zMode);
  FILE *fp = (wPath && wMode) ? _wfopen(wPath, wMode) : 0;
  free(wPath);
  free(wMode);
  return fp;
#else
  return fopen(zPath, zMode);
#endif
}

static int fileExists(const char *zPath){
#if defined(_WIN32)
  wchar_t *wPath = utf8ToWide(zPath);
  DWORD attr = wPath ? GetFileAttributesW(wPath) : INVALID_FILE_ATTRIBUTES;
  free(wPath);
  return attr != INVALID_FILE_ATTRIBUTES;
#else
  struct stat st;
  return stat(zPath, &st) == 0;
#endif
}

static void removeFileIfExists(const char *zPath){
  if( !zPath || !zPath[0] ) return;
#if defined(_WIN32)
  {
    wchar_t *wPath = utf8ToWide(zPath);
    if( wPath ){
      (void)_wremove(wPath);
      free(wPath);
    }
  }
#else
  (void)remove(zPath);
#endif
}

static void removeDirIfEmpty(const char *zDir){
  if( !zDir || !zDir[0] ) return;
#if defined(_WIN32)
  {
    wchar_t *wDir = utf8ToWide(zDir);
    if( wDir ){
      (void)_wrmdir(wDir);
      free(wDir);
    }
  }
#else
  (void)rmdir(zDir);
#endif
}

static void getExecutableDir(const char *argv0, char *zOut, size_t nOut){
  char aBuf[4096];
  char *pSlash;
  aBuf[0] = '\0';
#if defined(_WIN32)
  {
    const DWORD nWide = 4096;
    wchar_t *wBuf = malloc(nWide * sizeof(wchar_t));
    DWORD n = wBuf ? GetModuleFileNameW(NULL, wBuf, nWide) : 0;
    if( n > 0 && n < nWide ){
      char *zUtf8 = wideToUtf8(wBuf);
      if( zUtf8 ){
        snprintf(aBuf, sizeof(aBuf), "%s", zUtf8);
        free(zUtf8);
      }
    }
    free(wBuf);
  }
#elif defined(__APPLE__)
  {
    uint32_t sz = (uint32_t)sizeof(aBuf);
    if( _NSGetExecutablePath(aBuf, &sz) == 0 ){
      char aReal[4096];
      if( realpath(aBuf, aReal) ){
        snprintf(aBuf, sizeof(aBuf), "%s", aReal);
      }
    }else{
      aBuf[0] = '\0';
    }
  }
#else
  {
    ssize_t n = readlink("/proc/self/exe", aBuf, sizeof(aBuf) - 1);
    if( n > 0 ) aBuf[n] = '\0';
    else aBuf[0] = '\0';
  }
#endif
  if( !aBuf[0] && argv0 ){
    snprintf(aBuf, sizeof(aBuf), "%s", argv0);
  }
  pSlash = strrchr(aBuf, '/');
#if defined(_WIN32)
  {
    char *pBack = strrchr(aBuf, '\\');
    if( pBack && (!pSlash || pBack > pSlash) ) pSlash = pBack;
  }
#endif
  if( pSlash ){
    if( pSlash == aBuf ) pSlash[1] = '\0';
    else *pSlash = '\0';
    snprintf(zOut, nOut, "%s", aBuf);
  }else{
    snprintf(zOut, nOut, ".");
  }
}

static void *osDlOpen(const char *zPath, char *zErr, size_t nErr){
#if defined(_WIN32)
  wchar_t *wPath = utf8ToWide(zPath);
  HMODULE h = wPath ? LoadLibraryW(wPath) : NULL;
  free(wPath);
  if( !h ){
    snprintf(zErr, nErr, "LoadLibrary(%s) failed (error %lu)",
             zPath, (unsigned long)GetLastError());
  }
  return (void*)h;
#else
  void *h = dlopen(zPath, RTLD_NOW | RTLD_LOCAL);
  if( !h ){
    const char *e = dlerror();
    snprintf(zErr, nErr, "%s", e ? e : "dlopen failed");
  }
  return h;
#endif
}

static void *osDlSym(void *hLib, const char *zName){
#if defined(_WIN32)
  return (void*)GetProcAddress((HMODULE)hLib, zName);
#else
  return dlsym(hLib, zName);
#endif
}

static void osDlClose(void *hLib){
  if( !hLib ) return;
#if defined(_WIN32)
  FreeLibrary((HMODULE)hLib);
#else
  dlclose(hLib);
#endif
}

static int engineLoad(EngineApi *p, const char *zPath){
  char aErr[512];
  memset(p, 0, sizeof(*p));
  p->hLib = osDlOpen(zPath, aErr, sizeof(aErr));
  if( !p->hLib ){
    setErr("failed to load library '%s': %s", zPath, aErr);
    return -1;
  }
  p->zPath = xstrdup(zPath);

#define LOAD_SYM(field, sym) \
  do { \
    void *fn = osDlSym(p->hLib, sym); \
    if( !fn ){ \
      setErr("library '%s' missing required symbol '%s'", zPath, sym); \
      osDlClose(p->hLib); p->hLib = 0; free(p->zPath); p->zPath = 0; \
      return -1; \
    } \
    memcpy(&p->field, &fn, sizeof(fn)); \
  } while(0)

  LOAD_SYM(open_v2,       "sqlite3_open_v2");
  LOAD_SYM(prepare_v2,    "sqlite3_prepare_v2");
  LOAD_SYM(step,          "sqlite3_step");
  LOAD_SYM(finalize,      "sqlite3_finalize");
  LOAD_SYM(bind_text,     "sqlite3_bind_text");
  LOAD_SYM(bind_int64,    "sqlite3_bind_int64");
  LOAD_SYM(column_count,  "sqlite3_column_count");
  LOAD_SYM(column_type,   "sqlite3_column_type");
  LOAD_SYM(column_text,   "sqlite3_column_text");
  LOAD_SYM(column_blob,   "sqlite3_column_blob");
  LOAD_SYM(column_bytes,  "sqlite3_column_bytes");
  LOAD_SYM(column_int64,  "sqlite3_column_int64");
  LOAD_SYM(column_double, "sqlite3_column_double");
  LOAD_SYM(errmsg,        "sqlite3_errmsg");
  LOAD_SYM(exec,          "sqlite3_exec");
  LOAD_SYM(free_fn,       "sqlite3_free");
  LOAD_SYM(db_config,     "sqlite3_db_config");
#undef LOAD_SYM

  {
    void *fn2 = osDlSym(p->hLib, "sqlite3_close_v2");
    void *fn1 = osDlSym(p->hLib, "sqlite3_close");
    if( fn2 ) memcpy(&p->close_v2, &fn2, sizeof(fn2));
    if( fn1 ) memcpy(&p->close_v1, &fn1, sizeof(fn1));
    if( !p->close_v2 && !p->close_v1 ){
      setErr("library '%s' missing sqlite3_close", zPath);
      osDlClose(p->hLib); p->hLib = 0; free(p->zPath); p->zPath = 0;
      return -1;
    }
  }
  return 0;
}

static void engineUnload(EngineApi *p){
  if( p->hLib ){
    osDlClose(p->hLib);
    p->hLib = 0;
  }
  free(p->zPath);
  p->zPath = 0;
}

static void engineCloseDb(const EngineApi *p, sqlite3 *db){
  if( !db ) return;
  if( p->close_v2 ) p->close_v2(db);
  else if( p->close_v1 ) p->close_v1(db);
}

static char *joinPath(const char *a, const char *b){
  size_t na = strlen(a), nb = strlen(b);
  char *p = (char*)xmalloc(na + 1 + nb + 1);
  memcpy(p, a, na);
  p[na] = MIG_PATH_SEP;
  memcpy(p + na + 1, b, nb + 1);
  return p;
}

static int resolveOldLib(
  const char *zOverride,
  const char *zExeDir,
  int fmtVersion,
  EngineApi *pOut
){
  const char *zEnv = getenv("DOLTLITE_OLD_LIB");
  char aSearched[4096];
  size_t nSearched = 0;
  int i;
  const char *aNames[4];
  int nNames = 0;
  char aNameBase[64];
  char aNameSo0[64];
  char *zParentLib = 0;
  char *zParentLibexec = 0;
  int rc = -1;

  if( zOverride && zOverride[0] ) return engineLoad(pOut, zOverride);
  if( zEnv && zEnv[0] ) return engineLoad(pOut, zEnv);

  snprintf(aNameBase, sizeof(aNameBase), "libdoltlite-v%d%s", fmtVersion, MIG_LIB_EXT);
  aNames[nNames++] = aNameBase;
#if !defined(_WIN32) && !defined(__APPLE__)
  snprintf(aNameSo0, sizeof(aNameSo0), "libdoltlite-v%d.so.0", fmtVersion);
  aNames[nNames++] = aNameSo0;
#else
  (void)aNameSo0;
#endif

  {
    char *zParent = joinPath(zExeDir, "..");
    char *zLibexec = joinPath(zParent, "libexec");
    zParentLib = joinPath(zParent, "lib");
    zParentLibexec = joinPath(zLibexec, "doltlite");
    free(zLibexec);
    free(zParent);
  }

  aSearched[0] = '\0';
  for(i = 0; i < nNames; i++){
    const char *aDirs[9];
    int nDirs = 0;
    int j;
    aDirs[nDirs++] = zExeDir;
    aDirs[nDirs++] = zParentLibexec;
    aDirs[nDirs++] = zParentLib;
#if !defined(_WIN32)
    aDirs[nDirs++] = "/usr/libexec/doltlite";
    aDirs[nDirs++] = "/usr/local/libexec/doltlite";
#endif
#if !defined(_WIN32) && !defined(__APPLE__)
    aDirs[nDirs++] = "/usr/lib/x86_64-linux-gnu";
    aDirs[nDirs++] = "/usr/lib/aarch64-linux-gnu";
    aDirs[nDirs++] = "/usr/local/lib";
#endif
    for(j = 0; j < nDirs; j++){
      char *zCand = joinPath(aDirs[j], aNames[i]);
      if( fileExists(zCand) ){
        rc = engineLoad(pOut, zCand);
        free(zCand);
        goto done;
      }
      if( nSearched + strlen(zCand) + 4 < sizeof(aSearched) ){
        nSearched += (size_t)snprintf(aSearched + nSearched, sizeof(aSearched) - nSearched,
                                      "%s%s", nSearched ? ", " : "", zCand);
      }
      free(zCand);
    }
    if( engineLoad(pOut, aNames[i]) == 0 ){
      rc = 0;
      goto done;
    }
  }

  setErr("cannot find source engine library for format version %d "
         "(searched %s and system loader path; pass --old-lib <path>)",
         fmtVersion, aSearched);
done:
  free(zParentLib);
  free(zParentLibexec);
  return rc;
}

static int resolveNewLib(
  const char *zOverride,
  const char *zExeDir,
  EngineApi *pOut
){
  const char *zEnv = getenv("DOLTLITE_NEW_LIB");
  char *zParent = 0;
  char *zParentLib = 0;
  const char *aNames[3];
  int nNames = 0;
  int i, rc = -1;

  if( zOverride && zOverride[0] ) return engineLoad(pOut, zOverride);
  if( zEnv && zEnv[0] ) return engineLoad(pOut, zEnv);

  aNames[nNames++] = "libdoltlite" MIG_LIB_EXT;
#if !defined(_WIN32) && !defined(__APPLE__)
  aNames[nNames++] = "libdoltlite.so.0";
#endif

  zParent = joinPath(zExeDir, "..");
  zParentLib = joinPath(zParent, "lib");
  free(zParent);

  for(i = 0; i < nNames; i++){
    const char *aDirs[6];
    int nDirs = 0;
    int j;
    aDirs[nDirs++] = zExeDir;
    aDirs[nDirs++] = zParentLib;
#if !defined(_WIN32) && !defined(__APPLE__)
    aDirs[nDirs++] = "/usr/lib/x86_64-linux-gnu";
    aDirs[nDirs++] = "/usr/lib/aarch64-linux-gnu";
    aDirs[nDirs++] = "/usr/local/lib";
#endif
    for(j = 0; j < nDirs; j++){
      char *zCand = joinPath(aDirs[j], aNames[i]);
      if( fileExists(zCand) ){
        rc = engineLoad(pOut, zCand);
        free(zCand);
        goto done;
      }
      free(zCand);
    }
  }
  for(i = 0; i < nNames; i++){
    if( engineLoad(pOut, aNames[i]) == 0 ){
      rc = 0;
      goto done;
    }
  }
  setErr("cannot find target engine library 'libdoltlite%s' "
         "(searched %s, %s, and system loader path; pass --new-lib <path>)",
         MIG_LIB_EXT, zExeDir, zParentLib);
done:
  free(zParentLib);
  return rc;
}

/* Read chunk-store format version from offset 4 of a CTLD file. */
static int readFileFormatVersion(const char *zPath, int *pVersion){
  FILE *fp;
  unsigned char aHdr[8];
  uint32_t ver;

  fp = osFopen(zPath, "rb");
  if( !fp ){
    setErr("cannot open '%s': %s", zPath, strerror(errno));
    return -1;
  }
  if( fread(aHdr, 1, sizeof(aHdr), fp) != sizeof(aHdr) ){
    fclose(fp);
    setErr("'%s': file is too short to be a DoltLite database", zPath);
    return -1;
  }
  fclose(fp);
  if( aHdr[0] != 'C' || aHdr[1] != 'T' || aHdr[2] != 'L' || aHdr[3] != 'D' ){
    setErr("'%s': not a DoltLite chunk-store database (bad magic)", zPath);
    return -1;
  }
  ver = (uint32_t)aHdr[4]
      | ((uint32_t)aHdr[5] << 8)
      | ((uint32_t)aHdr[6] << 16)
      | ((uint32_t)aHdr[7] << 24);
  if( ver == 0 || ver > 100000 ){
    setErr("'%s': invalid storage format version %u", zPath, (unsigned)ver);
    return -1;
  }
  *pVersion = (int)ver;
  return 0;
}

/* ---------- SQLite Helper Operations ---------- */

static Bytes colBytes(const EngineApi *eng, sqlite3_stmt *pStmt, int iCol){
  int t = eng->column_type(pStmt, iCol);
  if( t == SQLITE_NULL ) return bytesDup("", 0);
  {
    const void *p = eng->column_blob(pStmt, iCol);
    int n = eng->column_bytes(pStmt, iCol);
    return bytesDup(p, n);
  }
}

static int openDb(
  const EngineApi *eng,
  const char *zPath,
  const char *zRef,
  int flags,
  sqlite3 **ppDb
){
  char *zFull = 0;
  const char *zTarget = zPath;
  int rc;

  *ppDb = 0;
  if( zRef && zRef[0] ){
    size_t n1 = strlen(zPath), n2 = strlen(zRef);
    zFull = (char*)xmalloc(n1 + 1 + n2 + 1);
    memcpy(zFull, zPath, n1);
    zFull[n1] = '/';
    memcpy(zFull + n1 + 1, zRef, n2 + 1);
    zTarget = zFull;
  }
  rc = eng->open_v2(zTarget, ppDb, flags, 0);
  if( rc != SQLITE_OK ){
    setErr("failed to open '%s' with %s: %s",
           zTarget, eng->zPath,
           *ppDb ? eng->errmsg(*ppDb) : "open failed");
    engineCloseDb(eng, *ppDb);
    *ppDb = 0;
    free(zFull);
    return -1;
  }
  free(zFull);
  return 0;
}

static int execSimple(const EngineApi *eng, sqlite3 *db, const char *zSql){
  char *zErr = 0;
  int rc = eng->exec(db, zSql, 0, 0, &zErr);
  if( rc != SQLITE_OK ){
    setErr("SQL failed (%s): %s\n  SQL: %.400s",
           eng->zPath, zErr ? zErr : eng->errmsg(db), zSql);
    if( zErr ) eng->free_fn(zErr);
    return -1;
  }
  return 0;
}

static int execBytesScript(const EngineApi *eng, sqlite3 *db, const Bytes *bSql){
  const char *zCur = bSql->p;
  const char *zEnd = bSql->p + bSql->n;
  while( zCur < zEnd ){
    sqlite3_stmt *pStmt = 0;
    const char *zTail = 0;
    int rc = eng->prepare_v2(db, zCur, (int)(zEnd - zCur), &pStmt, &zTail);
    if( rc != SQLITE_OK ){
      setErr("replay prepare failed: %s\n  SQL: %.400s", eng->errmsg(db), zCur);
      return -1;
    }
    if( pStmt ){
      do {
        rc = eng->step(pStmt);
      } while( rc == SQLITE_ROW );
      eng->finalize(pStmt);
      if( rc != SQLITE_DONE ){
        setErr("replay step failed: %s\n  SQL: %.400s", eng->errmsg(db), zCur);
        return -1;
      }
    }
    if( !zTail || zTail <= zCur ) break;
    zCur = zTail;
  }
  return 0;
}

static int querySingleText(
  const EngineApi *eng,
  sqlite3 *db,
  const char *zSql,
  const Bytes *pBind1,
  Bytes *pOut
){
  sqlite3_stmt *pStmt = 0;
  int rc;
  *pOut = bytesDup("", 0);
  rc = eng->prepare_v2(db, zSql, -1, &pStmt, 0);
  if( rc != SQLITE_OK ){
    setErr("prepare failed: %s (%s)", eng->errmsg(db), zSql);
    return -1;
  }
  if( pBind1 ){
    eng->bind_text(pStmt, 1, pBind1->p, pBind1->n, SQLITE_TRANSIENT);
  }
  rc = eng->step(pStmt);
  if( rc != SQLITE_ROW ){
    setErr("query returned no rows: %s (%s)", zSql, eng->errmsg(db));
    eng->finalize(pStmt);
    return -1;
  }
  bytesFree(pOut);
  *pOut = colBytes(eng, pStmt, 0);
  eng->finalize(pStmt);
  return 0;
}

static int querySingleInt64(
  const EngineApi *eng,
  sqlite3 *db,
  const char *zSql,
  const Bytes *pBind1,
  sqlite3_int64 *pOut
){
  sqlite3_stmt *pStmt = 0;
  int rc;
  *pOut = 0;
  rc = eng->prepare_v2(db, zSql, -1, &pStmt, 0);
  if( rc != SQLITE_OK ){
    setErr("prepare failed: %s (%s)", eng->errmsg(db), zSql);
    return -1;
  }
  if( pBind1 ){
    eng->bind_text(pStmt, 1, pBind1->p, pBind1->n, SQLITE_TRANSIENT);
  }
  rc = eng->step(pStmt);
  if( rc != SQLITE_ROW ){
    setErr("query returned no rows: %s (%s)", zSql, eng->errmsg(db));
    eng->finalize(pStmt);
    return -1;
  }
  *pOut = eng->column_int64(pStmt, 0);
  eng->finalize(pStmt);
  return 0;
}

static int execSingleBound1(
  const EngineApi *eng, sqlite3 *db, const char *zSql, const Bytes *a
){
  sqlite3_stmt *pStmt = 0;
  int rc = eng->prepare_v2(db, zSql, -1, &pStmt, 0);
  if( rc != SQLITE_OK ){
    setErr("prepare failed: %s (%s)", eng->errmsg(db), zSql);
    return -1;
  }
  eng->bind_text(pStmt, 1, a->p, a->n, SQLITE_TRANSIENT);
  do { rc = eng->step(pStmt); } while( rc == SQLITE_ROW );
  eng->finalize(pStmt);
  if( rc != SQLITE_DONE ){
    setErr("step failed: %s (%s)", eng->errmsg(db), zSql);
    return -1;
  }
  return 0;
}

static int execSingleBound2(
  const EngineApi *eng, sqlite3 *db, const char *zSql,
  const Bytes *a, const Bytes *b
){
  sqlite3_stmt *pStmt = 0;
  int rc = eng->prepare_v2(db, zSql, -1, &pStmt, 0);
  if( rc != SQLITE_OK ){
    setErr("prepare failed: %s (%s)", eng->errmsg(db), zSql);
    return -1;
  }
  eng->bind_text(pStmt, 1, a->p, a->n, SQLITE_TRANSIENT);
  eng->bind_text(pStmt, 2, b->p, b->n, SQLITE_TRANSIENT);
  do { rc = eng->step(pStmt); } while( rc == SQLITE_ROW );
  eng->finalize(pStmt);
  if( rc != SQLITE_DONE ){
    setErr("step failed: %s (%s)", eng->errmsg(db), zSql);
    return -1;
  }
  return 0;
}

/* ---------- Commit Graph & Deterministic Topological Sort ---------- */

static uint64_t hashBytesFnv1a(const Bytes *b){
  uint64_t h = 14695981039346656037ULL;
  int i;
  for(i = 0; i < b->n; i++){
    h ^= (unsigned char)b->p[i];
    h *= 1099511628211ULL;
  }
  return h;
}

static void graphRehash(CommitGraph *g, int newCap){
  int *aNew = (int*)xmalloc((size_t)newCap * sizeof(int));
  int mask = newCap - 1;
  int i;
  for(i = 0; i < newCap; i++) aNew[i] = -1;
  for(i = 0; i < g->n; i++){
    int slot = (int)(hashBytesFnv1a(&g->a[i].hash) & (uint64_t)mask);
    while( aNew[slot] >= 0 ) slot = (slot + 1) & mask;
    aNew[slot] = i;
  }
  free(g->aHash);
  g->aHash = aNew;
  g->nHash = newCap;
}

static int graphFind(const CommitGraph *g, const Bytes *hash){
  int mask, slot;
  if( g->nHash == 0 ) return -1;
  mask = g->nHash - 1;
  slot = (int)(hashBytesFnv1a(hash) & (uint64_t)mask);
  while( g->aHash[slot] >= 0 ){
    int idx = g->aHash[slot];
    if( bytesEq(&g->a[idx].hash, hash) ) return idx;
    slot = (slot + 1) & mask;
  }
  return -1;
}

static int graphGetOrAdd(CommitGraph *g, const Bytes *hash){
  int idx = graphFind(g, hash);
  if( idx >= 0 ) return idx;
  if( g->n == g->cap ){
    g->cap = g->cap ? g->cap * 2 : 64;
    g->a = (CommitNode*)xrealloc(g->a, (size_t)g->cap * sizeof(CommitNode));
  }
  idx = g->n++;
  memset(&g->a[idx], 0, sizeof(CommitNode));
  g->a[idx].hash = bytesDup(hash->p, hash->n);
  if( g->n * 2 >= g->nHash ){
    graphRehash(g, g->nHash ? g->nHash * 2 : 128);
  }else{
    int mask = g->nHash - 1;
    int slot = (int)(hashBytesFnv1a(&g->a[idx].hash) & (uint64_t)mask);
    while( g->aHash[slot] >= 0 ) slot = (slot + 1) & mask;
    g->aHash[slot] = idx;
  }
  return idx;
}

static void graphAddParent(CommitGraph *g, int childIdx, int parentIdx){
  CommitNode *c = &g->a[childIdx];
  if( c->nParent == c->capParent ){
    c->capParent = c->capParent ? c->capParent * 2 : 2;
    c->aParent = (int*)xrealloc(c->aParent, (size_t)c->capParent * sizeof(int));
  }
  c->aParent[c->nParent++] = parentIdx;
}

static void graphFree(CommitGraph *g){
  int i;
  for(i = 0; i < g->n; i++){
    bytesFree(&g->a[i].hash);
    bytesFree(&g->a[i].mappedHash);
    free(g->a[i].aParent);
  }
  free(g->a);
  free(g->aHash);
  free(g->aOrder);
  memset(g, 0, sizeof(*g));
}

static const CommitGraph *gSortGraph = 0;
static int cmpNodeIndexByHash(const void *pa, const void *pb){
  int ia = *(const int*)pa;
  int ib = *(const int*)pb;
  return bytesCmp(&gSortGraph->a[ia].hash, &gSortGraph->a[ib].hash);
}

static int graphBuildTopoOrder(CommitGraph *g){
  int *aSorted;
  int *aStackNode;
  unsigned char *aStackExp;
  int nStack = 0, capStack = 64;
  int i;

  aSorted = (int*)xmalloc((size_t)(g->n ? g->n : 1) * sizeof(int));
  for(i = 0; i < g->n; i++) aSorted[i] = i;
  gSortGraph = g;
  if( g->n > 1 ) qsort(aSorted, (size_t)g->n, sizeof(int), cmpNodeIndexByHash);

  g->aOrder = (int*)xmalloc((size_t)(g->n ? g->n : 1) * sizeof(int));
  g->nOrder = 0;
  aStackNode = (int*)xmalloc((size_t)capStack * sizeof(int));
  aStackExp  = (unsigned char*)xmalloc((size_t)capStack);

  for(i = 0; i < g->n; i++){
    int start = aSorted[i];
    if( g->a[start].visited == 2 ) continue;
    aStackNode[nStack] = start;
    aStackExp[nStack] = 0;
    nStack++;
    while( nStack > 0 ){
      int u = aStackNode[--nStack];
      unsigned char exp = aStackExp[nStack];
      if( exp ){
        g->a[u].visited = 2;
        g->aOrder[g->nOrder++] = u;
        continue;
      }
      if( g->a[u].visited == 2 ) continue;
      if( g->a[u].visited == 1 ){
        setErr("cycle detected in commit graph at %s", g->a[u].hash.p);
        free(aSorted); free(aStackNode); free(aStackExp);
        return -1;
      }
      g->a[u].visited = 1;
      if( nStack + 1 + g->a[u].nParent > capStack ){
        while( nStack + 1 + g->a[u].nParent > capStack ) capStack *= 2;
        aStackNode = (int*)xrealloc(aStackNode, (size_t)capStack * sizeof(int));
        aStackExp  = (unsigned char*)xrealloc(aStackExp, (size_t)capStack);
      }
      aStackNode[nStack] = u;
      aStackExp[nStack] = 1;
      nStack++;
      {
        int j;
        for(j = g->a[u].nParent - 1; j >= 0; j--){
          int p = g->a[u].aParent[j];
          if( g->a[p].visited != 2 ){
            aStackNode[nStack] = p;
            aStackExp[nStack] = 0;
            nStack++;
          }
        }
      }
    }
  }
  free(aSorted);
  free(aStackNode);
  free(aStackExp);
  return 0;
}

static int readCommitGraph(
  const EngineApi *oldEng,
  sqlite3 *oldDb,
  const BranchList *branches,
  const TagList *tags,
  CommitGraph *g
){
  typedef struct RawEdge RawEdge;
  struct RawEdge { Bytes child; Bytes parent; };
  RawEdge *aEdges = 0;
  int nEdges = 0, capEdges = 0;
  sqlite3_stmt *pStmt = 0;
  int rc, i;

  memset(g, 0, sizeof(*g));
  rc = oldEng->prepare_v2(
      oldDb,
      "SELECT commit_hash, parent_hash, parent_index FROM dolt_commit_ancestors"
      " ORDER BY commit_hash, parent_index",
      -1, &pStmt, 0);
  if( rc != SQLITE_OK ){
    setErr("failed to read dolt_commit_ancestors: %s", oldEng->errmsg(oldDb));
    return -1;
  }
  while( (rc = oldEng->step(pStmt)) == SQLITE_ROW ){
    Bytes c = colBytes(oldEng, pStmt, 0);
    Bytes p = colBytes(oldEng, pStmt, 1);
    (void)graphGetOrAdd(g, &c);
    if( p.n > 0 ){
      if( nEdges == capEdges ){
        capEdges = capEdges ? capEdges * 2 : 64;
        aEdges = (RawEdge*)xrealloc(aEdges, (size_t)capEdges * sizeof(RawEdge));
      }
      aEdges[nEdges].child = c;
      aEdges[nEdges].parent = p;
      nEdges++;
    }else{
      bytesFree(&c);
      bytesFree(&p);
    }
  }
  oldEng->finalize(pStmt);
  if( rc != SQLITE_DONE ){
    setErr("failed stepping dolt_commit_ancestors: %s", oldEng->errmsg(oldDb));
    for(i = 0; i < nEdges; i++){
      bytesFree(&aEdges[i].child);
      bytesFree(&aEdges[i].parent);
    }
    free(aEdges);
    return -1;
  }

  /* Expand any branch/tag tips not reached by the full scan (e.g., remote-
  ** tracking branches materialized via --include-remote-branches / --from-remote)
  ** using indexed point lookups on dolt_commit_ancestors(commit_hash = ?). */
  {
    int nScanned = g->n;
    int *aQueue = 0;
    int qHead = 0, qTail = 0, qCap = 0;
    unsigned char *aExpanded = 0;
    int capExp = 0;

    for(i = 0; i < branches->n; i++){
      int idx = graphFind(g, &branches->a[i].hash);
      if( idx < 0 ){
        idx = graphGetOrAdd(g, &branches->a[i].hash);
        if( qTail == qCap ){
          qCap = qCap ? qCap * 2 : 16;
          aQueue = (int*)xrealloc(aQueue, (size_t)qCap * sizeof(int));
        }
        aQueue[qTail++] = idx;
      }
    }
    for(i = 0; i < tags->n; i++){
      int idx = graphFind(g, &tags->a[i].hash);
      if( idx < 0 ){
        idx = graphGetOrAdd(g, &tags->a[i].hash);
        if( qTail == qCap ){
          qCap = qCap ? qCap * 2 : 16;
          aQueue = (int*)xrealloc(aQueue, (size_t)qCap * sizeof(int));
        }
        aQueue[qTail++] = idx;
      }
    }

    if( qTail > 0 ){
      sqlite3_stmt *pPoint = 0;
      if( oldEng->prepare_v2(
              oldDb,
              "SELECT parent_hash FROM dolt_commit_ancestors"
              " WHERE commit_hash = ? ORDER BY parent_index",
              -1, &pPoint, 0) != SQLITE_OK ){
        setErr("dolt_commit_ancestors point lookup prepare failed: %s",
               oldEng->errmsg(oldDb));
        free(aQueue);
        for(i = 0; i < nEdges; i++){
          bytesFree(&aEdges[i].child);
          bytesFree(&aEdges[i].parent);
        }
        free(aEdges);
        return -1;
      }
      capExp = g->n > 64 ? g->n : 64;
      aExpanded = (unsigned char*)xmalloc((size_t)capExp);
      memset(aExpanded, 0, (size_t)capExp);
      for(i = 0; i < nScanned; i++) aExpanded[i] = 1;

      while( qHead < qTail ){
        int ci = aQueue[qHead++];
        int sr;
        if( ci < capExp && aExpanded[ci] ) continue;
        if( ci >= capExp ){
          int oldCap = capExp;
          while( ci >= capExp ) capExp *= 2;
          aExpanded = (unsigned char*)xrealloc(aExpanded, (size_t)capExp);
          memset(aExpanded + oldCap, 0, (size_t)(capExp - oldCap));
        }
        aExpanded[ci] = 1;
        oldEng->bind_text(pPoint, 1, g->a[ci].hash.p, g->a[ci].hash.n, SQLITE_TRANSIENT);
        while( (sr = oldEng->step(pPoint)) == SQLITE_ROW ){
          Bytes p = colBytes(oldEng, pPoint, 0);
          if( p.n > 0 ){
            int pi = graphFind(g, &p);
            if( pi < 0 ){
              pi = graphGetOrAdd(g, &p);
              if( qTail == qCap ){
                qCap = qCap ? qCap * 2 : 16;
                aQueue = (int*)xrealloc(aQueue, (size_t)qCap * sizeof(int));
              }
              aQueue[qTail++] = pi;
            }
            if( nEdges == capEdges ){
              capEdges = capEdges ? capEdges * 2 : 64;
              aEdges = (RawEdge*)xrealloc(aEdges, (size_t)capEdges * sizeof(RawEdge));
            }
            aEdges[nEdges].child = bytesDup(g->a[ci].hash.p, g->a[ci].hash.n);
            aEdges[nEdges].parent = p;
            nEdges++;
          }else{
            bytesFree(&p);
          }
        }
        oldEng->finalize(pPoint);
        pPoint = 0;
        if( sr != SQLITE_DONE ){
          setErr("dolt_commit_ancestors point lookup failed: %s", oldEng->errmsg(oldDb));
          free(aQueue); free(aExpanded);
          for(i = 0; i < nEdges; i++){
            bytesFree(&aEdges[i].child);
            bytesFree(&aEdges[i].parent);
          }
          free(aEdges);
          return -1;
        }
        if( qHead < qTail ){
          if( oldEng->prepare_v2(
                  oldDb,
                  "SELECT parent_hash FROM dolt_commit_ancestors"
                  " WHERE commit_hash = ? ORDER BY parent_index",
                  -1, &pPoint, 0) != SQLITE_OK ){
            setErr("dolt_commit_ancestors point lookup prepare failed: %s",
                   oldEng->errmsg(oldDb));
            free(aQueue); free(aExpanded);
            for(i = 0; i < nEdges; i++){
              bytesFree(&aEdges[i].child);
              bytesFree(&aEdges[i].parent);
            }
            free(aEdges);
            return -1;
          }
        }
      }
      if( pPoint ) oldEng->finalize(pPoint);
      free(aExpanded);
    }
    free(aQueue);
  }

  for(i = 0; i < nEdges; i++){
    int ci = graphFind(g, &aEdges[i].child);
    int pi = graphFind(g, &aEdges[i].parent);
    if( pi < 0 ){
      setErr("commit %s names missing parent %s",
             aEdges[i].child.p, aEdges[i].parent.p);
      for(; i < nEdges; i++){
        bytesFree(&aEdges[i].child);
        bytesFree(&aEdges[i].parent);
      }
      free(aEdges);
      return -1;
    }
    graphAddParent(g, ci, pi);
    bytesFree(&aEdges[i].child);
    bytesFree(&aEdges[i].parent);
  }
  free(aEdges);
  return graphBuildTopoOrder(g);
}

/* ---------- Patch Query & Replay ---------- */

static int fetchPatchStatements(
  const EngineApi *eng,
  sqlite3 *db,
  const Bytes *srcRef,
  const Bytes *dstRef,
  BytesList *pOut
){
  sqlite3_stmt *pStmt = 0;
  int rc;
  memset(pOut, 0, sizeof(*pOut));
  rc = eng->prepare_v2(
      db,
      "SELECT statement FROM dolt_patch(?, ?)"
      " WHERE table_name <> 'dolt_rebase' ORDER BY statement_order",
      -1, &pStmt, 0);
  if( rc != SQLITE_OK ){
    setErr("dolt_patch(%s, %s) prepare failed: %s",
           srcRef->p, dstRef->p, eng->errmsg(db));
    return -1;
  }
  eng->bind_text(pStmt, 1, srcRef->p, srcRef->n, SQLITE_TRANSIENT);
  eng->bind_text(pStmt, 2, dstRef->p, dstRef->n, SQLITE_TRANSIENT);
  while( (rc = eng->step(pStmt)) == SQLITE_ROW ){
    bytesListPush(pOut, colBytes(eng, pStmt, 0));
  }
  eng->finalize(pStmt);
  if( rc != SQLITE_DONE ){
    setErr("dolt_patch(%s, %s) step failed: %s",
           srcRef->p, dstRef->p, eng->errmsg(db));
    bytesListFree(pOut);
    return -1;
  }
  return 0;
}

static int replayStatements(
  const EngineApi *newEng,
  sqlite3 *newDb,
  const BytesList *stmts
){
  int i;
  int rc = 0;
  if( stmts->n == 0 ) return 0;

  /* Triggers and CHECK constraints off during patch replay: the patch already
  ** holds rows written by original triggers and may contain historical rows
  ** committed with constraint violations or ignore_check_constraints=ON. */
  (void)newEng->db_config(newDb, SQLITE_DBCONFIG_ENABLE_TRIGGER, 0, (int*)0);
  (void)newEng->exec(newDb, "PRAGMA ignore_check_constraints = ON;", 0, 0, 0);
  if( execSimple(newEng, newDb, "BEGIN;") != 0 ){
    (void)newEng->exec(newDb, "PRAGMA ignore_check_constraints = OFF;", 0, 0, 0);
    (void)newEng->db_config(newDb, SQLITE_DBCONFIG_ENABLE_TRIGGER, 1, (int*)0);
    return -1;
  }
  for(i = 0; i < stmts->n; i++){
    if( execBytesScript(newEng, newDb, &stmts->a[i]) != 0 ){
      (void)newEng->exec(newDb, "ROLLBACK;", 0, 0, 0);
      rc = -1;
      break;
    }
  }
  if( rc == 0 ){
    if( execSimple(newEng, newDb, "COMMIT;") != 0 ){
      (void)newEng->exec(newDb, "ROLLBACK;", 0, 0, 0);
      rc = -1;
    }
  }
  (void)newEng->exec(newDb, "PRAGMA ignore_check_constraints = OFF;", 0, 0, 0);
  (void)newEng->db_config(newDb, SQLITE_DBCONFIG_ENABLE_TRIGGER, 1, (int*)0);
  return rc;
}

/* ---------- Streaming Content Verification ---------- */

static int loadFilteredSchema(
  const EngineApi *eng,
  sqlite3 *db,
  SchemaList *pOut
){
  BytesList shadows;
  sqlite3_stmt *pStmt = 0;
  int rc;

  memset(&shadows, 0, sizeof(shadows));
  memset(pOut, 0, sizeof(*pOut));

  rc = eng->prepare_v2(
      db, "SELECT name FROM pragma_table_list WHERE type='shadow'",
      -1, &pStmt, 0);
  if( rc != SQLITE_OK ){
    setErr("pragma_table_list failed: %s", eng->errmsg(db));
    return -1;
  }
  while( (rc = eng->step(pStmt)) == SQLITE_ROW ){
    bytesListPush(&shadows, colBytes(eng, pStmt, 0));
  }
  eng->finalize(pStmt);
  if( rc != SQLITE_DONE ){
    setErr("pragma_table_list step failed: %s", eng->errmsg(db));
    bytesListFree(&shadows);
    return -1;
  }

  rc = eng->prepare_v2(
      db,
      "SELECT type, name, tbl_name, sql FROM sqlite_schema"
      " WHERE name NOT LIKE 'sqlite_%' ORDER BY type, name",
      -1, &pStmt, 0);
  if( rc != SQLITE_OK ){
    setErr("sqlite_schema query failed: %s", eng->errmsg(db));
    bytesListFree(&shadows);
    return -1;
  }
  while( (rc = eng->step(pStmt)) == SQLITE_ROW ){
    SchemaRow r;
    r.type    = colBytes(eng, pStmt, 0);
    r.name    = colBytes(eng, pStmt, 1);
    r.tblName = colBytes(eng, pStmt, 2);
    r.sql     = colBytes(eng, pStmt, 3);
    if( bytesListContains(&shadows, &r.tblName) ){
      bytesFree(&r.type); bytesFree(&r.name);
      bytesFree(&r.tblName); bytesFree(&r.sql);
      continue;
    }
    schemaListPush(pOut, r);
  }
  eng->finalize(pStmt);
  bytesListFree(&shadows);
  if( rc != SQLITE_DONE ){
    setErr("sqlite_schema step failed: %s", eng->errmsg(db));
    schemaListFree(pOut);
    return -1;
  }
  return 0;
}

static char *quoteIdent(const Bytes *name){
  int i, extra = 0;
  char *zOut, *p;
  for(i = 0; i < name->n; i++){
    if( name->p[i] == '"' ) extra++;
  }
  zOut = (char*)xmalloc((size_t)name->n + (size_t)extra + 3);
  p = zOut;
  *p++ = '"';
  for(i = 0; i < name->n; i++){
    if( name->p[i] == '"' ) *p++ = '"';
    *p++ = name->p[i];
  }
  *p++ = '"';
  *p = '\0';
  return zOut;
}

static int loadVisibleTableColumns(
  const EngineApi *eng,
  sqlite3 *db,
  const Bytes *tableName,
  BytesList *pOut
){
  sqlite3_stmt *pStmt = 0;
  int rc;
  memset(pOut, 0, sizeof(*pOut));
  /* pragma_table_xinfo includes normal (hidden=0) and generated (hidden=2,3)
  ** columns matching SELECT *, while excluding hidden virtual-table columns
  ** (hidden=1). */
  rc = eng->prepare_v2(
      db,
      "SELECT name FROM pragma_table_xinfo(?) WHERE hidden IN (0, 2, 3) ORDER BY cid",
      -1, &pStmt, 0);
  if( rc != SQLITE_OK ){
    setErr("pragma_table_xinfo failed on '%s': %s", tableName->p, eng->errmsg(db));
    return -1;
  }
  eng->bind_text(pStmt, 1, tableName->p, tableName->n, SQLITE_TRANSIENT);
  while( (rc = eng->step(pStmt)) == SQLITE_ROW ){
    bytesListPush(pOut, colBytes(eng, pStmt, 0));
  }
  eng->finalize(pStmt);
  if( rc != SQLITE_DONE ){
    setErr("pragma_table_xinfo step failed on '%s': %s", tableName->p, eng->errmsg(db));
    bytesListFree(pOut);
    return -1;
  }
  return 0;
}

static int compareTableRows(
  const EngineApi *oldEng, sqlite3 *oldDb,
  const EngineApi *newEng, sqlite3 *newDb,
  const Bytes *tableName,
  const char *zLabel
){
  BytesList colsOld, colsNew;
  char **azQuotedCols = 0;
  char *zQuoted = 0;
  char *zSql = 0;
  size_t nSqlCap;
  size_t off;
  sqlite3_stmt *sOld = 0, *sNew = 0;
  int rcOld, rcNew;
  sqlite3_int64 iRow = 0;
  int i;

  memset(&colsOld, 0, sizeof(colsOld));
  memset(&colsNew, 0, sizeof(colsNew));
  if( loadVisibleTableColumns(oldEng, oldDb, tableName, &colsOld) != 0 ) return -1;
  if( loadVisibleTableColumns(newEng, newDb, tableName, &colsNew) != 0 ){
    bytesListFree(&colsOld);
    return -1;
  }
  if( colsOld.n != colsNew.n ){
    setErr("verification mismatch at %s table '%s': column count %d vs %d",
           zLabel, tableName->p, colsOld.n, colsNew.n);
    bytesListFree(&colsOld);
    bytesListFree(&colsNew);
    return -1;
  }
  for(i = 0; i < colsOld.n; i++){
    if( !bytesEq(&colsOld.a[i], &colsNew.a[i]) ){
      setErr("verification mismatch at %s table '%s': column %d name '%s' vs '%s'",
             zLabel, tableName->p, i, colsOld.a[i].p, colsNew.a[i].p);
      bytesListFree(&colsOld);
      bytesListFree(&colsNew);
      return -1;
    }
  }
  bytesListFree(&colsNew);
  if( colsOld.n <= 0 ){
    bytesListFree(&colsOld);
    return 0;
  }

  zQuoted = quoteIdent(tableName);
  azQuotedCols = (char**)xmalloc((size_t)colsOld.n * sizeof(char*));
  nSqlCap = strlen(zQuoted) + 64;
  for(i = 0; i < colsOld.n; i++){
    azQuotedCols[i] = quoteIdent(&colsOld.a[i]);
    /* SELECT col + ORDER BY col COLLATE BINARY */
    nSqlCap += strlen(azQuotedCols[i]) * 2 + 24;
  }
  zSql = (char*)xmalloc(nSqlCap);
  off = (size_t)snprintf(zSql, nSqlCap, "SELECT ");
  for(i = 0; i < colsOld.n; i++){
    off += (size_t)snprintf(zSql + off, nSqlCap - off, "%s%s",
                            i > 0 ? ", " : "", azQuotedCols[i]);
  }
  off += (size_t)snprintf(zSql + off, nSqlCap - off, " FROM %s ORDER BY ", zQuoted);
  for(i = 0; i < colsOld.n; i++){
    off += (size_t)snprintf(zSql + off, nSqlCap - off, "%s%s COLLATE BINARY",
                            i > 0 ? ", " : "", azQuotedCols[i]);
  }
  for(i = 0; i < colsOld.n; i++) free(azQuotedCols[i]);
  free(azQuotedCols);
  free(zQuoted);
  bytesListFree(&colsOld);

  if( oldEng->prepare_v2(oldDb, zSql, -1, &sOld, 0) != SQLITE_OK ){
    setErr("verify prepare (old) failed on %s: %s", tableName->p, oldEng->errmsg(oldDb));
    free(zSql);
    return -1;
  }
  if( newEng->prepare_v2(newDb, zSql, -1, &sNew, 0) != SQLITE_OK ){
    setErr("verify prepare (new) failed on %s: %s", tableName->p, newEng->errmsg(newDb));
    oldEng->finalize(sOld);
    free(zSql);
    return -1;
  }
  free(zSql);

  for(;;){
    rcOld = oldEng->step(sOld);
    rcNew = newEng->step(sNew);
    if( rcOld == SQLITE_DONE && rcNew == SQLITE_DONE ) break;
    if( rcOld != SQLITE_ROW || rcNew != SQLITE_ROW ){
      setErr("verification mismatch at %s table '%s' row %lld (old rc=%d, new rc=%d)",
             zLabel, tableName->p, (long long)iRow, rcOld, rcNew);
      oldEng->finalize(sOld); newEng->finalize(sNew);
      return -1;
    }
    if( oldEng->column_count(sOld) != newEng->column_count(sNew) ){
      setErr("verification mismatch at %s table '%s' row %lld: column count changed",
             zLabel, tableName->p, (long long)iRow);
      oldEng->finalize(sOld); newEng->finalize(sNew);
      return -1;
    }
    for(i = 0; i < oldEng->column_count(sOld); i++){
      int tOld = oldEng->column_type(sOld, i);
      int tNew = newEng->column_type(sNew, i);
      if( tOld != tNew ){
        setErr("verification mismatch at %s table '%s' row %lld col %d: type %d vs %d",
               zLabel, tableName->p, (long long)iRow, i, tOld, tNew);
        oldEng->finalize(sOld); newEng->finalize(sNew);
        return -1;
      }
      if( tOld == SQLITE_INTEGER ){
        if( oldEng->column_int64(sOld, i) != newEng->column_int64(sNew, i) ){
          setErr("verification mismatch at %s table '%s' row %lld col %d (integer)",
                 zLabel, tableName->p, (long long)iRow, i);
          oldEng->finalize(sOld); newEng->finalize(sNew);
          return -1;
        }
      }else if( tOld == SQLITE_FLOAT ){
        double d1 = oldEng->column_double(sOld, i);
        double d2 = newEng->column_double(sNew, i);
        if( !(d1 != d1 && d2 != d2) && memcmp(&d1, &d2, sizeof(double)) != 0 ){
          setErr("verification mismatch at %s table '%s' row %lld col %d (float)",
                 zLabel, tableName->p, (long long)iRow, i);
          oldEng->finalize(sOld); newEng->finalize(sNew);
          return -1;
        }
      }else if( tOld == SQLITE_TEXT || tOld == SQLITE_BLOB ){
        int n1 = oldEng->column_bytes(sOld, i);
        int n2 = newEng->column_bytes(sNew, i);
        const void *p1 = oldEng->column_blob(sOld, i);
        const void *p2 = newEng->column_blob(sNew, i);
        if( n1 != n2 || (n1 > 0 && memcmp(p1, p2, (size_t)n1) != 0) ){
          setErr("verification mismatch at %s table '%s' row %lld col %d (len %d vs %d)",
                 zLabel, tableName->p, (long long)iRow, i, n1, n2);
          oldEng->finalize(sOld); newEng->finalize(sNew);
          return -1;
        }
      }
    }
    iRow++;
  }

  oldEng->finalize(sOld);
  newEng->finalize(sNew);
  return 0;
}

static int verifySnapshotMatches(
  const EngineApi *oldEng, const char *zOldPath, const char *zOldRef,
  const EngineApi *newEng, const char *zNewPath, const char *zNewRef,
  sqlite3 *newOpenDb,
  const char *zLabel
){
  sqlite3 *oldRefDb = 0;
  sqlite3 *newRefDb = 0;
  SchemaList sOld, sNew;
  int i, rc = 0;

  memset(&sOld, 0, sizeof(sOld));
  memset(&sNew, 0, sizeof(sNew));

  if( openDb(oldEng, zOldPath, zOldRef, SQLITE_OPEN_READONLY, &oldRefDb) != 0 ){
    return -1;
  }
  if( newOpenDb ){
    newRefDb = newOpenDb;
  }else if( openDb(newEng, zNewPath, zNewRef, SQLITE_OPEN_READONLY, &newRefDb) != 0 ){
    engineCloseDb(oldEng, oldRefDb);
    return -1;
  }

  if( loadFilteredSchema(oldEng, oldRefDb, &sOld) != 0
   || loadFilteredSchema(newEng, newRefDb, &sNew) != 0 ){
    rc = -1;
    goto done;
  }
  if( sOld.n != sNew.n ){
    setErr("verification mismatch at %s: schema entry count %d vs %d",
           zLabel, sOld.n, sNew.n);
    rc = -1;
    goto done;
  }
  for(i = 0; i < sOld.n; i++){
    if( !bytesEq(&sOld.a[i].type, &sNew.a[i].type)
     || !bytesEq(&sOld.a[i].name, &sNew.a[i].name)
     || !bytesEq(&sOld.a[i].tblName, &sNew.a[i].tblName)
     || !bytesEq(&sOld.a[i].sql, &sNew.a[i].sql) ){
      setErr("verification mismatch at %s: schema differs at entry '%s'",
             zLabel, sOld.a[i].name.p);
      rc = -1;
      goto done;
    }
  }
  for(i = 0; i < sOld.n; i++){
    if( bytesEqStr(&sOld.a[i].type, "table") ){
      if( compareTableRows(oldEng, oldRefDb, newEng, newRefDb,
                           &sOld.a[i].name, zLabel) != 0 ){
        rc = -1;
        goto done;
      }
    }
  }

done:
  schemaListFree(&sOld);
  schemaListFree(&sNew);
  engineCloseDb(oldEng, oldRefDb);
  if( !newOpenDb ) engineCloseDb(newEng, newRefDb);
  return rc;
}

/* ---------- Remote Clone Helper (--from-remote) ---------- */

static int cloneRemoteWithOldEngine(
  const EngineApi *oldEng,
  const char *zUrl,
  char *zTmpDirOut,
  size_t nTmpDirOut,
  char *zTmpPathOut,
  size_t nTmpPathOut
){
  sqlite3 *cloneDb = 0;
  Bytes bUrl = bytesFromStr(zUrl);
  int rc;

  zTmpDirOut[0] = '\0';
  zTmpPathOut[0] = '\0';
#if defined(_WIN32)
  {
    wchar_t wTmpDir[MAX_PATH];
    wchar_t wTmpFile[MAX_PATH];
    DWORD nDir = GetTempPathW((DWORD)(sizeof(wTmpDir)/sizeof(wTmpDir[0])), wTmpDir);
    if( nDir == 0 || nDir >= (DWORD)(sizeof(wTmpDir)/sizeof(wTmpDir[0])) ){
      wTmpDir[0] = L'.'; wTmpDir[1] = L'\\'; wTmpDir[2] = 0;
    }
    if( GetTempFileNameW(wTmpDir, L"dlm", 0, wTmpFile) == 0 ){
      setErr("GetTempFileNameW failed (error %lu)", (unsigned long)GetLastError());
      bytesFree(&bUrl);
      return -1;
    }
    (void)_wremove(wTmpFile);
    {
      char *zUtf8 = wideToUtf8(wTmpFile);
      if( !zUtf8 ){
        setErr("failed to convert temp path to UTF-8");
        bytesFree(&bUrl);
        return -1;
      }
      snprintf(zTmpPathOut, nTmpPathOut, "%s", zUtf8);
      free(zUtf8);
    }
  }
#else
  {
    const char *zTmp = getenv("TMPDIR");
    if( !zTmp || !zTmp[0] ) zTmp = "/tmp";
    snprintf(zTmpDirOut, nTmpDirOut, "%s/doltlite-migrate-XXXXXX", zTmp);
    if( !mkdtemp(zTmpDirOut) ){
      setErr("mkdtemp(%s) failed: %s", zTmpDirOut, strerror(errno));
      zTmpDirOut[0] = '\0';
      bytesFree(&bUrl);
      return -1;
    }
    snprintf(zTmpPathOut, nTmpPathOut, "%s/clone.db", zTmpDirOut);
  }
#endif

  if( openDb(oldEng, zTmpPathOut, 0,
             SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE, &cloneDb) != 0 ){
    removeFileIfExists(zTmpPathOut);
    if( zTmpDirOut[0] ){ removeDirIfEmpty(zTmpDirOut); zTmpDirOut[0] = '\0'; }
    zTmpPathOut[0] = '\0';
    bytesFree(&bUrl);
    return -1;
  }
  rc = execSingleBound1(oldEng, cloneDb, "SELECT dolt_clone(?);", &bUrl);
  engineCloseDb(oldEng, cloneDb);
  bytesFree(&bUrl);
  if( rc != 0 ){
    removeFileIfExists(zTmpPathOut);
    if( zTmpDirOut[0] ){ removeDirIfEmpty(zTmpDirOut); zTmpDirOut[0] = '\0'; }
    zTmpPathOut[0] = '\0';
    return -1;
  }
  return 0;
}

/* ---------- Core Migration Driver ---------- */

static int isAllZeroHex(const Bytes *b){
  int i;
  if( b->n == 0 ) return 1;
  for(i = 0; i < b->n; i++){
    if( b->p[i] != '0' ) return 0;
  }
  return 1;
}

static Bytes pickScratchBranchName(const BranchList *branches){
  Bytes cand = bytesFromStr(SCRATCH_BRANCH);
  int suffix = 1;
  while( branchListFind(branches, &cand) >= 0 ){
    char aBuf[64];
    bytesFree(&cand);
    snprintf(aBuf, sizeof(aBuf), SCRATCH_BRANCH "_%d", suffix++);
    cand = bytesFromStr(aBuf);
  }
  return cand;
}

static int runMigration(const MigrateOpts *opt, const char *zExeDir){
  EngineApi oldEng, newEng;
  sqlite3 *oldDb = 0, *newDb = 0;
  BranchList branches, remoteBranches;
  TagList tags;
  RemoteList remotes;
  BytesList skipped;
  CommitGraph graph;
  Bytes defaultBranch = {0, 0};
  Bytes emptyHash = {0, 0};
  Bytes scratchBranch = {0, 0};
  char aCloneTmpDir[4096];
  char aCloneTmp[4096];
  const char *zSrcPath = opt->zOldPath;
  int oldFmt = opt->fromFormat;
  int newFmt = 0;
  int createdNewDb = 0;
  int rc = -1;
  int i;

  memset(&oldEng, 0, sizeof(oldEng));
  memset(&newEng, 0, sizeof(newEng));
  memset(&branches, 0, sizeof(branches));
  memset(&remoteBranches, 0, sizeof(remoteBranches));
  memset(&tags, 0, sizeof(tags));
  memset(&remotes, 0, sizeof(remotes));
  memset(&skipped, 0, sizeof(skipped));
  memset(&graph, 0, sizeof(graph));
  aCloneTmpDir[0] = '\0';
  aCloneTmp[0] = '\0';

  if( fileExists(opt->zNewPath) ){
    setErr("destination '%s' already exists", opt->zNewPath);
    goto cleanup;
  }

  if( opt->zFromRemote ){
    if( oldFmt <= 0 ) oldFmt = 12;
  }else{
    if( readFileFormatVersion(opt->zOldPath, &oldFmt) != 0 ) goto cleanup;
  }

  if( resolveOldLib(opt->zOldLib, zExeDir, oldFmt, &oldEng) != 0 ) goto cleanup;
  if( resolveNewLib(opt->zNewLib, zExeDir, &newEng) != 0 ) goto cleanup;

  if( opt->zFromRemote ){
    if( !opt->quiet ){
      fprintf(stderr, "cloning %s (format %d)...\n", opt->zFromRemote, oldFmt);
    }
    if( cloneRemoteWithOldEngine(&oldEng, opt->zFromRemote,
                                 aCloneTmpDir, sizeof(aCloneTmpDir),
                                 aCloneTmp, sizeof(aCloneTmp)) != 0 ){
      goto cleanup;
    }
    zSrcPath = aCloneTmp;
  }

  if( openDb(&oldEng, zSrcPath, 0, SQLITE_OPEN_READONLY, &oldDb) != 0 ) goto cleanup;

  /* Read local branches */
  {
    sqlite3_stmt *pStmt = 0;
    int sr;
    if( oldEng.prepare_v2(oldDb, "SELECT name, hash FROM dolt_branches",
                          -1, &pStmt, 0) != SQLITE_OK ){
      setErr("failed to read dolt_branches: %s", oldEng.errmsg(oldDb));
      goto cleanup;
    }
    while( (sr = oldEng.step(pStmt)) == SQLITE_ROW ){
      Bytes name = colBytes(&oldEng, pStmt, 0);
      Bytes hash = colBytes(&oldEng, pStmt, 1);
      if( name.n >= 12 && memcmp(name.p, "dolt_rebase_", 12) == 0 ){
        char aMsg[512];
        snprintf(aMsg, sizeof(aMsg), "rebase in progress on %s", name.p + 12);
        bytesListPush(&skipped, bytesFromStr(aMsg));
        bytesFree(&name); bytesFree(&hash);
      }else if( isAllZeroHex(&hash) ){
        char aMsg[512];
        snprintf(aMsg, sizeof(aMsg), "branch %s has no commits", name.p);
        bytesListPush(&skipped, bytesFromStr(aMsg));
        bytesFree(&name); bytesFree(&hash);
      }else{
        branchListPush(&branches, name, hash, 0);
      }
    }
    oldEng.finalize(pStmt);
    if( sr != SQLITE_DONE ){
      setErr("failed stepping dolt_branches: %s", oldEng.errmsg(oldDb));
      goto cleanup;
    }
  }

  /* Read remote-tracking branches (if supported by old engine) */
  {
    sqlite3_stmt *pStmt = 0;
    if( oldEng.prepare_v2(oldDb, "SELECT name, hash FROM dolt_remote_branches",
                          -1, &pStmt, 0) == SQLITE_OK ){
      while( oldEng.step(pStmt) == SQLITE_ROW ){
        Bytes name = colBytes(&oldEng, pStmt, 0);
        Bytes hash = colBytes(&oldEng, pStmt, 1);
        if( !isAllZeroHex(&hash) ){
          branchListPush(&remoteBranches, name, hash, 1);
        }else{
          bytesFree(&name); bytesFree(&hash);
        }
      }
      oldEng.finalize(pStmt);
    }
  }

  /* Materialize or warn about remote-tracking branches */
  {
    BytesList unmigratedRemote;
    memset(&unmigratedRemote, 0, sizeof(unmigratedRemote));
    for(i = 0; i < remoteBranches.n; i++){
      const char *p = remoteBranches.a[i].name.p;
      const char *pSlash;
      if( strncmp(p, "remotes/", 8) == 0 ) p += 8;
      pSlash = strchr(p, '/');
      if( !pSlash || !pSlash[1] ) continue;
      {
        Bytes localName = bytesFromStr(pSlash + 1);
        int existingIdx = branchListFind(&branches, &localName);
        if( existingIdx < 0 ){
          if( opt->includeRemoteBranches ){
            branchListPush(&branches, localName,
                           bytesDup(remoteBranches.a[i].hash.p,
                                    remoteBranches.a[i].hash.n), 1);
          }else{
            bytesListPush(&unmigratedRemote,
                          bytesDup(remoteBranches.a[i].name.p,
                                   remoteBranches.a[i].name.n));
            bytesFree(&localName);
          }
        }else{
          if( !bytesEq(&branches.a[existingIdx].hash, &remoteBranches.a[i].hash)
           && !opt->quiet ){
            fprintf(stderr, "warning: remote-tracking branch '%s' differs from "
                    "'%s' and was not overwritten\n",
                    remoteBranches.a[i].name.p, localName.p);
          }
          bytesFree(&localName);
        }
      }
    }
    if( unmigratedRemote.n > 0 && !opt->quiet ){
      int j;
      fprintf(stderr, "warning: %d remote-tracking branch(es) not local "
              "(pass --include-remote-branches to include):", unmigratedRemote.n);
      for(j = 0; j < unmigratedRemote.n; j++){
        fprintf(stderr, " %s", unmigratedRemote.a[j].p);
      }
      fprintf(stderr, "\n");
    }
    bytesListFree(&unmigratedRemote);
  }

  if( branches.n > 1 ){
    qsort(branches.a, (size_t)branches.n, sizeof(BranchEntry), cmpBranchEntry);
  }

  /* Read tags */
  {
    sqlite3_stmt *pStmt = 0;
    int sr;
    if( oldEng.prepare_v2(
            oldDb,
            "SELECT tag_name, tag_hash, tagger, email,"
            " CAST(strftime('%s', date) AS INTEGER), message FROM dolt_tags",
            -1, &pStmt, 0) != SQLITE_OK ){
      setErr("failed to read dolt_tags: %s", oldEng.errmsg(oldDb));
      goto cleanup;
    }
    while( (sr = oldEng.step(pStmt)) == SQLITE_ROW ){
      TagEntry t;
      t.name      = colBytes(&oldEng, pStmt, 0);
      t.hash      = colBytes(&oldEng, pStmt, 1);
      t.tagger    = colBytes(&oldEng, pStmt, 2);
      t.email     = colBytes(&oldEng, pStmt, 3);
      t.timestamp = oldEng.column_int64(pStmt, 4);
      t.message   = colBytes(&oldEng, pStmt, 5);
      tagListPush(&tags, t);
    }
    oldEng.finalize(pStmt);
    if( sr != SQLITE_DONE ){
      setErr("failed stepping dolt_tags: %s", oldEng.errmsg(oldDb));
      goto cleanup;
    }
  }

  /* Default branch & remotes */
  if( querySingleText(&oldEng, oldDb, "SELECT dolt_default_branch()",
                      0, &defaultBranch) != 0 ) goto cleanup;
  {
    sqlite3_stmt *pStmt = 0;
    int sr;
    if( oldEng.prepare_v2(oldDb, "SELECT name, url FROM dolt_remotes",
                          -1, &pStmt, 0) != SQLITE_OK ){
      setErr("failed to read dolt_remotes: %s", oldEng.errmsg(oldDb));
      goto cleanup;
    }
    while( (sr = oldEng.step(pStmt)) == SQLITE_ROW ){
      remoteListPush(&remotes,
                     colBytes(&oldEng, pStmt, 0),
                     colBytes(&oldEng, pStmt, 1));
    }
    oldEng.finalize(pStmt);
    if( sr != SQLITE_DONE ){
      setErr("failed stepping dolt_remotes: %s", oldEng.errmsg(oldDb));
      goto cleanup;
    }
  }

  /* Build deterministic topological commit graph */
  if( readCommitGraph(&oldEng, oldDb, &branches, &tags, &graph) != 0 ) goto cleanup;

  /* Create target database & scratch branch */
  if( openDb(&newEng, opt->zNewPath, 0,
             SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE, &newDb) != 0 ){
    goto cleanup;
  }
  createdNewDb = 1;
  if( execSimple(&newEng, newDb, "SELECT dolt_version();") != 0 ) goto cleanup;
  if( readFileFormatVersion(opt->zNewPath, &newFmt) == 0 ){
    if( newFmt == oldFmt && !opt->forceSameFormat ){
      setErr("source and target engines both use storage format %d "
             "(pass --force-same-format to rebuild anyway)", oldFmt);
      goto cleanup;
    }
  }
  scratchBranch = pickScratchBranchName(&branches);
  if( execSingleBound1(&newEng, newDb, "SELECT dolt_checkout('-b', ?);",
                       &scratchBranch) != 0 ){
    goto cleanup;
  }
  if( querySingleText(&newEng, newDb, "SELECT commit_hash FROM dolt_log LIMIT 1",
                      0, &emptyHash) != 0 ){
    goto cleanup;
  }

  /* Replay every commit in topological order */
  for(i = 0; i < graph.nOrder; i++){
    CommitNode *node = &graph.a[graph.aOrder[i]];
    Bytes committer = {0, 0}, email = {0, 0}, message = {0, 0};
    sqlite3_int64 ts = 0;
    BytesList stmts;
    const Bytes *baseHash = &emptyHash;
    Bytes newParents = {0, 0};

    memset(&stmts, 0, sizeof(stmts));

    /* Fetch commit metadata */
    {
      sqlite3_stmt *pStmt = 0;
      int sr;
      if( oldEng.prepare_v2(
              oldDb,
              "SELECT committer, email, CAST(strftime('%s', date) AS INTEGER),"
              " message FROM dolt_log(?) LIMIT 1",
              -1, &pStmt, 0) != SQLITE_OK ){
        setErr("dolt_log prepare failed: %s", oldEng.errmsg(oldDb));
        goto cleanup;
      }
      oldEng.bind_text(pStmt, 1, node->hash.p, node->hash.n, SQLITE_TRANSIENT);
      sr = oldEng.step(pStmt);
      if( sr != SQLITE_ROW ){
        setErr("no log entry for commit %s", node->hash.p);
        oldEng.finalize(pStmt);
        goto cleanup;
      }
      committer = colBytes(&oldEng, pStmt, 0);
      email     = colBytes(&oldEng, pStmt, 1);
      ts        = oldEng.column_int64(pStmt, 2);
      message   = colBytes(&oldEng, pStmt, 3);
      oldEng.finalize(pStmt);
    }

    if( node->nParent > 0 ){
      CommitNode *p0 = &graph.a[node->aParent[0]];
      baseHash = &p0->mappedHash;
      if( fetchPatchStatements(&oldEng, oldDb, &p0->hash, &node->hash, &stmts) != 0 ){
        bytesFree(&committer); bytesFree(&email); bytesFree(&message);
        goto cleanup;
      }
    }else{
      sqlite3 *rootDb = 0;
      sqlite3_int64 nSchema = 0;
      if( openDb(&oldEng, zSrcPath, node->hash.p, SQLITE_OPEN_READONLY, &rootDb) != 0 ){
        bytesFree(&committer); bytesFree(&email); bytesFree(&message);
        goto cleanup;
      }
      if( querySingleInt64(&oldEng, rootDb, "SELECT count(*) FROM sqlite_schema",
                           0, &nSchema) != 0 ){
        engineCloseDb(&oldEng, rootDb);
        bytesFree(&committer); bytesFree(&email); bytesFree(&message);
        goto cleanup;
      }
      engineCloseDb(&oldEng, rootDb);
      if( nSchema != 0 ){
        setErr("root commit %s is not empty (%lld schema rows)",
               node->hash.p, (long long)nSchema);
        bytesFree(&committer); bytesFree(&email); bytesFree(&message);
        goto cleanup;
      }
    }

    /* Assemble comma-separated mapped parent list */
    if( node->nParent > 0 ){
      size_t total = 0;
      char *pBuf, *pCur;
      int j;
      for(j = 0; j < node->nParent; j++){
        total += (size_t)graph.a[node->aParent[j]].mappedHash.n + (j > 0 ? 1 : 0);
      }
      pBuf = (char*)xmalloc(total + 1);
      pCur = pBuf;
      for(j = 0; j < node->nParent; j++){
        const Bytes *mh = &graph.a[node->aParent[j]].mappedHash;
        if( j > 0 ) *pCur++ = ',';
        memcpy(pCur, mh->p, (size_t)mh->n);
        pCur += mh->n;
      }
      *pCur = '\0';
      newParents.p = pBuf;
      newParents.n = (int)total;
    }else{
      newParents = bytesDup("", 0);
    }

    if( execSingleBound1(&newEng, newDb, "SELECT dolt_reset('--hard', ?);",
                         baseHash) != 0
     || replayStatements(&newEng, newDb, &stmts) != 0 ){
      bytesListFree(&stmts);
      bytesFree(&committer); bytesFree(&email);
      bytesFree(&message); bytesFree(&newParents);
      goto cleanup;
    }
    bytesListFree(&stmts);

    /* Create migrated commit with exact original metadata */
    {
      sqlite3_stmt *pStmt = 0;
      int sr;
      if( newEng.prepare_v2(
              newDb, "SELECT dolt_migrate_commit(?, ?, ?, ?, ?);",
              -1, &pStmt, 0) != SQLITE_OK ){
        setErr("dolt_migrate_commit prepare failed: %s", newEng.errmsg(newDb));
        bytesFree(&committer); bytesFree(&email);
        bytesFree(&message); bytesFree(&newParents);
        goto cleanup;
      }
      newEng.bind_text(pStmt, 1, newParents.p, newParents.n, SQLITE_TRANSIENT);
      newEng.bind_text(pStmt, 2, committer.p, committer.n, SQLITE_TRANSIENT);
      newEng.bind_text(pStmt, 3, email.p, email.n, SQLITE_TRANSIENT);
      newEng.bind_int64(pStmt, 4, ts);
      newEng.bind_text(pStmt, 5, message.p, message.n, SQLITE_TRANSIENT);
      sr = newEng.step(pStmt);
      if( sr != SQLITE_ROW ){
        setErr("dolt_migrate_commit failed for %s: %s",
               node->hash.p, newEng.errmsg(newDb));
        newEng.finalize(pStmt);
        bytesFree(&committer); bytesFree(&email);
        bytesFree(&message); bytesFree(&newParents);
        goto cleanup;
      }
      node->mappedHash = colBytes(&newEng, pStmt, 0);
      newEng.finalize(pStmt);
    }
    bytesFree(&committer);
    bytesFree(&email);
    bytesFree(&message);
    bytesFree(&newParents);

    if( execSingleBound1(&newEng, newDb, "SELECT dolt_reset('--hard', ?);",
                         &node->mappedHash) != 0 ){
      goto cleanup;
    }

    if( opt->verify == VERIFY_ALL ){
      if( verifySnapshotMatches(&oldEng, zSrcPath, node->hash.p,
                                &newEng, opt->zNewPath, 0, newDb,
                                node->hash.p) != 0 ){
        goto cleanup;
      }
    }

    if( !opt->quiet ){
      printf("[%d/%d] %s -> %s\n",
             i + 1, graph.nOrder, node->hash.p, node->mappedHash.p);
    }
  }

  /* Wire branches, default branch, tags, and remotes */
  for(i = 0; i < branches.n; i++){
    int idx = graphFind(&graph, &branches.a[i].hash);
    if( idx < 0 ){
      setErr("internal error: branch %s tip not in commit graph", branches.a[i].name.p);
      goto cleanup;
    }
    if( execSingleBound2(&newEng, newDb, "SELECT dolt_branch('-f', ?, ?);",
                         &branches.a[i].name, &graph.a[idx].mappedHash) != 0 ){
      goto cleanup;
    }
  }
  if( execSingleBound1(&newEng, newDb, "SELECT dolt_checkout(?);", &defaultBranch) != 0
   || execSingleBound1(&newEng, newDb, "SELECT dolt_branch('-D', ?);", &scratchBranch) != 0 ){
    goto cleanup;
  }
  if( !bytesEqStr(&defaultBranch, "main") ){
    Bytes bMain = bytesFromStr("main");
    if( execSingleBound1(&newEng, newDb, "SELECT dolt_default_branch(?);",
                         &defaultBranch) != 0 ){
      bytesFree(&bMain);
      goto cleanup;
    }
    if( branchListFind(&branches, &bMain) < 0 ){
      if( execSimple(&newEng, newDb, "SELECT dolt_branch('-D', 'main');") != 0 ){
        bytesFree(&bMain);
        goto cleanup;
      }
    }
    bytesFree(&bMain);
  }

  for(i = 0; i < tags.n; i++){
    int idx = graphFind(&graph, &tags.a[i].hash);
    sqlite3_stmt *pStmt = 0;
    int sr;
    if( idx < 0 ){
      setErr("internal error: tag %s target not in commit graph", tags.a[i].name.p);
      goto cleanup;
    }
    if( newEng.prepare_v2(
            newDb, "SELECT dolt_migrate_tag(?, ?, ?, ?, ?, ?);",
            -1, &pStmt, 0) == SQLITE_OK ){
      newEng.bind_text(pStmt, 1, tags.a[i].name.p, tags.a[i].name.n, SQLITE_TRANSIENT);
      newEng.bind_text(pStmt, 2, graph.a[idx].mappedHash.p,
                       graph.a[idx].mappedHash.n, SQLITE_TRANSIENT);
      newEng.bind_text(pStmt, 3, tags.a[i].tagger.p, tags.a[i].tagger.n, SQLITE_TRANSIENT);
      newEng.bind_text(pStmt, 4, tags.a[i].email.p, tags.a[i].email.n, SQLITE_TRANSIENT);
      newEng.bind_int64(pStmt, 5, tags.a[i].timestamp);
      newEng.bind_text(pStmt, 6, tags.a[i].message.p, tags.a[i].message.n, SQLITE_TRANSIENT);
      do { sr = newEng.step(pStmt); } while( sr == SQLITE_ROW );
      newEng.finalize(pStmt);
      if( sr != SQLITE_DONE ){
        setErr("dolt_migrate_tag failed for %s: %s",
               tags.a[i].name.p, newEng.errmsg(newDb));
        goto cleanup;
      }
    }else{
      /* Fallback for older target libraries that predate dolt_migrate_tag. */
      Bytes author;
      size_t nAuthor;
      const char *zTagger = tags.a[i].tagger.n > 0 ? tags.a[i].tagger.p : "unknown";
      size_t nTagger = tags.a[i].tagger.n > 0 ? (size_t)tags.a[i].tagger.n : 7;
      nAuthor = nTagger + 2 + (size_t)tags.a[i].email.n + 1;
      author.p = (char*)xmalloc(nAuthor + 1);
      memcpy(author.p, zTagger, nTagger);
      memcpy(author.p + nTagger, " <", 2);
      memcpy(author.p + nTagger + 2, tags.a[i].email.p, (size_t)tags.a[i].email.n);
      author.p[nAuthor - 1] = '>';
      author.p[nAuthor] = '\0';
      author.n = (int)nAuthor;
      if( newEng.prepare_v2(
              newDb, "SELECT dolt_tag(?, ?, '-m', ?, '--author', ?);",
              -1, &pStmt, 0) != SQLITE_OK ){
        setErr("dolt_tag prepare failed: %s", newEng.errmsg(newDb));
        bytesFree(&author);
        goto cleanup;
      }
      newEng.bind_text(pStmt, 1, tags.a[i].name.p, tags.a[i].name.n, SQLITE_TRANSIENT);
      newEng.bind_text(pStmt, 2, graph.a[idx].mappedHash.p,
                       graph.a[idx].mappedHash.n, SQLITE_TRANSIENT);
      newEng.bind_text(pStmt, 3, tags.a[i].message.p, tags.a[i].message.n, SQLITE_TRANSIENT);
      newEng.bind_text(pStmt, 4, author.p, author.n, SQLITE_TRANSIENT);
      do { sr = newEng.step(pStmt); } while( sr == SQLITE_ROW );
      newEng.finalize(pStmt);
      bytesFree(&author);
      if( sr != SQLITE_DONE ){
        setErr("dolt_tag failed for %s: %s", tags.a[i].name.p, newEng.errmsg(newDb));
        goto cleanup;
      }
    }
  }

  /* Remotes */
  {
    const char *zTargetRemote = opt->zPushUrl ? opt->zPushUrl : opt->zRemoteUrl;
    if( zTargetRemote ){
      Bytes bOrigin = bytesFromStr("origin");
      Bytes bUrl = bytesFromStr(zTargetRemote);
      int r = execSingleBound2(&newEng, newDb, "SELECT dolt_remote('add', ?, ?);",
                               &bOrigin, &bUrl);
      bytesFree(&bOrigin); bytesFree(&bUrl);
      if( r != 0 ) goto cleanup;
    }else if( !opt->dropRemotes ){
      for(i = 0; i < remotes.n; i++){
        if( execSingleBound2(&newEng, newDb, "SELECT dolt_remote('add', ?, ?);",
                             &remotes.a[i].name, &remotes.a[i].url) != 0 ){
          goto cleanup;
        }
        if( !opt->quiet ){
          fprintf(stderr, "note: remote '%s' still points to '%s' (repoint to a "
                  "format-%d remote before pushing)\n",
                  remotes.a[i].name.p, remotes.a[i].url.p, newFmt ? newFmt : 13);
        }
      }
    }
  }

  /* Close main newDb handle so per-branch working-set opens do not contend. */
  engineCloseDb(&newEng, newDb);
  newDb = 0;

  /* Replay staged & working changes per local branch */
  for(i = 0; i < branches.n; i++){
    sqlite3 *oldBrDb = 0;
    sqlite3_int64 isMerging = 0, nViol = 0;
    Bytes bHead, bStaged, bWorking;
    BytesList stagedStmts, workingStmts;

    if( branches.a[i].fromRemote ) continue;

    bHead = bytesFromStr("HEAD");
    bStaged = bytesFromStr("STAGED");
    bWorking = bytesFromStr("WORKING");

    memset(&stagedStmts, 0, sizeof(stagedStmts));
    memset(&workingStmts, 0, sizeof(workingStmts));

    if( openDb(&oldEng, zSrcPath, branches.a[i].name.p,
               SQLITE_OPEN_READONLY, &oldBrDb) != 0 ){
      bytesFree(&bHead); bytesFree(&bStaged); bytesFree(&bWorking);
      goto cleanup;
    }
    if( querySingleInt64(&oldEng, oldBrDb, "SELECT is_merging FROM dolt_merge_status",
                         0, &isMerging) != 0 ){
      engineCloseDb(&oldEng, oldBrDb);
      bytesFree(&bHead); bytesFree(&bStaged); bytesFree(&bWorking);
      goto cleanup;
    }
    if( isMerging ){
      char aMsg[512];
      snprintf(aMsg, sizeof(aMsg), "merge in progress on %s", branches.a[i].name.p);
      bytesListPush(&skipped, bytesFromStr(aMsg));
      engineCloseDb(&oldEng, oldBrDb);
      bytesFree(&bHead); bytesFree(&bStaged); bytesFree(&bWorking);
      continue;
    }
    if( querySingleInt64(&oldEng, oldBrDb,
                         "SELECT count(*) FROM dolt_constraint_violations",
                         0, &nViol) == 0 && nViol > 0 ){
      char aMsg[512];
      snprintf(aMsg, sizeof(aMsg), "constraint violations recorded on %s",
               branches.a[i].name.p);
      bytesListPush(&skipped, bytesFromStr(aMsg));
    }

    if( fetchPatchStatements(&oldEng, oldBrDb, &bHead, &bStaged, &stagedStmts) != 0
     || fetchPatchStatements(&oldEng, oldBrDb, &bStaged, &bWorking, &workingStmts) != 0 ){
      engineCloseDb(&oldEng, oldBrDb);
      bytesListFree(&stagedStmts); bytesListFree(&workingStmts);
      bytesFree(&bHead); bytesFree(&bStaged); bytesFree(&bWorking);
      goto cleanup;
    }
    engineCloseDb(&oldEng, oldBrDb);
    bytesFree(&bHead); bytesFree(&bStaged); bytesFree(&bWorking);

    if( stagedStmts.n > 0 || workingStmts.n > 0 ){
      sqlite3 *newBrDb = 0;
      if( openDb(&newEng, opt->zNewPath, branches.a[i].name.p,
                 SQLITE_OPEN_READWRITE, &newBrDb) != 0 ){
        bytesListFree(&stagedStmts); bytesListFree(&workingStmts);
        goto cleanup;
      }
      if( stagedStmts.n > 0 ){
        if( replayStatements(&newEng, newBrDb, &stagedStmts) != 0
         || execSimple(&newEng, newBrDb, "SELECT dolt_add('-A');") != 0 ){
          engineCloseDb(&newEng, newBrDb);
          bytesListFree(&stagedStmts); bytesListFree(&workingStmts);
          goto cleanup;
        }
      }
      if( workingStmts.n > 0 ){
        if( replayStatements(&newEng, newBrDb, &workingStmts) != 0 ){
          engineCloseDb(&newEng, newBrDb);
          bytesListFree(&stagedStmts); bytesListFree(&workingStmts);
          goto cleanup;
        }
      }
      engineCloseDb(&newEng, newBrDb);
      if( opt->verify != VERIFY_NONE ){
        char aLabel[512];
        snprintf(aLabel, sizeof(aLabel), "%s (working set)", branches.a[i].name.p);
        if( verifySnapshotMatches(&oldEng, zSrcPath, branches.a[i].name.p,
                                  &newEng, opt->zNewPath, branches.a[i].name.p,
                                  0, aLabel) != 0 ){
          bytesListFree(&stagedStmts);
          bytesListFree(&workingStmts);
          goto cleanup;
        }
      }
    }
    bytesListFree(&stagedStmts);
    bytesListFree(&workingStmts);
  }

  /* Verify branch tips when --verify tips (--verify all already checked every commit) */
  if( opt->verify == VERIFY_TIPS ){
    for(i = 0; i < branches.n; i++){
      int idx = graphFind(&graph, &branches.a[i].hash);
      if( verifySnapshotMatches(&oldEng, zSrcPath, branches.a[i].hash.p,
                                &newEng, opt->zNewPath,
                                graph.a[idx].mappedHash.p, 0,
                                branches.a[i].name.p) != 0 ){
        goto cleanup;
      }
    }
  }

  /* Write commit map TSV */
  {
    char *zMapPath = 0;
    const char *zUseMap = opt->zCommitMap;
    FILE *fp;
    if( !zUseMap ){
      size_t n = strlen(opt->zNewPath) + sizeof(".commit-map.tsv");
      zMapPath = (char*)xmalloc(n);
      snprintf(zMapPath, n, "%s.commit-map.tsv", opt->zNewPath);
      zUseMap = zMapPath;
    }
    fp = osFopen(zUseMap, "wb");
    if( !fp ){
      setErr("cannot write commit map '%s': %s", zUseMap, strerror(errno));
      free(zMapPath);
      goto cleanup;
    }
    for(i = 0; i < graph.nOrder; i++){
      const CommitNode *node = &graph.a[graph.aOrder[i]];
      fprintf(fp, "%s\t%s\n", node->hash.p, node->mappedHash.p);
    }
    fclose(fp);
    free(zMapPath);
  }

  /* Destination DB is complete and verified; keep it even if optional --push fails. */
  createdNewDb = 0;

  /* Optional push of all branches and tags to new-format remote */
  if( opt->zPushUrl ){
    if( openDb(&newEng, opt->zNewPath, 0, SQLITE_OPEN_READWRITE, &newDb) != 0 ){
      goto cleanup;
    }
    if( branches.n > 0 ){
      if( !opt->quiet ){
        fprintf(stderr, "pushing %d branch(es) to %s...\n",
                branches.n, opt->zPushUrl);
      }
      if( execSimple(&newEng, newDb, "SELECT dolt_push('--force', '--all', 'origin');") != 0 ){
        goto cleanup;
      }
    }
    if( tags.n > 0 ){
      if( !opt->quiet ){
        fprintf(stderr, "pushing %d tag(s) to %s...\n",
                tags.n, opt->zPushUrl);
      }
      if( execSimple(&newEng, newDb, "SELECT dolt_push('--tags', 'origin');") != 0 ){
        goto cleanup;
      }
    }
    engineCloseDb(&newEng, newDb);
    newDb = 0;
  }

  for(i = 0; i < skipped.n; i++){
    fprintf(stderr, "not migrated: %s\n", skipped.a[i].p);
  }
  if( !opt->quiet ){
    printf("migrated %d commits, %d branches, %d tags\n",
           graph.nOrder, branches.n, tags.n);
  }
  rc = 0;

cleanup:
  engineCloseDb(&oldEng, oldDb);
  engineCloseDb(&newEng, newDb);
  if( rc != 0 && createdNewDb ){
    removeFileIfExists(opt->zNewPath);
  }
  bytesFree(&defaultBranch);
  bytesFree(&emptyHash);
  bytesFree(&scratchBranch);
  graphFree(&graph);
  branchListFree(&branches);
  branchListFree(&remoteBranches);
  tagListFree(&tags);
  remoteListFree(&remotes);
  bytesListFree(&skipped);
  engineUnload(&oldEng);
  engineUnload(&newEng);
  if( aCloneTmp[0] ) removeFileIfExists(aCloneTmp);
  if( aCloneTmpDir[0] ) removeDirIfEmpty(aCloneTmpDir);
  return rc;
}

static void printUsage(FILE *fp){
  fprintf(fp,
    "Usage:\n"
    "  doltlite-migrate [options] <old.db> <new.db>\n"
    "  doltlite-migrate [options] --from-remote <url> <new.db>\n"
    "\n"
    "Rebuild a DoltLite database in the current storage format.\n"
    "\n"
    "Options:\n"
    "  --old-lib <path>           Shared library for the source format (default: auto)\n"
    "  --new-lib <path>           Shared library for the target format (default: auto)\n"
    "  --from-remote <url>        Clone from an old-format remote and migrate all branches\n"
    "  --from-format <N>          Source format version for --from-remote (default: 12)\n"
    "  --include-remote-branches  Materialize remote-tracking branches as local branches\n"
    "  --drop-remotes             Do not copy old-format remotes into <new.db>\n"
    "  --remote-url <url>         Set origin in <new.db> to <url>\n"
    "  --push <url>               Set origin to <url> and push all branches and tags\n"
    "  --verify <none|tips|all>   Verify schema and rows (default: tips)\n"
    "  --commit-map <path>        Commit map TSV path (default: <new.db>.commit-map.tsv)\n"
    "  --force-same-format        Allow migrating when source and target formats match\n"
    "  -q, --quiet                Suppress progress output\n"
    "  -h, --help                 Show this help\n");
}

int main(int argc, char **argv){
  MigrateOpts opt;
  static char aExeDir[4096];
  const char *aPos[2];
  int nPos = 0;
  int i;

  memset(&opt, 0, sizeof(opt));
  opt.verify = VERIFY_TIPS;

  for(i = 1; i < argc; i++){
    const char *a = argv[i];
    if( strcmp(a, "-h") == 0 || strcmp(a, "--help") == 0 ){
      printUsage(stdout);
      return 0;
    }else if( strcmp(a, "-q") == 0 || strcmp(a, "--quiet") == 0 ){
      opt.quiet = 1;
    }else if( strcmp(a, "--include-remote-branches") == 0 ){
      opt.includeRemoteBranches = 1;
    }else if( strcmp(a, "--drop-remotes") == 0 ){
      opt.dropRemotes = 1;
    }else if( strcmp(a, "--force-same-format") == 0 ){
      opt.forceSameFormat = 1;
    }else if( strcmp(a, "--old-lib") == 0 && i + 1 < argc ){
      opt.zOldLib = argv[++i];
    }else if( strcmp(a, "--new-lib") == 0 && i + 1 < argc ){
      opt.zNewLib = argv[++i];
    }else if( strcmp(a, "--from-remote") == 0 && i + 1 < argc ){
      opt.zFromRemote = argv[++i];
      opt.includeRemoteBranches = 1;
      opt.dropRemotes = 1;
    }else if( strcmp(a, "--from-format") == 0 && i + 1 < argc ){
      opt.fromFormat = atoi(argv[++i]);
    }else if( strcmp(a, "--remote-url") == 0 && i + 1 < argc ){
      opt.zRemoteUrl = argv[++i];
    }else if( strcmp(a, "--push") == 0 && i + 1 < argc ){
      opt.zPushUrl = argv[++i];
    }else if( strcmp(a, "--commit-map") == 0 && i + 1 < argc ){
      opt.zCommitMap = argv[++i];
    }else if( strcmp(a, "--verify") == 0 && i + 1 < argc ){
      const char *v = argv[++i];
      if( strcmp(v, "none") == 0 ) opt.verify = VERIFY_NONE;
      else if( strcmp(v, "tips") == 0 ) opt.verify = VERIFY_TIPS;
      else if( strcmp(v, "all") == 0 ) opt.verify = VERIFY_ALL;
      else{
        fprintf(stderr, "error: invalid --verify mode '%s' (expected none, tips, or all)\n", v);
        return 2;
      }
    }else if( a[0] == '-' ){
      fprintf(stderr, "error: unknown or incomplete option '%s'\n", a);
      printUsage(stderr);
      return 2;
    }else{
      if( nPos >= 2 ){
        fprintf(stderr, "error: unexpected positional argument '%s'\n", a);
        printUsage(stderr);
        return 2;
      }
      aPos[nPos++] = a;
    }
  }

  if( opt.zFromRemote ){
    if( nPos != 1 ){
      fprintf(stderr, "error: --from-remote expects exactly one positional argument: <new.db>\n");
      printUsage(stderr);
      return 2;
    }
    opt.zNewPath = aPos[0];
  }else{
    if( nPos != 2 ){
      fprintf(stderr, "error: expected <old.db> <new.db>\n");
      printUsage(stderr);
      return 2;
    }
    opt.zOldPath = aPos[0];
    opt.zNewPath = aPos[1];
  }

  getExecutableDir(argv[0], aExeDir, sizeof(aExeDir));
  if( runMigration(&opt, aExeDir) != 0 ){
    fprintf(stderr, "error: %s\n", gErrBuf[0] ? gErrBuf : "migration failed");
    return 1;
  }
  return 0;
}
