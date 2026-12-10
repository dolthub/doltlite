
#ifndef DOLTLITE_IGNORE_H
#define DOLTLITE_IGNORE_H

typedef struct sqlite3 sqlite3;
typedef struct sqlite3_context sqlite3_context;
typedef struct sqlite3_vtab sqlite3_vtab;
typedef struct ProllyHash ProllyHash;

int doltliteCheckIgnore(sqlite3 *db, const char *zTable,
                        int *pIgnored, char **pzErr);
int doltliteVtabSkipIgnored(sqlite3 *db, sqlite3_vtab *pVtab,
                            const char *zName, int *pSkip);

typedef struct DoltliteIgnoreSet DoltliteIgnoreSet;
void doltliteIgnoreSetFree(DoltliteIgnoreSet*);
int doltliteCheckIgnoreAt(
  sqlite3 *db,
  const char *zName,
  int *pIgnored,
  const ProllyHash *pCatalog,
  DoltliteIgnoreSet **ppSet,
  char **pzErr
);
int doltliteCheckIgnoreContextAt(
  sqlite3 *db,
  sqlite3_context *context,
  const char *zName,
  int *pIgnored,
  const ProllyHash *pCatalog,
  DoltliteIgnoreSet **ppSet
);
int doltliteIgnoreRegister(sqlite3 *db);

#endif
