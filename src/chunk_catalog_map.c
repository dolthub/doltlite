#ifdef DOLTLITE_PROLLY

#include "chunk_store_int.h"
#include "chunk_recmap.h"
#include "prolly_addrmap.h"
#include <string.h>

/* A catalog is stored as an address map with one entry per table or index:
**
**   'e' name 0 number [nth]  table root | position, number, flags, the rest
**   'h'                      | 0, the catalog's header
**
** so a write to one table stores the nodes on the path to its entry, and gc
** and push find every table root in the entries' addresses. The rest of the
** engine reads and writes a catalog as one record; this file says how that
** record's entries become the map's. `number` is the table number, which
** keeps two entries apart when neither has a name. A schema poke can leave
** neighbours with the same name and number; all but the first carry `nth`,
** so the record still comes back whole and the schema parser is the one to
** reject it. */
#define CM_ENTRY  'e'
#define CM_HEADER 'h'
#define CM_ENTRY_HEAD (CAT_ENTRY_ITABLE_SIZE + CAT_ENTRY_FLAGS_SIZE)

static int cmParse(const u8 *p, int n, RecMapEnt **paEnt, int *pnEnt){
  const u8 *pEntries = 0, *q, *pEnd = p + n;
  CatalogRawEntry prev;
  RecMapEnt *a;
  int nTables = 0, i;

  *paEnt = 0;
  *pnEnt = 0;
  if( !p || !catalogParseHeader(p, n, &nTables, &pEntries) ){
    return SQLITE_CORRUPT;
  }
  if( nTables>(int)((pEnd-pEntries)/CAT_ENTRY_FIXED_SIZE) ){
    return SQLITE_CORRUPT;
  }
  a = sqlite3_malloc64(((sqlite3_uint64)nTables+1)*sizeof(RecMapEnt));
  if( !a ) return SQLITE_NOMEM;
  a[0].group = 0;
  a[0].idx = 0;
  a[0].nth = 0;
  a[0].off = 0;
  a[0].end = (int)(pEntries - p);
  q = pEntries;
  for(i=0; i<nTables; i++){
    CatalogRawEntry e;
    const u8 *pStart = q;
    if( !catalogReadEntry(&q, pEnd, &e) ) break;
    a[i+1].group = 1;
    a[i+1].idx = (u32)i;
    a[i+1].nth = 0;
    if( i>0 && e.iTable==prev.iTable && e.nName==prev.nName
     && (e.nName<=0 || memcmp(e.pName, prev.pName, (size_t)e.nName)==0) ){
      a[i+1].nth = a[i].nth + 1;
    }
    prev = e;
    a[i+1].off = (int)(pStart - p);
    a[i+1].end = (int)(q - p);
  }
  if( i!=nTables || q!=pEnd ){
    sqlite3_free(a);
    return SQLITE_CORRUPT;
  }
  *paEnt = a;
  *pnEnt = nTables + 1;
  return SQLITE_OK;
}

static int cmKeyValue(
  const u8 *p, const RecMapEnt *pEnt,
  u8 **ppKey, int *pnKey,
  u8 **ppVal, int *pnVal
){
  const u8 *pItem = p + pEnt->off;
  int nItem = pEnt->end - pEnt->off;
  ProllyHash root;
  u8 *pKey, *pPayload;
  int nKey, nPayload, nAddr = 0, rc;

  *ppKey = 0;
  if( ppVal ) *ppVal = 0;
  if( pEnt->group==0 ){
    pKey = sqlite3_malloc(1);
    if( !pKey ) return SQLITE_NOMEM;
    pKey[0] = CM_HEADER;
    nKey = 1;
    nPayload = 4 + nItem;
  }else{
    CatalogRawEntry e;
    const u8 *q = pItem;
    if( !catalogReadEntry(&q, pItem+nItem, &e) ) return SQLITE_CORRUPT;
    if( e.nName>0 && memchr(e.pName, 0, (size_t)e.nName) ) return SQLITE_CORRUPT;
    nKey = 1 + e.nName + 1 + 4 + (pEnt->nth ? 4 : 0);
    pKey = sqlite3_malloc64((sqlite3_uint64)nKey);
    if( !pKey ) return SQLITE_NOMEM;
    pKey[0] = CM_ENTRY;
    if( e.nName>0 ) memcpy(pKey+1, e.pName, (size_t)e.nName);
    pKey[1+e.nName] = 0;
    pKey[2+e.nName] = (u8)(e.iTable>>24);
    pKey[3+e.nName] = (u8)(e.iTable>>16);
    pKey[4+e.nName] = (u8)(e.iTable>>8);
    pKey[5+e.nName] = (u8)e.iTable;
    if( pEnt->nth ){
      pKey[6+e.nName] = (u8)(pEnt->nth>>24);
      pKey[7+e.nName] = (u8)(pEnt->nth>>16);
      pKey[8+e.nName] = (u8)(pEnt->nth>>8);
      pKey[9+e.nName] = (u8)pEnt->nth;
    }
    memcpy(root.data, e.pRoot, PROLLY_HASH_SIZE);
    nAddr = 1;
    nPayload = 4 + nItem - PROLLY_HASH_SIZE;
  }
  *ppKey = pKey;
  *pnKey = nKey;
  if( !ppVal ) return SQLITE_OK;
  pPayload = sqlite3_malloc64((sqlite3_uint64)nPayload);
  if( !pPayload ){
    sqlite3_free(pKey);
    *ppKey = 0;
    return SQLITE_NOMEM;
  }
  pPayload[0] = (u8)pEnt->idx;
  pPayload[1] = (u8)(pEnt->idx>>8);
  pPayload[2] = (u8)(pEnt->idx>>16);
  pPayload[3] = (u8)(pEnt->idx>>24);
  if( nAddr ){
    memcpy(pPayload+4, pItem, CM_ENTRY_HEAD);
    memcpy(pPayload+4+CM_ENTRY_HEAD, pItem+CM_ENTRY_HEAD+PROLLY_HASH_SIZE,
           (size_t)(nItem-CM_ENTRY_HEAD-PROLLY_HASH_SIZE));
  }else{
    memcpy(pPayload+4, pItem, (size_t)nItem);
  }
  rc = prollyAddrMapEncode(&root, nAddr, pPayload, nPayload, ppVal, pnVal);
  sqlite3_free(pPayload);
  if( rc!=SQLITE_OK ){
    sqlite3_free(pKey);
    *ppKey = 0;
  }
  return rc;
}

static int cmGroup(const u8 *pKey, int nKey){
  if( nKey==1 && pKey[0]==CM_HEADER ) return 0;
  if( nKey>=6 && pKey[0]==CM_ENTRY ) return 1;
  return -1;
}

static int cmEmit(const RecMapLoad *p, u8 *pOut, i64 *pnOut){
  u8 *q = pOut;
  i64 n = 0;
  int g, i;
  if( p->nItem[0]!=1 ) return SQLITE_CORRUPT;
  for(g=0; g<2; g++){
    for(i=0; i<p->nItem[g]; i++){
      const RecMapItem *it = &p->aItem[g][i];
      const u8 *pAddr, *pPay;
      int nAddr, nPay;
      int rc = prollyAddrMapDecode(p->pBuf+it->iVal, it->nVal, &pAddr, &nAddr,
                                   &pPay, &nPay);
      if( rc!=SQLITE_OK ) return rc;
      if( g==0 ){
        if( nAddr!=0 || nPay!=4+CAT_HEADER_SIZE_V5 ) return SQLITE_CORRUPT;
        n += nPay-4;
        if( pOut ){
          int nTables = 0;
          const u8 *pEntries;
          memcpy(q, pPay+4, (size_t)(nPay-4));
          if( !catalogParseHeader(q, nPay-4, &nTables, &pEntries)
           || nTables!=p->nItem[1] ){
            return SQLITE_CORRUPT;
          }
          q += nPay-4;
        }
      }else{
        if( nAddr!=1 || nPay<4+CM_ENTRY_HEAD ) return SQLITE_CORRUPT;
        n += (nPay-4) + PROLLY_HASH_SIZE;
        if( pOut ){
          memcpy(q, pPay+4, CM_ENTRY_HEAD);
          q += CM_ENTRY_HEAD;
          memcpy(q, pAddr, PROLLY_HASH_SIZE);
          q += PROLLY_HASH_SIZE;
          memcpy(q, pPay+4+CM_ENTRY_HEAD, (size_t)(nPay-4-CM_ENTRY_HEAD));
          q += nPay-4-CM_ENTRY_HEAD;
        }
      }
    }
  }
  if( pOut && q!=pOut+n ) return SQLITE_CORRUPT;
  *pnOut = n;
  return SQLITE_OK;
}

static const RecMapCodec cmCodec = {
  2, cmParse, cmKeyValue, cmGroup, cmEmit
};

void chunkStoreCatalogMapCacheFree(ChunkStore *cs){
  csRecMapCacheFree(&cs->pCatalogMapCache);
}

int chunkStorePutCatalog(
  ChunkStore *cs, const u8 *pBlob, int nBlob, ProllyHash *pOut
){
  return csRecMapPut(cs, &cs->pCatalogMapCache, &cmCodec, pBlob, nBlob, pOut);
}

int chunkStoreCatalogCachedAddress(
  ChunkStore *cs, const u8 *pBlob, int nBlob, ProllyHash *pOut
){
  return csRecMapCachedAddress(cs, &cs->pCatalogMapCache, pBlob, nBlob, pOut);
}

int chunkStoreGetCatalog(
  ChunkStore *cs, const ProllyHash *pHash, u8 **ppBlob, int *pnBlob
){
  return csRecMapGet(cs, &cs->pCatalogMapCache, &cmCodec, pHash, ppBlob,
                     pnBlob);
}

#endif
