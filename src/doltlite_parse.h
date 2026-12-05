#ifndef DOLTLITE_PARSE_H
#define DOLTLITE_PARSE_H

#include <stddef.h>
#include <stdint.h>

#define DOLTLITE_DECIMAL_OK       0
#define DOLTLITE_DECIMAL_INVALID  1
#define DOLTLITE_DECIMAL_RANGE    2

/* Unsigned decimal in [zBegin,zEnd). RANGE if value > mxValue, before overflow. */
static int doltliteParseDecimal(
  const char *zBegin,
  const char *zEnd,
  uint64_t mxValue,
  uint64_t *pValue
){
  const char *z = zBegin;
  uint64_t value = 0;

  if( !z || !zEnd || z>=zEnd || !pValue ){
    return DOLTLITE_DECIMAL_INVALID;
  }
  while( z<zEnd ){
    unsigned int digit;
    if( *z<'0' || *z>'9' ) return DOLTLITE_DECIMAL_INVALID;
    digit = (unsigned int)(*z - '0');
    if( digit>mxValue || value>(mxValue-digit)/10 ){
      return DOLTLITE_DECIMAL_RANGE;
    }
    value = value*10 + digit;
    z++;
  }
  *pValue = value;
  return DOLTLITE_DECIMAL_OK;
}

typedef struct DoltliteHttpUrl DoltliteHttpUrl;
struct DoltliteHttpUrl {
  int useTls;
  int bracketed;
  int hasPort;
  int port;
  const char *zHost;
  size_t nHost;
  const char *zPath;
  size_t nPath;
};

static inline int doltliteValidUrlComponent(
  const char *z,
  size_t n,
  int bAllowAtAndBrackets
){
  size_t i;
  for(i=0; i<n; i++){
    unsigned char c = (unsigned char)z[i];
    if( c <= 0x20 || c == 0x7f || c == '?' || c == '#'
     || c == '"' || c == '\\'
     || (!bAllowAtAndBrackets && (c == '@' || c == '[' || c == ']')) ){
      return 0;
    }
  }
  return 1;
}

static inline int doltliteAsciiPrefixNoCase(const char *z, const char *zPfx){
  while( *zPfx ){
    unsigned char a = (unsigned char)*z++;
    unsigned char b = (unsigned char)*zPfx++;
    if( a>='A' && a<='Z' ) a = (unsigned char)(a + ('a' - 'A'));
    if( a!=b ) return 0;
  }
  return 1;
}

static inline int doltliteHttpHeaderNameEquals(
  const void *pName,
  int nName,
  const char *zExpected
){
  const unsigned char *z = (const unsigned char*)pName;
  int i;
  if( nName<0 || !z || !zExpected ) return 0;
  for(i=0; i<nName; i++){
    unsigned char a = z[i];
    unsigned char b = (unsigned char)zExpected[i];
    if( b==0 ) return 0;
    if( a>='A' && a<='Z' ) a = (unsigned char)(a + ('a' - 'A'));
    if( b>='A' && b<='Z' ) b = (unsigned char)(b + ('a' - 'A'));
    if( a!=b ) return 0;
  }
  return zExpected[nName]==0;
}

/* Return byte offset just past the first "\r\n\r\n" in pBuf[0..nBuf-1],
** or 0 if not found. */
static inline int doltliteHttpFindHeaderEnd(const void *pBuf, int nBuf){
  const unsigned char *z = (const unsigned char*)pBuf;
  int i;
  for(i=0; i+3<nBuf; i++){
    if( z[i]=='\r' && z[i+1]=='\n'
     && z[i+2]=='\r' && z[i+3]=='\n' ){
      return i + 4;
    }
  }
  return 0;
}

/* Parse an http:// or https:// URL into non-owning slices. Trailing slashes
** are trimmed from zPath/nPath; nPath may be 0. Returns 1 on success, 0 on
** invalid or non-HTTP(S) URLs. */
static inline int doltliteParseHttpUrl(
  const char *zUrl,
  DoltliteHttpUrl *pOut
){
  const char *c;
  const char *zHostStart;
  size_t nHost;
  int useTls;
  int port;
  int hasPort = 0;
  int bracketed = 0;
  const char *zPath = 0;
  size_t nPath = 0;

  if( !zUrl || !pOut ) return 0;
  if( doltliteAsciiPrefixNoCase(zUrl, "https://") ){
    useTls = 1;
    port = 443;
    c = zUrl + 8;
  }else if( doltliteAsciiPrefixNoCase(zUrl, "http://") ){
    useTls = 0;
    port = 80;
    c = zUrl + 7;
  }else{
    return 0;
  }

  zHostStart = c;
  if( *c == '[' ){
    bracketed = 1;
    zHostStart = c + 1;
    c = zHostStart;
    while( *c && *c != ']' && *c != '[' && *c != '/' ) c++;
    if( *c != ']' ) return 0;
    nHost = (size_t)(c - zHostStart);
    c++;
    if( *c && *c != ':' && *c != '/' ) return 0;
  }else{
    while( *c && *c != ':' && *c != '/' ) c++;
    nHost = (size_t)(c - zHostStart);
  }
  if( nHost==0 || !doltliteValidUrlComponent(zHostStart, nHost, 0) ){
    return 0;
  }

  if( *c == ':' ){
    const char *zPortStart = c + 1;
    uint64_t value = 0;
    c = zPortStart;
    while( *c && *c != '/' ) c++;
    if( doltliteParseDecimal(zPortStart, c, 65535, &value)
        != DOLTLITE_DECIMAL_OK
     || value==0 ){
      return 0;
    }
    port = (int)value;
    hasPort = 1;
  }

  if( *c == '/' ){
    zPath = c;
    while( zPath[nPath] ) nPath++;
    if( !doltliteValidUrlComponent(zPath, nPath, 1) ) return 0;
    while( nPath>0 && zPath[nPath-1]=='/' ) nPath--;
  }else if( *c != '\0' ){
    return 0;
  }

  pOut->useTls = useTls;
  pOut->bracketed = bracketed;
  pOut->hasPort = hasPort;
  pOut->port = port;
  pOut->zHost = zHostStart;
  pOut->nHost = nHost;
  pOut->zPath = zPath ? zPath : c;
  pOut->nPath = nPath;
  return 1;
}

#endif
