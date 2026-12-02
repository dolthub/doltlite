
#include "doltlite_creds.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

void sqlite3_free(void*);

static int failures = 0;

static void check(const char *name, int ok) {
  if (ok) {
    printf("  PASS  %s\n", name);
  } else {
    failures++;
    printf("  FAIL  %s\n", name);
  }
}

#define AUD "doltremoteapi.dolthub.com"
#define IAT 1700000000L
#define MID 1700000015L
#define LATE 1700001000L

static char *encodeRaw(const unsigned char *p, size_t n) {
  char *z = doltliteBase64UrlEncode(p, n);
  size_t len;
  if (!z) return NULL;
  len = strlen(z);
  while (len > 0 && z[len - 1] == '=') z[--len] = '\0';
  return z;
}

static int writeRawFile(const char *path, const void *data, size_t len) {
  FILE *f = fopen(path, "wb");
  int ok;
  if (!f) return 0;
  ok = (len == 0 || fwrite(data, 1, len, f) == len);
  if (fclose(f) != 0) ok = 0;
  return ok;
}

static char *tokenFromRawSegments(
  const DoltliteCreds *c,
  const unsigned char *hdr,
  size_t hdrLen,
  const unsigned char *claims,
  size_t claimsLen
) {
  char *h64 = encodeRaw(hdr, hdrLen);
  char *c64 = encodeRaw(claims, claimsLen);
  char *input = NULL, *s64 = NULL, *token = NULL;
  unsigned char sig[DOLTLITE_SIG_LEN];
  size_t n;

  if (!h64 || !c64) goto done;
  n = strlen(h64) + strlen(c64) + 2;
  input = (char *)malloc(n);
  if (!input) goto done;
  snprintf(input, n, "%s.%s", h64, c64);
  doltliteCredsSign(c, (const unsigned char *)input, strlen(input), sig);
  s64 = encodeRaw(sig, sizeof(sig));
  if (!s64) goto done;
  n = strlen(input) + strlen(s64) + 2;
  token = (char *)malloc(n);
  if (token) snprintf(token, n, "%s.%s", input, s64);

done:
  sqlite3_free(h64);
  sqlite3_free(c64);
  free(input);
  sqlite3_free(s64);
  return token;
}

static char *tokenWithClaims(
  const DoltliteCreds *c,
  const char *kid,
  const char *audJson,
  const char *iat,
  const char *nbf,
  const char *exp
) {
  char *header = NULL, *claims = NULL, *h64 = NULL, *c64 = NULL;
  char *input = NULL, *s64 = NULL, *token = NULL;
  unsigned char sig[DOLTLITE_SIG_LEN];
  size_t n;

  n = strlen(kid) + 96;
  header = (char *)malloc(n);
  if (!header) goto done;
  snprintf(header, n,
           "{\"alg\":\"EdDSA\",\"kid\":\"%s\",\"dolt_token_version\":\"2023.01\"}",
           kid);
  n = strlen(kid) * 2 + strlen(audJson) +
      (iat ? strlen(iat) : 0) + (nbf ? strlen(nbf) : 0) +
      (exp ? strlen(exp) : 0) + 192;
  claims = (char *)malloc(n);
  if (!claims) goto done;
  snprintf(claims, n,
           "{\"iss\":\"dolt-client.dolthub.com\","
           "\"sub\":\"doltClientCredentials/%s\",\"aud\":%s%s%s%s%s%s%s}",
           kid, audJson,
           iat ? ",\"iat\":" : "", iat ? iat : "",
           nbf ? ",\"nbf\":" : "", nbf ? nbf : "",
           exp ? ",\"exp\":" : "", exp ? exp : "");
  h64 = encodeRaw((const unsigned char *)header, strlen(header));
  c64 = encodeRaw((const unsigned char *)claims, strlen(claims));
  if (!h64 || !c64) goto done;
  n = strlen(h64) + strlen(c64) + 2;
  input = (char *)malloc(n);
  if (!input) goto done;
  snprintf(input, n, "%s.%s", h64, c64);
  doltliteCredsSign(c, (const unsigned char *)input, strlen(input), sig);
  s64 = encodeRaw(sig, sizeof(sig));
  if (!s64) goto done;
  n = strlen(input) + strlen(s64) + 2;
  token = (char *)malloc(n);
  if (token) snprintf(token, n, "%s.%s", input, s64);

done:
  free(header);
  free(claims);
  sqlite3_free(h64);
  sqlite3_free(c64);
  free(input);
  sqlite3_free(s64);
  return token;
}

static char *tokenWithAudJson(
  const DoltliteCreds *c,
  const char *kid,
  const char *audJson,
  const char *exp
) {
  return tokenWithClaims(c, kid, audJson, "1700000000", NULL, exp);
}

static char *tokenForKid(
  const DoltliteCreds *c,
  const char *kid,
  const char *exp
) {
  return tokenWithAudJson(c, kid, "\"" AUD "\"", exp);
}

static int verifyJwt(const char *jwt, const char *expectedAudience,
                     const char *authKeysDir, long now, char **kidOut) {
  char *hdr;
  int rc;
  if (!jwt) {
    return doltliteCredsVerifyBearer(NULL, expectedAudience, authKeysDir, now,
                                     kidOut);
  }
  hdr = (char *)malloc(strlen(jwt) + 8);
  if (!hdr) return 1;
  sprintf(hdr, "Bearer %s", jwt);
  rc = doltliteCredsVerifyBearer(hdr, expectedAudience, authKeysDir, now,
                                 kidOut);
  free(hdr);
  return rc;
}

int main(int argc, char **argv) {
  const char *authDir = argc > 1 ? argv[1] : ".";
  const char *emptyDir = argc > 2 ? argv[2] : ".";
  const char *outsideDir = argc > 3 ? argv[3] : ".";
  const char *mismatchDir = argc > 4 ? argv[4] : ".";
  const char *disguisedDir = argc > 5 ? argv[5] : ".";
  unsigned char seed[32];
  DoltliteCreds *c = NULL;
  char *jwt = NULL, *kid = NULL, *kidOut = NULL;
  char *bearer = NULL, *tampered = NULL;
  char *invalidExp = NULL, *overflowExp = NULL;
  unsigned char pub[DOLTLITE_PUBKEY_LEN];
  int i;

  for (i = 0; i < 32; i++) seed[i] = (unsigned char)i;
  if (doltliteCredsFromSeed(seed, &c) != 0) {
    printf("  FAIL  creds from seed\n");
    return 1;
  }
  kid = doltliteCredsKid(c);

  if (doltliteCredsSavePublic(c, authDir) != 0) {
    printf("  FAIL  save authorized key\n");
    return 1;
  }
  check("public authorization directory accepted",
        doltliteCredsValidateAuthDir(authDir) == 0);
  {
    char *notePath = (char *)malloc(strlen(authDir) + 10);
    FILE *note;
    sprintf(notePath, "%s/note.txt", authDir);
    note = fopen(notePath, "wb");
    if (note) {
      fputs("operator note\n", note);
      fclose(note);
    }
    check("unrelated authorization-directory file accepted",
          doltliteCredsValidateAuthDir(authDir) == 0);
    free(notePath);
  }

  if (doltliteCredsBearerTokenAt(c, AUD, IAT, &jwt) != 0 || !jwt) {
    printf("  FAIL  build bearer token\n");
    return 1;
  }

  kidOut = NULL;
  check("valid Bearer token accepted",
        verifyJwt(jwt, AUD, authDir, MID, &kidOut) == 0);
  check("kidOut matches", kidOut && kid && strcmp(kidOut, kid) == 0);
  sqlite3_free(kidOut);

  bearer = (char *)malloc(strlen(jwt) + 32);
  sprintf(bearer, "Bearer %s", jwt);
  check("\"Bearer \" prefix accepted",
        doltliteCredsVerifyBearer(bearer, AUD, authDir, MID, NULL) == 0);
  sprintf(bearer, "bearer %s", jwt);
  check("lowercase \"bearer \" prefix accepted",
        doltliteCredsVerifyBearer(bearer, AUD, authDir, MID, NULL) == 0);
  sprintf(bearer, "BEARER %s", jwt);
  check("uppercase \"BEARER \" prefix accepted",
        doltliteCredsVerifyBearer(bearer, AUD, authDir, MID, NULL) == 0);
  sprintf(bearer, "bEaReR\t%s", jwt);
  check("mixed-case \"bEaReR\\t\" prefix accepted",
        doltliteCredsVerifyBearer(bearer, AUD, authDir, MID, NULL) == 0);
  sprintf(bearer, "bearer \t %s", jwt);
  check("multiple ASCII spaces/tabs after Bearer accepted",
        doltliteCredsVerifyBearer(bearer, AUD, authDir, MID, NULL) == 0);
  check("bare JWT without Bearer scheme rejected",
        doltliteCredsVerifyBearer(jwt, AUD, authDir, MID, NULL) != 0);
  sprintf(bearer, "Bearer%s", jwt);
  check("Bearer without whitespace separator rejected",
        doltliteCredsVerifyBearer(bearer, AUD, authDir, MID, NULL) != 0);
  sprintf(bearer, "Basic %s", jwt);
  check("non-Bearer scheme rejected",
        doltliteCredsVerifyBearer(bearer, AUD, authDir, MID, NULL) != 0);
  sprintf(bearer, "Bearer\r\n%s", jwt);
  check("CRLF after Bearer rejected",
        doltliteCredsVerifyBearer(bearer, AUD, authDir, MID, NULL) != 0);
  sprintf(bearer, "Bearer %s extra", jwt);
  check("trailing text after Bearer token rejected",
        doltliteCredsVerifyBearer(bearer, AUD, authDir, MID, NULL) != 0);
  sprintf(bearer, "Bearer %s ", jwt);
  check("trailing space after Bearer token rejected",
        doltliteCredsVerifyBearer(bearer, AUD, authDir, MID, NULL) != 0);
  check("empty Bearer value rejected",
        doltliteCredsVerifyBearer("Bearer ", AUD, authDir, MID, NULL) != 0);
  check("empty auth header rejected",
        doltliteCredsVerifyBearer("", AUD, authDir, MID, NULL) != 0);

  check("null expected-audience rejected",
        verifyJwt(jwt, NULL, authDir, MID, NULL) != 0);
  check("empty expected-audience rejected",
        verifyJwt(jwt, "", authDir, MID, NULL) != 0);

  {
    char *arrayJwt = tokenWithAudJson(c, kid, "[\"" AUD "\"]", "1700000030");
    char *multiJwt = tokenWithAudJson(c, kid, "[\"other\",\"" AUD "\"]",
                                      "1700000030");
    char *wrongArr = tokenWithAudJson(c, kid, "[\"other\"]", "1700000030");
    char *emptyArr = tokenWithAudJson(c, kid, "[]", "1700000030");
    check("Dolt array aud accepted",
          arrayJwt &&
              verifyJwt(arrayJwt, AUD, authDir, MID, NULL) == 0);
    check("aud array containing expected accepted",
          multiJwt &&
              verifyJwt(multiJwt, AUD, authDir, MID, NULL) == 0);
    check("aud array without expected rejected",
          wrongArr &&
              verifyJwt(wrongArr, AUD, authDir, MID, NULL) != 0);
    check("empty aud array rejected",
          emptyArr &&
              verifyJwt(emptyArr, AUD, authDir, MID, NULL) != 0);
    free(arrayJwt);
    free(multiJwt);
    free(wrongArr);
    free(emptyArr);
  }

  check("expired token rejected",
        verifyJwt(jwt, AUD, authDir, LATE, NULL) != 0);

  check("iat at positive clock-skew boundary accepted",
        verifyJwt(jwt, AUD, authDir, IAT - 60, NULL) == 0);
  check("iat beyond positive clock-skew boundary rejected",
        verifyJwt(jwt, AUD, authDir, IAT - 61, NULL) != 0);
  check("token accepted at exp",
        verifyJwt(jwt, AUD, authDir, IAT + 30, NULL) == 0);
  check("token accepted at negative clock-skew boundary",
        verifyJwt(jwt, AUD, authDir, IAT + 90, NULL) == 0);
  check("token rejected beyond negative clock-skew boundary",
        verifyJwt(jwt, AUD, authDir, IAT + 91, NULL) != 0);

  {
    char *missingIat = tokenWithClaims(c, kid, "\"" AUD "\"", NULL, NULL,
                                       "1700000030");
    char *futureNbf = tokenWithClaims(c, kid, "\"" AUD "\"", NULL,
                                      "1700000060", "1700000090");
    char *tooFutureNbf = tokenWithClaims(c, kid, "\"" AUD "\"", NULL,
                                         "1700000061", "1700000090");
    char *invalidIat = tokenWithClaims(c, kid, "\"" AUD "\"",
                                       "1700000000x", NULL, "1700000030");
    char *invalidNbf = tokenWithClaims(c, kid, "\"" AUD "\"", NULL,
                                       "1700000000x", "1700000030");
    char *longTtl = tokenWithClaims(c, kid, "\"" AUD "\"", "1700000000",
                                    NULL, "1700000031");
    char *reversed = tokenWithClaims(c, kid, "\"" AUD "\"", "1700000000",
                                     NULL, "1699999999");
    char *longRemaining = tokenWithClaims(c, kid, "\"" AUD "\"", NULL,
                                          NULL, "1700000091");
    char *nbfAfterExp = tokenWithClaims(c, kid, "\"" AUD "\"", NULL,
                                        "1700000031", "1700000030");
    char *missingExp = tokenWithClaims(c, kid, "\"" AUD "\"",
                                       "1700000000", NULL, NULL);
    check("missing iat accepted for Dolt compatibility",
          missingIat &&
              verifyJwt(missingIat, AUD, authDir, MID, NULL) == 0);
    check("nbf at positive clock-skew boundary accepted",
          futureNbf &&
              verifyJwt(futureNbf, AUD, authDir, IAT, NULL) == 0);
    check("nbf beyond positive clock-skew boundary rejected",
          tooFutureNbf &&
              verifyJwt(tooFutureNbf, AUD, authDir, IAT, NULL) != 0);
    check("malformed iat rejected",
          invalidIat &&
              verifyJwt(invalidIat, AUD, authDir, MID, NULL) != 0);
    check("malformed nbf rejected",
          invalidNbf &&
              verifyJwt(invalidNbf, AUD, authDir, MID, NULL) != 0);
    check("token lifetime above 30 seconds rejected",
          longTtl &&
              verifyJwt(longTtl, AUD, authDir, MID, NULL) != 0);
    check("exp before iat rejected",
          reversed &&
              verifyJwt(reversed, AUD, authDir, MID, NULL) != 0);
    check("missing-iat token above maximum remaining lifetime rejected",
          longRemaining &&
              verifyJwt(longRemaining, AUD, authDir, IAT, NULL) != 0);
    check("nbf after exp rejected",
          nbfAfterExp &&
              verifyJwt(nbfAfterExp, AUD, authDir, IAT, NULL) != 0);
    check("missing exp rejected",
          missingExp &&
              verifyJwt(missingExp, AUD, authDir, MID, NULL) != 0);
    free(missingIat);
    free(futureNbf);
    free(tooFutureNbf);
    free(invalidIat);
    free(invalidNbf);
    free(longTtl);
    free(reversed);
    free(longRemaining);
    free(nbfAfterExp);
    free(missingExp);
  }

  check("wrong audience rejected",
        verifyJwt(jwt, "evil.example.com", authDir, MID, NULL) != 0);
  check("unknown key (empty authorized dir) rejected",
        verifyJwt(jwt, AUD, emptyDir, MID, NULL) != 0);
  check("missing token rejected", doltliteCredsVerifyBearer(NULL, AUD, authDir, MID, NULL) != 0);
  check("malformed token rejected",
        verifyJwt("not-a-jwt", AUD, authDir, MID, NULL) != 0);

  invalidExp = tokenForKid(c, kid, "1700000030x");
  check("signed token with trailing exp text rejected",
        invalidExp &&
        verifyJwt(invalidExp, AUD, authDir, MID, NULL) != 0);
  overflowExp = tokenForKid(c, kid, "999999999999999999999999");
  check("signed token with overflowing exp rejected",
        overflowExp &&
        verifyJwt(overflowExp, AUD, authDir, MID, NULL) != 0);

  tampered = (char *)malloc(strlen(jwt) + 1);
  strcpy(tampered, jwt);
  {
    size_t n = strlen(tampered);
    tampered[n - 1] = (tampered[n - 1] == 'A') ? 'B' : 'A';
  }
  check("tampered signature rejected",
        verifyJwt(tampered, AUD, authDir, MID, NULL) != 0);
  {
    size_t n = strlen(jwt);
    strcpy(tampered, jwt);
    /* Flip a trailing non-canonical padding bit of the 64-byte Ed25519 signature ('Q' -> 'R'). */
    tampered[n - 1] = 'R';
    check("non-canonical trailing signature bits rejected",
          verifyJwt(tampered, AUD, authDir, MID, NULL) != 0);
  }

  {
    char *otherKid = (char *)malloc(strlen(kid) + 1);
    char *from;
    char *to;
    size_t pathLen = strlen(mismatchDir) + strlen(kid) + 7;
    strcpy(otherKid, kid);
    otherKid[0] = otherKid[0] == '0' ? '1' : '0';
    from = (char *)malloc(pathLen);
    to = (char *)malloc(pathLen);
    snprintf(from, pathLen, "%s/%s.jwk", mismatchDir, kid);
    snprintf(to, pathLen, "%s/%s.jwk", mismatchDir, otherKid);
    check("save public key for filename mismatch test",
          doltliteCredsSavePublic(c, mismatchDir) == 0);
    check("rename public key to a different canonical id",
          rename(from, to) == 0);
    check("public key filename must match its derived id",
          doltliteCredsLoadPubKey(mismatchDir, otherKid, pub) != 0);
    check("mismatched key id invalidates authorization directory",
          doltliteCredsValidateAuthDir(mismatchDir) != 0);
    free(otherKid);
    free(from);
    free(to);
  }

  {
    char *traversalKid;
    char *traversalJwt;
    size_t n = strlen(kid) + strlen("../outside/") + 1;
    check("save key outside authorized directory",
          doltliteCredsSave(c, outsideDir) == 0);
    check("private credential rejected as an authorization key",
          doltliteCredsLoadPubKey(outsideDir, kid, pub) != 0);
    check("private credential invalidates authorization directory",
          doltliteCredsValidateAuthDir(outsideDir) != 0);
    traversalKid = (char *)malloc(n);
    snprintf(traversalKid, n, "../outside/%s", kid);
    traversalJwt = tokenForKid(c, traversalKid, "1700000030");
    check("signed token cannot traverse auth-key directory",
          traversalJwt &&
              verifyJwt(traversalJwt, AUD, authDir, MID, NULL) != 0);
    free(traversalKid);
    free(traversalJwt);
  }

  {
    char *from;
    char *to;
    size_t pathLen = strlen(disguisedDir) + strlen(kid) + 7;
    from = (char *)malloc(pathLen);
    to = (char *)malloc(strlen(disguisedDir) + 14);
    snprintf(from, pathLen, "%s/%s.jwk", disguisedDir, kid);
    sprintf(to, "%s/private.json", disguisedDir);
    check("save private credential for disguised-file test",
          doltliteCredsSave(c, disguisedDir) == 0);
    check("rename private credential outside JWK convention",
          rename(from, to) == 0);
    check("disguised private credential invalidates authorization directory",
          doltliteCredsValidateAuthDir(disguisedDir) != 0);
    remove(to);
    free(from);
    free(to);
  }

  /* #6163: embedded NUL and JWK Set private-key guards */
  {
    char *pubJwk = doltliteCredsToPublicJwk(c);
    char *jwkPath = (char *)malloc(strlen(disguisedDir) + strlen(kid) + 8);
    char *extraPath = (char *)malloc(strlen(disguisedDir) + 32);
    if (pubJwk && jwkPath && extraPath) {
      size_t pubLen = strlen(pubJwk);
      const char *tailD = ",\"d\":\"AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8=\"}";
      size_t tailDLen = strlen(tailD);
      unsigned char *nulBuf = (unsigned char *)malloc(pubLen + 1 + tailDLen);

      snprintf(jwkPath, strlen(disguisedDir) + strlen(kid) + 8,
               "%s/%s.jwk", disguisedDir, kid);
      snprintf(extraPath, strlen(disguisedDir) + 32,
               "%s/check.json", disguisedDir);

      if (nulBuf) {
        /* 1. Embedded NUL before "d" in <kid>.jwk */
        memcpy(nulBuf, pubJwk, pubLen);
        nulBuf[pubLen] = '\0';
        memcpy(nulBuf + pubLen + 1, tailD, tailDLen);
        check("write pubkey JWK with embedded NUL before d",
              writeRawFile(jwkPath, nulBuf, pubLen + 1 + tailDLen));
        check("loadPubKey rejects embedded-NUL JWK with trailing d",
              doltliteCredsLoadPubKey(disguisedDir, kid, pub) != 0);
        check("validateAuthDir rejects embedded-NUL <kid>.jwk",
              doltliteCredsValidateAuthDir(disguisedDir) != 0);

        /* 2. Embedded NUL without "d" in <kid>.jwk */
        check("write pubkey JWK with trailing NUL byte",
              writeRawFile(jwkPath, nulBuf, pubLen + 1));
        check("loadPubKey rejects pubkey JWK with trailing NUL byte",
              doltliteCredsLoadPubKey(disguisedDir, kid, pub) != 0);
        check("validateAuthDir rejects pubkey JWK with trailing NUL byte",
              doltliteCredsValidateAuthDir(disguisedDir) != 0);

        /* 3. Hybrid <kid>.jwk with nested keys[].d */
        {
          char nested[512];
          /* Strip trailing '}' from pubJwk and append nested keys with "d". */
          snprintf(nested, sizeof(nested),
                   "%.*s,\"keys\":[{\"d\":\"AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8=\"}]}",
                   (int)(pubLen - 1), pubJwk);
          check("write pubkey JWK with nested keys[].d",
                writeRawFile(jwkPath, nested, strlen(nested)));
          check("loadPubKey rejects nested keys[].d",
                doltliteCredsLoadPubKey(disguisedDir, kid, pub) != 0);
          check("validateAuthDir rejects <kid>.jwk with nested keys[].d",
                doltliteCredsValidateAuthDir(disguisedDir) != 0);
        }

        /* Replace <kid>.jwk with a clean public key for non-.jwk auth-dir tests. */
        remove(jwkPath);
        check("save clean public key into disguisedDir",
              doltliteCredsSavePublic(c, disguisedDir) == 0);
        check("clean disguisedDir passes validateAuthDir",
              doltliteCredsValidateAuthDir(disguisedDir) == 0);

        /* 4. Embedded NUL before "d" in non-.jwk file */
        check("write non-.jwk file with embedded NUL before d",
              writeRawFile(extraPath, nulBuf, pubLen + 1 + tailDLen));
        check("validateAuthDir rejects non-.jwk file with embedded NUL",
              doltliteCredsValidateAuthDir(disguisedDir) != 0);

        /* 5. Embedded NUL in plain non-.jwk file */
        check("write non-.jwk file with benign embedded NUL",
              writeRawFile(extraPath, "note\0tail", 9));
        check("validateAuthDir fails closed on any embedded NUL in auth dir",
              doltliteCredsValidateAuthDir(disguisedDir) != 0);

        /* 6. JWK Set with private key "d" inside "keys" array */
        {
          const char *jwksFull =
              "{\"keys\":[{\"kty\":\"OKP\",\"crv\":\"Ed25519\","
              "\"x\":\"A6EHv_POEL4dcN0Y50vAmWfk1jCbpQ1fHdyGZBJVMbg=\","
              "\"d\":\"AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8=\"}]}";
          const char *jwksMin = "{\"keys\":[{\"d\":\"secret\"}]}";
          const char *jwksSecond =
              "{\"keys\":[{\"kty\":\"OKP\",\"crv\":\"Ed25519\","
              "\"x\":\"A6EHv_POEL4dcN0Y50vAmWfk1jCbpQ1fHdyGZBJVMbg=\"},"
              "{\"d\":\"secret\"}]}";
          const char *jwksEscaped = "{\"keys\":[{\"\\u0064\":\"secret\"}]}";
          const char *jwksPubOnly =
              "{\"keys\":[{\"kty\":\"OKP\",\"crv\":\"Ed25519\","
              "\"x\":\"A6EHv_POEL4dcN0Y50vAmWfk1jCbpQ1fHdyGZBJVMbg=\"}]}";

          check("write private JWK Set",
                writeRawFile(extraPath, jwksFull, strlen(jwksFull)));
          check("validateAuthDir rejects private JWK Set in auth dir",
                doltliteCredsValidateAuthDir(disguisedDir) != 0);

          check("write minimal private JWK Set",
                writeRawFile(extraPath, jwksMin, strlen(jwksMin)));
          check("validateAuthDir rejects minimal JWK Set with keys[].d",
                doltliteCredsValidateAuthDir(disguisedDir) != 0);

          check("write multi-entry JWK Set with second private key",
                writeRawFile(extraPath, jwksSecond, strlen(jwksSecond)));
          check("validateAuthDir rejects second private key in JWK Set",
                doltliteCredsValidateAuthDir(disguisedDir) != 0);

          check("write JWK Set with unicode-escaped d key",
                writeRawFile(extraPath, jwksEscaped, strlen(jwksEscaped)));
          check("validateAuthDir rejects unicode-escaped d in JWK Set",
                doltliteCredsValidateAuthDir(disguisedDir) != 0);

          check("write public-only JWK Set",
                writeRawFile(extraPath, jwksPubOnly, strlen(jwksPubOnly)));
          check("validateAuthDir accepts public-only JWK Set",
                doltliteCredsValidateAuthDir(disguisedDir) == 0);
        }

        remove(extraPath);
        free(nulBuf);
      }
    }
    sqlite3_free(pubJwk);
    free(jwkPath);
    free(extraPath);
  }

  /* #6163: embedded NUL in decoded JWT header / claims */
  {
    char hdrValid[256], clsValid[512];
    unsigned char hdrNul[300], clsNul[560];
    size_t hdrLen, clsLen;
    char *tokHdrNul, *tokClsNul;

    snprintf(hdrValid, sizeof(hdrValid),
             "{\"alg\":\"EdDSA\",\"kid\":\"%s\",\"dolt_token_version\":\"2023.01\"}",
             kid);
    snprintf(clsValid, sizeof(clsValid),
             "{\"iss\":\"dolt-client.dolthub.com\","
             "\"sub\":\"doltClientCredentials/%s\","
             "\"aud\":[\"" AUD "\"],\"iat\":1700000000,\"exp\":1700000030}",
             kid);
    hdrLen = strlen(hdrValid);
    clsLen = strlen(clsValid);

    memcpy(hdrNul, hdrValid, hdrLen);
    hdrNul[hdrLen] = '\0';
    memcpy(hdrNul + hdrLen + 1, "{\"alg\":\"none\"}", 14);
    tokHdrNul = tokenFromRawSegments(c, hdrNul, hdrLen + 1 + 14,
                                     (const unsigned char *)clsValid, clsLen);
    check("signed JWT with embedded NUL in header rejected",
          tokHdrNul &&
          verifyJwt(tokHdrNul, AUD, authDir, MID, NULL) != 0);
    free(tokHdrNul);

    memcpy(clsNul, clsValid, clsLen);
    clsNul[clsLen] = '\0';
    memcpy(clsNul + clsLen + 1, "{\"admin\":true}", 14);
    tokClsNul = tokenFromRawSegments(c, (const unsigned char *)hdrValid, hdrLen,
                                     clsNul, clsLen + 1 + 14);
    check("signed JWT with embedded NUL in claims rejected",
          tokClsNul &&
          verifyJwt(tokClsNul, AUD, authDir, MID, NULL) != 0);
    free(tokClsNul);
  }

  sqlite3_free(jwt);
  sqlite3_free(kid);
  free(bearer);
  free(tampered);
  free(invalidExp);
  free(overflowExp);
  doltliteCredsFree(c);

  printf("\n%s: %d failure(s)\n", failures ? "FAILED" : "OK", failures);
  return failures ? 1 : 0;
}
