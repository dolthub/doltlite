
#include "doltlite_creds.h"
#include "ed25519.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#ifdef _WIN32
#include <direct.h>
#else
#include <dirent.h>
#include <errno.h>
#include <sys/stat.h>
#include <unistd.h>
#endif

void sqlite3_free(void*);
extern int sqlite3_alloc_stub_fail_after;
extern int sqlite3_alloc_stub_live;
extern void (*sqlite3_alloc_stub_on_alloc)(void *p, int n);
extern void (*sqlite3_alloc_stub_on_free)(const void *p);

static int watch_target_len = -1;
static const void *watch_ptr = NULL;
static int watch_saw_alloc = 0;
static int watch_saw_free = 0;
static int watch_all_zero = 1;

static void watchOnAlloc(void *p, int n) {
  if (n == watch_target_len && watch_ptr == NULL) {
    memset(p, 0xAA, (size_t)n);
    watch_ptr = p;
    watch_saw_alloc = 1;
  }
}

static void watchOnFree(const void *p) {
  if (p && p == watch_ptr) {
    const unsigned char *b = (const unsigned char *)p;
    int i;
    watch_saw_free = 1;
    for (i = 0; i < watch_target_len; i++) {
      if (b[i] != 0) {
        watch_all_zero = 0;
        break;
      }
    }
    watch_ptr = NULL;
  }
}

static void watchArm(int targetLen) {
  watch_target_len = targetLen;
  watch_ptr = NULL;
  watch_saw_alloc = 0;
  watch_saw_free = 0;
  watch_all_zero = 1;
  sqlite3_alloc_stub_on_alloc = watchOnAlloc;
  sqlite3_alloc_stub_on_free = watchOnFree;
}

static void watchDisarm(void) {
  sqlite3_alloc_stub_on_alloc = NULL;
  sqlite3_alloc_stub_on_free = NULL;
  watch_target_len = -1;
  watch_ptr = NULL;
}

static int writeBytes(const char *path, const void *data, size_t len) {
  FILE *f = fopen(path, "wb");
  int ok;
  if (!f) return 0;
  ok = (len == 0 || fwrite(data, 1, len, f) == len);
  if (fclose(f) != 0) ok = 0;
  return ok;
}

static char *dupEnv(const char *name) {
  const char *v = getenv(name);
  char *copy;
  if (!v) return NULL;
  copy = (char *)malloc(strlen(v) + 1);
  if (copy) strcpy(copy, v);
  return copy;
}

static void setEnvVar(const char *name, const char *val) {
#ifdef _WIN32
  _putenv_s(name, val ? val : "");
#else
  if (val) setenv(name, val, 1);
  else unsetenv(name);
#endif
}

static int failures = 0;

static void hexenc(const unsigned char *p, size_t n, char *out) {
  static const char h[] = "0123456789abcdef";
  size_t i;
  for (i = 0; i < n; i++) {
    out[i * 2] = h[p[i] >> 4];
    out[i * 2 + 1] = h[p[i] & 0xf];
  }
  out[n * 2] = '\0';
}

static void check_str(const char *name, const char *got, const char *want) {
  if (got && strcmp(got, want) == 0) {
    printf("  PASS  %s\n", name);
  } else {
    failures++;
    printf("  FAIL  %s\n        want: %s\n        got:  %s\n", name, want,
           got ? got : "(null)");
  }
}

static const char *PUB_HEX =
    "03a107bff3ce10be1d70dd18e74bc09967e4d6309ba50d5f1ddc8664125531b8";
static const char *MSG = "doltlite auth";
static const char *SIG_HEX =
    "c653b359661fd6bb0bae9bb99cfabd0f3ac38324b2c7035e084bf31efd986a07"
    "39f35929ab4b66b624f3bcdb292ccf7fdb5bd01d68c741dcc718aefc33238900";
static const char *KID = "7ku1cgd7ujkcri5u4smmrsrpcp3ejsmgc9t7o3dkdbars";
static const char *PUBB32 =
    "0eggffvjpo8bs7bgrkceeiu0j5ju9lhgjeigqnotri3684il66s0";
static const char *JWK_X = "A6EHv_POEL4dcN0Y50vAmWfk1jCbpQ1fHdyGZBJVMbg=";
static const char *JWK_D = "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8=";

static void seedBytes(unsigned char out[32]) {
  int i;
  for (i = 0; i < 32; i++) out[i] = (unsigned char)i;
}

static void check_bool(const char *name, int cond) {
  if (cond) {
    printf("  PASS  %s\n", name);
  } else {
    failures++;
    printf("  FAIL  %s\n", name);
  }
}

static int fileExists(const char *path) {
  FILE *f = fopen(path, "rb");
  if (!f) return 0;
  fclose(f);
  return 1;
}

static char *decodeSegZ(const char *seg, size_t seglen, size_t *outlen) {
  char *z = (char *)malloc(seglen + 1);
  unsigned char *raw = NULL;
  size_t rawlen = 0;
  char *s = NULL;
  if (!z) return NULL;
  memcpy(z, seg, seglen);
  z[seglen] = '\0';
  if (doltliteBase64UrlDecode(z, &raw, &rawlen) == 0) {
    s = (char *)malloc(rawlen + 1);
    if (s) {
      memcpy(s, raw, rawlen);
      s[rawlen] = '\0';
      if (outlen) *outlen = rawlen;
    }
  }
  free(z);
  sqlite3_free(raw);
  return s;
}

#define AUD "doltremoteapi.dolthub.com"
static const char *GOLDEN_JWT =
    "eyJhbGciOiJFZERTQSIsImtpZCI6IjdrdTFjZ2Q3dWprY3JpNXU0c21tcnNycGNwM2Vqc21n"
    "Yzl0N28zZGtkYmFycyIsImRvbHRfdG9rZW5fdmVyc2lvbiI6IjIwMjMuMDEifQ.eyJpc3Mi"
    "OiJkb2x0LWNsaWVudC5kb2x0aHViLmNvbSIsInN1YiI6ImRvbHRDbGllbnRDcmVkZW50aWFs"
    "cy83a3UxY2dkN3Vqa2NyaTV1NHNtbXJzcnBjcDNlanNtZ2M5dDdvM2RrZGJhcnMiLCJhdWQi"
    "OlsiZG9sdHJlbW90ZWFwaS5kb2x0aHViLmNvbSJdLCJpYXQiOjE3MDAwMDAwMDAsImV4cCI6"
    "MTcwMDAwMDAzMH0.BEmqWAF_yBLZu2GnOmri7caHyu2smBeyGrCH40GO8otnbV1-xokfy1l2"
    "jF5x2nVGino6X2_EhYBFtERt5CjGDQ";
static const char *EXP_HEADER =
    "{\"alg\":\"EdDSA\",\"kid\":\"7ku1cgd7ujkcri5u4smmrsrpcp3ejsmgc9t7o3dkdbars\","
    "\"dolt_token_version\":\"2023.01\"}";
static const char *EXP_CLAIMS =
    "{\"iss\":\"dolt-client.dolthub.com\","
    "\"sub\":\"doltClientCredentials/7ku1cgd7ujkcri5u4smmrsrpcp3ejsmgc9t7o3dkdbars\","
    "\"aud\":[\"doltremoteapi.dolthub.com\"],\"iat\":1700000000,\"exp\":1700000030}";

/* The seed and public key as the shipped JWK export publishes them. */
static int jwkBytes(const DoltliteCreds *c, const char *zField,
                    unsigned char out[32]) {
  char *json = doltliteCredsToJwk(c);
  char key[8];
  const char *p, *e;
  unsigned char *dec = NULL;
  size_t n = 0;
  int ok = 0;
  snprintf(key, sizeof(key), "\"%s\":\"", zField);
  if (json && (p = strstr(json, key)) != NULL) {
    char *val;
    p += strlen(key);
    e = strchr(p, '"');
    if (e && (val = (char *)malloc((size_t)(e - p) + 1)) != NULL) {
      memcpy(val, p, (size_t)(e - p));
      val[e - p] = 0;
      if (doltliteBase64UrlDecode(val, &dec, &n) == 0 && n == 32) {
        memcpy(out, dec, 32);
        ok = 1;
      }
      free(val);
    }
  }
  sqlite3_free(dec);
  sqlite3_free(json);
  return ok;
}

int main(int argc, char **argv) {
  char hexbuf[256];
  unsigned char seed[32];
  unsigned char pub[32], jwkSeed[32];
  DoltliteCreds *c = NULL, *c2 = NULL;

  {
    unsigned char d[DOLTLITE_KID_RAW_LEN];
    doltliteSha512_224((const unsigned char *)"", 0, d);
    hexenc(d, sizeof(d), hexbuf);
    check_str("sha512_224(\"\")", hexbuf,
              "6ed0dd02806fa89e25de060c19d3ac86cabb87d6a0ddd05c333b84f4");
    doltliteSha512_224((const unsigned char *)"abc", 3, d);
    hexenc(d, sizeof(d), hexbuf);
    check_str("sha512_224(\"abc\")", hexbuf,
              "4634270f707b6a54daae7530460842e20e37ed265ceee9a43e8924aa");
  }

  seedBytes(seed);
  if (doltliteCredsFromSeed(seed, &c) != 0) {
    printf("  FAIL  doltliteCredsFromSeed\n");
    return 1;
  }
  check_bool("JWK exports the public key", jwkBytes(c, "x", pub));
  check_bool("JWK exports the seed it was built from",
             jwkBytes(c, "d", jwkSeed) && memcmp(jwkSeed, seed, 32) == 0);
  hexenc(pub, 32, hexbuf);
  check_str("pubkey from seed", hexbuf, PUB_HEX);

  {
    char *kid = doltliteCredsKid(c);
    char *pubb32 = doltliteCredsPubKeyB32(c);
    check_str("kid = base32(sha512_224(pub))", kid, KID);
    check_str("pubkey base32 (approval URL fragment)", pubb32, PUBB32);
    sqlite3_free(kid);
    sqlite3_free(pubb32);
  }

  {
    unsigned char sig[DOLTLITE_SIG_LEN];
    doltliteCredsSign(c, (const unsigned char *)MSG, strlen(MSG), sig);
    hexenc(sig, sizeof(sig), hexbuf);
    check_str("ed25519 sign(\"doltlite auth\")", hexbuf, SIG_HEX);
    if (ed25519_verify(sig, (const unsigned char *)MSG, strlen(MSG),
                       pub) == 1) {
      printf("  PASS  ed25519 verify\n");
    } else {
      failures++;
      printf("  FAIL  ed25519 verify\n");
    }
  }

  {
    char *x = doltliteBase64UrlEncode(pub, 32);
    char *d = doltliteBase64UrlEncode(jwkSeed, 32);
    check_str("base64url(pub) == JWK x", x, JWK_X);
    check_str("base64url(seed) == JWK d", d, JWK_D);
    {
      unsigned char *dec = NULL;
      size_t dlen = 0;
      if (doltliteBase64UrlDecode(x, &dec, &dlen) == 0 && dlen == 32 &&
          memcmp(dec, pub, 32) == 0) {
        printf("  PASS  base64url decode round-trip\n");
      } else {
        failures++;
        printf("  FAIL  base64url decode round-trip\n");
      }
      sqlite3_free(dec);
    }
    sqlite3_free(x);
    sqlite3_free(d);
  }

  {
    static const struct {
      const char *in;
      const unsigned char want[3];
      size_t wantLen;
    } validCases[] = {
      { "",     { 0, 0, 0 }, 0 },
      { "AQ",   { 1, 0, 0 }, 1 },
      { "AQ==", { 1, 0, 0 }, 1 },
      { "AQI",  { 1, 2, 0 }, 2 },
      { "AQI=", { 1, 2, 0 }, 2 },
      { "AQID", { 1, 2, 3 }, 3 }
    };
    static const char *invalidCases[] = {
      "AAAA=invalid!!!",
      "AAAA=invalid!!!!",
      "AQ=invalid",
      "AQ=x",
      "AQ==extra",
      "AQ==extr",
      "AQ=",
      "AQI==",
      "=AAA",
      "A===",
      "====",
      "AAAA=",
      "AAAA====",
      "=",
      "==",
      "===",
      "AB",
      "AB==",
      "AR",
      "AQJ",
      "AQJ=",
      "AQK",
      "AQL"
    };
    size_t k;
    for (k = 0; k < sizeof(validCases) / sizeof(validCases[0]); k++) {
      unsigned char *dec = NULL;
      size_t dlen = 99;
      int rc = doltliteBase64UrlDecode(validCases[k].in, &dec, &dlen);
      char label[64];
      snprintf(label, sizeof(label), "base64url decode valid \"%s\"",
               validCases[k].in);
      check_bool(label,
                 rc == 0 && dlen == validCases[k].wantLen &&
                 (dlen == 0 || memcmp(dec, validCases[k].want, dlen) == 0));
      sqlite3_free(dec);
    }
    for (k = 0; k < sizeof(invalidCases) / sizeof(invalidCases[0]); k++) {
      unsigned char *dec = NULL;
      size_t dlen = 0;
      int rc = doltliteBase64UrlDecode(invalidCases[k], &dec, &dlen);
      char label[64];
      snprintf(label, sizeof(label), "base64url decode rejects \"%s\"",
               invalidCases[k]);
      check_bool(label, rc != 0 && dec == NULL);
      sqlite3_free(dec);
    }
  }

  {
    char *json = doltliteCredsToJwk(c);
    if (!json || doltliteCredsFromJwk(json, &c2) != 0) {
      failures++;
      printf("  FAIL  JWK round-trip (parse)\n");
    } else {
      char *k1 = doltliteCredsKid(c);
      char *k2 = doltliteCredsKid(c2);
      unsigned char seed2[32];
      if (k1 && k2 && strcmp(k1, k2) == 0 &&
          jwkBytes(c2, "d", seed2) && memcmp(jwkSeed, seed2, 32) == 0) {
        printf("  PASS  JWK round-trip\n");
      } else {
        failures++;
        printf("  FAIL  JWK round-trip (mismatch)\n");
      }
      sqlite3_free(k1);
      sqlite3_free(k2);
    }
    sqlite3_free(json);
  }

  {
    unsigned char privateKey[64];
    char json[512];
    char *x, *d, *kid;
    DoltliteCreds *imported = NULL;
    memcpy(privateKey, jwkSeed, 32);
    memcpy(privateKey+32, pub, 32);
    x = doltliteBase64UrlEncode(privateKey, 64);
    d = doltliteBase64UrlEncode(pub, 32);
    check_bool("allocate Dolt JWK", x && d);
    if (x && d) {
      snprintf(json, sizeof(json),
          "{\"kty\":\"OKP\",\"crv\":\"Ed25519\",\"d\":\"%s\",\"x\":\"%s\"}", d, x);
      check_bool("Dolt private JWK imports", doltliteCredsFromJwk(json, &imported)==0);
      kid = imported ? doltliteCredsKid(imported) : NULL;
      check_str("Dolt import preserves credential identity", kid, KID);
      sqlite3_free(kid);
      doltliteCredsFree(imported);
      imported = NULL;
    }
    sqlite3_free(x);
    privateKey[63] ^= 1;
    x = doltliteBase64UrlEncode(privateKey, 64);
    if (x && d) {
      snprintf(json, sizeof(json),
          "{\"kty\":\"OKP\",\"crv\":\"Ed25519\",\"d\":\"%s\",\"x\":\"%s\"}", d, x);
      check_bool("Dolt mismatched private key rejected",
                 doltliteCredsFromJwk(json, &imported)!=0);
      doltliteCredsFree(imported);
      imported = NULL;
    }
    snprintf(json, sizeof(json),
        "{\"kty\":\"OKP\",\"crv\":\"Ed25519\",\"d\":\"%s\",\"x\":\"%s\"}", JWK_D, JWK_D);
    check_bool("mismatched standard JWK rejected", doltliteCredsFromJwk(json, &imported)!=0);
    doltliteCredsFree(imported);
    sqlite3_free(x);
    sqlite3_free(d);
  }

  {
    char *json = doltliteCredsToPublicJwk(c);
    check_str("public JWK omits private seed", json,
              "{\"kty\":\"OKP\",\"crv\":\"Ed25519\","
              "\"x\":\"A6EHv_POEL4dcN0Y50vAmWfk1jCbpQ1fHdyGZBJVMbg=\"}");
    sqlite3_free(json);
  }

  {
    char *jwt = NULL;
    check_bool("null audience rejected at mint",
               doltliteCredsBearerTokenAt(c, NULL, 1700000000L, &jwt) != 0);
    check_bool("empty audience rejected at mint",
               doltliteCredsBearerTokenAt(c, "", 1700000000L, &jwt) != 0);
    {
      static const struct {
        const char *name;
        const char *aud;
      } badAudiences[] = {
        { "audience with quote rejected at mint",
          "example.com\",\"admin\":true,\"x\":\"" },
        { "audience with backslash rejected at mint", "example.com\\foo" },
        { "audience with LF rejected at mint", "example.com\nfoo" },
        { "audience with CR rejected at mint", "example.com\rfoo" },
        { "audience with NUL-adjacent ctrl 0x01 rejected at mint",
          "example.com\x01" "foo" },
        { "audience with DEL 0x7f rejected at mint", "example.com\x7f" "foo" }
      };
      size_t k;
      for (k = 0; k < sizeof(badAudiences) / sizeof(badAudiences[0]); k++) {
        jwt = NULL;
        check_bool(badAudiences[k].name,
                   doltliteCredsBearerTokenAt(c, badAudiences[k].aud,
                                              1700000000L, &jwt) != 0 &&
                   jwt == NULL);
        sqlite3_free(jwt);
        jwt = NULL;
      }
    }
    if (doltliteCredsBearerTokenAt(c, AUD, 1700000000L, &jwt) != 0 || !jwt) {
      failures++;
      printf("  FAIL  bearer token build\n");
    } else {
      const char *d1 = strchr(jwt, '.');
      const char *d2 = d1 ? strchr(d1 + 1, '.') : NULL;
      check_str("bearer JWT (golden)", jwt, GOLDEN_JWT);
      if (!d1 || !d2) {
        failures++;
        printf("  FAIL  JWT has three segments\n");
      } else {
        char *hdr = decodeSegZ(jwt, (size_t)(d1 - jwt), NULL);
        char *cls = decodeSegZ(d1 + 1, (size_t)(d2 - (d1 + 1)), NULL);
        size_t siglen = 0;
        char *sig = decodeSegZ(d2 + 1, strlen(d2 + 1), &siglen);
        check_str("JWT header JSON", hdr, EXP_HEADER);
        check_str("JWT claims JSON", cls, EXP_CLAIMS);
        check_bool("JWT signature length 64", sig != NULL && siglen == 64);
        if (sig && siglen == 64) {

          check_bool("JWT signature verifies over signing input",
                     ed25519_verify((const unsigned char *)sig,
                                    (const unsigned char *)jwt,
                                    (size_t)(d2 - jwt),
                                    pub) == 1);
        }
        {
          size_t s64Len = strlen(d2 + 1);
          char *mutSig = (char *)malloc(s64Len + 1);
          unsigned char *mutDec = NULL;
          size_t mutLen = 0;
          if (mutSig) {
            memcpy(mutSig, d2 + 1, s64Len + 1);
            /* GOLDEN_JWT signature ends in 'Q' (0b010000); 'R' (0b010001) sets a non-zero trailing bit. */
            mutSig[s64Len - 1] = 'R';
            check_bool("mutated Ed25519 JWT signature with non-zero trailing bits rejected",
                       doltliteBase64UrlDecode(mutSig, &mutDec, &mutLen) != 0 &&
                       mutDec == NULL);
            sqlite3_free(mutDec);
            free(mutSig);
          }
        }
        free(hdr);
        free(cls);
        free(sig);
      }
      sqlite3_free(jwt);
    }
  }

  {
    const char *dir = (argc > 1) ? argv[1] : NULL;
    DoltliteCreds *loaded = NULL;
    unsigned char loadedPub[32];
    char *kid = doltliteCredsKid(c);
    if (doltliteCredsSave(c, dir) != 0) {
      failures++;
      printf("  FAIL  creds save\n");
    } else if (doltliteCredsLoad(dir, kid, &loaded) != 0) {
      failures++;
      printf("  FAIL  creds load\n");
    } else if (!jwkBytes(loaded, "x", loadedPub)
               || memcmp(pub, loadedPub, 32) != 0) {
      failures++;
      printf("  FAIL  creds load (pubkey mismatch)\n");
    } else {
      printf("  PASS  creds save/load by kid\n");
    }
    doltliteCredsFree(loaded);
    sqlite3_free(kid);
  }

  {
    const char *dir = (argc > 1) ? argv[1] : NULL;
    char *kid = doltliteCredsKid(c);
    char *jwk = doltliteCredsToJwk(c);
    char *jwkPath = (char *)malloc(strlen(dir) + 1 + strlen(kid) + 5);
    size_t jwkPathLen = strlen(dir) + 1 + strlen(kid) + 5;
    DoltliteCreds *loaded = NULL;
    unsigned char loadedPub[32], loadedSeed[32];
    unsigned char buf[512];
    size_t jwkLen = jwk ? strlen(jwk) : 0;

    snprintf(jwkPath, jwkPathLen, "%s/%s.jwk", dir, kid);

    memset(buf, 'X', sizeof(buf));
    buf[0] = '\0';
    if (jwk && jwkLen + 1 < sizeof(buf)) {
      memcpy(buf + 1, jwk, jwkLen);
    }
    check_bool("write leading-NUL creds file",
               writeBytes(jwkPath, buf, sizeof(buf)));
    watchArm((int)sizeof(buf) + 1);
    check_bool("creds load rejects leading-NUL file",
               doltliteCredsLoad(dir, kid, &loaded) != 0 && loaded == NULL);
    watchDisarm();
    check_bool("creds load wipes full buffer on leading-NUL file",
               watch_saw_alloc && watch_saw_free && watch_all_zero);

    memset(buf, 'S', sizeof(buf));
    if (jwk && jwkLen + 1 < sizeof(buf)) {
      memcpy(buf, jwk, jwkLen);
      buf[jwkLen] = '\0';
    }
    check_bool("write trailing-NUL creds file",
               writeBytes(jwkPath, buf, sizeof(buf)));
    watchArm((int)sizeof(buf) + 1);
    check_bool("creds load rejects embedded-NUL file",
               doltliteCredsLoad(dir, kid, &loaded) != 0 && loaded == NULL);
    watchDisarm();
    check_bool("creds load wipes bytes after embedded NUL",
               watch_saw_alloc && watch_saw_free && watch_all_zero);
    check_bool("creds import rejects embedded-NUL file",
               doltliteCredsImport(jwkPath, &loaded) != 0 && loaded == NULL);

    check_bool("write empty creds file", writeBytes(jwkPath, "", 0));
    watchArm(1);
    check_bool("creds load rejects empty file",
               doltliteCredsLoad(dir, kid, &loaded) != 0 && loaded == NULL);
    watchDisarm();
    check_bool("creds load wipes buffer on empty file",
               watch_saw_alloc && watch_saw_free && watch_all_zero);

    {
      const char *trunc = "{\"kty\":\"OKP\",\"crv\":\"Ed25519\",\"d\":\"AA";
      size_t tlen = strlen(trunc);
      check_bool("write truncated creds file",
                 writeBytes(jwkPath, trunc, tlen));
      watchArm((int)tlen + 1);
      check_bool("creds load rejects truncated file",
                 doltliteCredsLoad(dir, kid, &loaded) != 0 && loaded == NULL);
      watchDisarm();
      check_bool("creds load wipes full buffer on truncated file",
                 watch_saw_alloc && watch_saw_free && watch_all_zero);
    }

    remove(jwkPath);
    check_bool("creds load rejects missing file",
               doltliteCredsLoad(dir, kid, &loaded) != 0 && loaded == NULL);

    memset(buf, ' ', sizeof(buf));
    if (jwk && jwkLen <= sizeof(buf)) {
      memcpy(buf, jwk, jwkLen);
    }
    check_bool("write valid padded creds file",
               writeBytes(jwkPath, buf, sizeof(buf)));
    watchArm((int)sizeof(buf) + 1);
    check_bool("creds load succeeds on valid file",
               doltliteCredsLoad(dir, kid, &loaded) == 0 && loaded != NULL);
    watchDisarm();
    check_bool("creds load wipes full buffer on valid load",
               watch_saw_alloc && watch_saw_free && watch_all_zero);
    check_bool("creds load round-trip matches pubkey and seed",
               loaded != NULL &&
               jwkBytes(loaded, "x", loadedPub) &&
               memcmp(pub, loadedPub, 32) == 0 &&
               jwkBytes(loaded, "d", loadedSeed) &&
               memcmp(jwkSeed, loadedSeed, 32) == 0);
    doltliteCredsFree(loaded);

    check_bool("restore saved creds file", doltliteCredsSave(c, dir) == 0);
    free(jwkPath);
    sqlite3_free(jwk);
    sqlite3_free(kid);
  }

  {
    const char *dir = (argc > 1) ? argv[1] : NULL;
    const struct {
      const char *name;
      const char *kid;
    } invalid[] = {
        {"parent traversal KID rejected", "../victim"},
        {"Windows traversal KID rejected", "..\\victim"},
        {"dot KID rejected", "."},
        {"empty KID rejected", ""},
        {"drive-relative KID rejected", "C:credential"},
        {"uppercase KID rejected",
         "7ku1cgd7ujkcri5u4smmrsrpcp3ejsmgc9t7o3dkdbarS"},
        {"non-canonical final base32 bits rejected",
         "7ku1cgd7ujkcri5u4smmrsrpcp3ejsmgc9t7o3dkdbart"}};
    unsigned char pub[DOLTLITE_PUBKEY_LEN];
    DoltliteCreds *loaded = NULL;
    char *json = doltliteCredsToJwk(c);
    char *outside;
    FILE *f;
    size_t i;
    size_t n = strlen(dir) + strlen("/../victim.jwk") + 1;

    outside = (char *)malloc(n);
    snprintf(outside, n, "%s/../victim.jwk", dir);
    f = fopen(outside, "wb");
    if (f && json) fwrite(json, 1, strlen(json), f);
    if (f) fclose(f);

    check_bool("creds load rejects parent traversal",
               doltliteCredsLoad(dir, "../victim", &loaded) != 0);
    check_bool("public-key load rejects parent traversal",
               doltliteCredsLoadPubKey(dir, "../victim", pub) != 0);
    check_bool("creds remove rejects parent traversal",
               doltliteCredsRemove(dir, "../victim") != 0);
    check_bool("traversal rejection preserves outside file", fileExists(outside));
    for (i = 0; i < sizeof(invalid) / sizeof(invalid[0]); i++) {
      check_bool(invalid[i].name,
                 doltliteCredsRemove(dir, invalid[i].kid) != 0);
    }

    doltliteCredsFree(loaded);
    sqlite3_free(json);
    free(outside);
  }

  {
    const char *dir = (argc > 1) ? argv[1] : NULL;
    char *kid = doltliteCredsKid(c);
    char **kids = NULL;
    int n = 0, i, found = 0;
    char *invalidPath;
    FILE *invalidFile;

    invalidPath = (char *)malloc(strlen(dir) + strlen("/not-a-kid.jwk") + 1);
    sprintf(invalidPath, "%s/not-a-kid.jwk", dir);
    invalidFile = fopen(invalidPath, "wb");
    if (invalidFile) {
      fputs("{}", invalidFile);
      fclose(invalidFile);
    }

    if (doltliteCredsList(dir, &kids, &n) != 0) {
      failures++;
      printf("  FAIL  creds list\n");
    } else {
      for (i = 0; i < n; i++) {
        if (kid && strcmp(kids[i], kid) == 0) found = 1;
      }
      check_bool("creds list includes the saved kid", found);
      check_bool("creds list excludes non-canonical filenames", n == 1);
      doltliteCredsFreeList(kids, n);
    }

    {
      DoltliteCreds *loaded = NULL;
      check_bool("default load ignores non-canonical filenames",
                 doltliteCredsLoadDefault(dir, &loaded) == 0);
      doltliteCredsFree(loaded);
    }

    {
      DoltliteCreds *resolved = NULL;
      char *source = NULL;
      char *error = NULL;
      int rc = doltliteCredsResolve(dir, NULL, "/path/to/local/repo",
                                    &resolved, &source, &error);
      check_bool("resolve with non-URL path succeeds via single key",
                 rc == DOLTLITE_CREDS_SELECTED && resolved != NULL &&
                 error == NULL && source != NULL &&
                 strcmp(source, "single key") == 0);
      doltliteCredsFree(resolved);
      sqlite3_free(source);
      sqlite3_free(error);
    }

    {
      int step, succeeded = 0, sawOom = 0, leaked = 0, nonNullOut = 0;
      for (step = 0; step < 64; step++) {
        DoltliteCreds *resolved = NULL;
        char *source = NULL;
        char *error = NULL;
        int liveBefore = sqlite3_alloc_stub_live;
        int rc;
        sqlite3_alloc_stub_fail_after = step;
        rc = doltliteCredsResolve(dir, kid, NULL, &resolved, &source, &error);
        sqlite3_alloc_stub_fail_after = -1;
        if (rc == DOLTLITE_CREDS_SELECTED) {
          succeeded = 1;
          doltliteCredsFree(resolved);
          sqlite3_free(source);
          sqlite3_free(error);
          if (sqlite3_alloc_stub_live != liveBefore) leaked = 1;
          break;
        }
        if (resolved != NULL) nonNullOut = 1;
        if (error && strstr(error, "out of memory")) sawOom = 1;
        doltliteCredsFree(resolved);
        sqlite3_free(source);
        sqlite3_free(error);
        if (sqlite3_alloc_stub_live != liveBefore) leaked = 1;
      }
      check_bool("resolve OOM sweep reaches success", succeeded);
      check_bool("resolve OOM sweep hits OOM error path", sawOom);
      check_bool("resolve OOM leaves *out NULL", !nonNullOut);
      check_bool("resolve OOM has zero leaks", !leaked);
    }

    if (doltliteCredsRemove(dir, kid) != 0) {
      failures++;
      printf("  FAIL  creds remove\n");
    } else {
      kids = NULL;
      n = 0;
      found = 0;
      doltliteCredsList(dir, &kids, &n);
      for (i = 0; i < n; i++) {
        if (kid && strcmp(kids[i], kid) == 0) found = 1;
      }
      check_bool("creds remove deletes the kid", !found);
      check_bool("creds list remains empty with invalid filenames", n == 0);
      doltliteCredsFreeList(kids, n);
    }
    remove(invalidPath);
    free(invalidPath);
    sqlite3_free(kid);
  }

  {
    char *savedHome = dupEnv("HOME");
    char *savedCredsDir = dupEnv("DOLTLITE_CREDS_DIR");
    char *savedCredsKid = dupEnv("DOLTLITE_CREDS_KID");
#ifdef _WIN32
    char *savedUserProfile = dupEnv("USERPROFILE");
    char *savedAppData = dupEnv("APPDATA");
#endif
    DoltliteCreds *resolved = NULL;
    char *source = NULL;
    char *error = NULL;
    int rc;

    setEnvVar("HOME", NULL);
    setEnvVar("DOLTLITE_CREDS_DIR", NULL);
    setEnvVar("DOLTLITE_CREDS_KID", NULL);
#ifdef _WIN32
    setEnvVar("USERPROFILE", NULL);
    setEnvVar("APPDATA", NULL);
#endif

    rc = doltliteCredsResolve(NULL, NULL, "https://doltliteremoteapi.dolthub.com/org/repo",
                              &resolved, &source, &error);
    check_bool("resolve with unset HOME and DOLTLITE_CREDS_DIR returns NONE",
               rc == DOLTLITE_CREDS_NONE && resolved == NULL &&
               source == NULL && error == NULL);
    doltliteCredsFree(resolved);
    sqlite3_free(source);
    sqlite3_free(error);
    resolved = NULL;
    source = NULL;
    error = NULL;

    setEnvVar("DOLTLITE_CREDS_KID", "0123456789abcdefghijklmnopqrstuv0123456789abc");
    rc = doltliteCredsResolve(NULL, NULL, "https://doltliteremoteapi.dolthub.com/org/repo",
                              &resolved, &source, &error);
    check_bool("resolve with unset dirs and DOLTLITE_CREDS_KID returns non-OOM error",
               rc == DOLTLITE_CREDS_ERROR && resolved == NULL &&
               error != NULL && strstr(error, "out of memory") == NULL &&
               strstr(error, "credentials directory") != NULL &&
               source != NULL && strcmp(source, "DOLTLITE_CREDS_KID") == 0);
    doltliteCredsFree(resolved);
    sqlite3_free(source);
    sqlite3_free(error);
    resolved = NULL;
    source = NULL;
    error = NULL;

    setEnvVar("DOLTLITE_CREDS_KID", NULL);
    rc = doltliteCredsResolve(NULL, "0123456789abcdefghijklmnopqrstuv0123456789abc",
                              "https://doltliteremoteapi.dolthub.com/org/repo",
                              &resolved, &source, &error);
    check_bool("resolve with unset dirs and explicit override returns non-OOM error",
               rc == DOLTLITE_CREDS_ERROR && resolved == NULL &&
               error != NULL && strstr(error, "out of memory") == NULL &&
               strstr(error, "credentials directory") != NULL &&
               source != NULL && strcmp(source, "connection") == 0);
    doltliteCredsFree(resolved);
    sqlite3_free(source);
    sqlite3_free(error);
    resolved = NULL;
    source = NULL;
    error = NULL;

    rc = doltliteCredsResolve(NULL, "anonymous",
                              "https://doltliteremoteapi.dolthub.com/org/repo",
                              &resolved, &source, &error);
    check_bool("resolve with unset dirs and explicit anonymous succeeds",
               rc == DOLTLITE_CREDS_ANONYMOUS && resolved == NULL &&
               error == NULL && source != NULL &&
               strcmp(source, "connection") == 0);
    doltliteCredsFree(resolved);
    sqlite3_free(source);
    sqlite3_free(error);

    setEnvVar("HOME", savedHome);
    setEnvVar("DOLTLITE_CREDS_DIR", savedCredsDir);
    setEnvVar("DOLTLITE_CREDS_KID", savedCredsKid);
    free(savedHome);
    free(savedCredsDir);
    free(savedCredsKid);
#ifdef _WIN32
    setEnvVar("USERPROFILE", savedUserProfile);
    setEnvVar("APPDATA", savedAppData);
    free(savedUserProfile);
    free(savedAppData);
#endif
  }

  {
    const char *dir = (argc > 1) ? argv[1] : NULL;
    if (dir) {
      size_t baseLen = strlen(dir);
      char *authDir = (char *)malloc(baseLen + 32);
      char *subDir = (char *)malloc(baseLen + 48);
      char *notePath = (char *)malloc(baseLen + 48);
      char *bigPath = (char *)malloc(baseLen + 48);
      if (authDir && subDir && notePath && bigPath) {
        FILE *f;
        size_t bigSize = (1u << 20) + 1;
        unsigned char *zeros = (unsigned char *)calloc(1, bigSize);
        snprintf(authDir, baseLen + 32, "%s/authdir_validate", dir);
        snprintf(subDir, baseLen + 48, "%s/subdir", authDir);
        snprintf(notePath, baseLen + 48, "%s/readme.txt", authDir);
        snprintf(bigPath, baseLen + 48, "%s/oversized.dat", authDir);

        check_bool("save public key into authdir_validate",
                   doltliteCredsSavePublic(c, authDir) == 0);
#ifdef _WIN32
        _mkdir(subDir);
#else
        mkdir(subDir, 0700);
#endif
        check_bool("write small non-jwk file in authdir_validate",
                   writeBytes(notePath, "hello\n", 6));
        check_bool("validateAuthDir succeeds on normal directory and public key",
                   doltliteCredsValidateAuthDir(authDir) == 0);

        if (zeros) {
          memset(zeros, 'A', bigSize);
          f = fopen(bigPath, "wb");
          if (f) {
            check_bool("write >1 MiB non-jwk file in authdir_validate",
                       fwrite(zeros, 1, bigSize, f) == bigSize);
            fclose(f);
          }
          free(zeros);
        }
        check_bool("validateAuthDir fails closed on >1 MiB non-jwk file",
                   doltliteCredsValidateAuthDir(authDir) != 0);

        remove(bigPath);
        check_bool("validateAuthDir succeeds again after removing oversized file",
                   doltliteCredsValidateAuthDir(authDir) == 0);

        remove(notePath);
#ifdef _WIN32
        _rmdir(subDir);
#else
        rmdir(subDir);
#endif
      }
      free(authDir);
      free(subDir);
      free(notePath);
      free(bigPath);
    }
  }

  /* #6161: doltliteCredsConfigSet symlink safety, no temp leak, OOM safety */
  {
    const char *dir = (argc > 1) ? argv[1] : NULL;
    char *kid = doltliteCredsKid(c);
    if (dir && kid) {
      size_t baseLen = strlen(dir);
      char *cfgDir = (char *)malloc(baseLen + 32);
      char *cfgPath = (char *)malloc(baseLen + 48);
      char *lockPath = (char *)malloc(baseLen + 48);
      if (cfgDir && cfgPath && lockPath) {
        int step, succeeded = 0, leaked = 0, leftoverTmp = 0;
        snprintf(cfgDir, baseLen + 32, "%s/cfg_safety", dir);
        snprintf(cfgPath, baseLen + 48, "%s/config", cfgDir);
        snprintf(lockPath, baseLen + 48, "%s/config.lock", cfgDir);
#ifdef _WIN32
        _mkdir(cfgDir);
#else
        mkdir(cfgDir, 0700);
#endif

        /* OOM sweep on doltliteCredsConfigSet: zero leaks, zero temp files. */
        for (step = 0; step < 64; step++) {
          int liveBefore = sqlite3_alloc_stub_live;
          int rc;
          sqlite3_alloc_stub_fail_after = step;
          rc = doltliteCredsConfigSet(cfgDir, "user.creds", kid, 0);
          sqlite3_alloc_stub_fail_after = -1;
          if (sqlite3_alloc_stub_live != liveBefore) leaked = 1;
          if (rc == 0) {
            succeeded = 1;
            break;
          }
        }
#ifndef _WIN32
        {
          DIR *d = opendir(cfgDir);
          if (d) {
            struct dirent *e;
            while ((e = readdir(d)) != NULL) {
              if (strncmp(e->d_name, "config.", 7) == 0 &&
                  strcmp(e->d_name, "config.lock") != 0) {
                leftoverTmp = 1;
              }
            }
            closedir(d);
          }
        }
#endif
        check_bool("config set OOM sweep reaches success", succeeded);
        check_bool("config set OOM sweep has zero memory leaks", !leaked);
        check_bool("config set OOM sweep leaves no temp files", !leftoverTmp);

#ifndef _WIN32
        {
          char *tmpLink = (char *)malloc(baseLen + 48);
          char *target1 = (char *)malloc(baseLen + 48);
          char *target2 = (char *)malloc(baseLen + 48);
          char *dangling = (char *)malloc(baseLen + 48);
          if (tmpLink && target1 && target2 && dangling) {
            struct stat st;
            FILE *tf;
            char rbuf[64];
            size_t rn;

            snprintf(tmpLink, baseLen + 48, "%s/config.tmp", cfgDir);
            snprintf(target1, baseLen + 48, "%s/symlink_target1", dir);
            snprintf(target2, baseLen + 48, "%s/symlink_target2", dir);
            snprintf(dangling, baseLen + 48, "%s/symlink_dangling", dir);

            /* Pre-placed symlink at config.tmp must not be followed or chmod'd. */
            check_bool("create target1 for config.tmp symlink test",
                       writeBytes(target1, "sentinel\n", 9) &&
                       chmod(target1, 0644) == 0);
            remove(tmpLink);
            check_bool("create config.tmp symlink",
                       symlink(target1, tmpLink) == 0);
            check_bool("config set succeeds with pre-placed config.tmp symlink",
                       doltliteCredsConfigSet(cfgDir, "user.creds", "anonymous", 0) == 0);
            rbuf[0] = '\0';
            rn = 0;
            tf = fopen(target1, "rb");
            if (tf) {
              rn = fread(rbuf, 1, sizeof(rbuf) - 1, tf);
              rbuf[rn] = '\0';
              fclose(tf);
            }
            check_bool("config.tmp symlink target contents preserved",
                       rn == 9 && strcmp(rbuf, "sentinel\n") == 0);
            check_bool("config.tmp symlink target mode preserved (0644)",
                       stat(target1, &st) == 0 && (st.st_mode & 0777) == 0644);
            check_bool("config.tmp symlink itself left untouched",
                       lstat(tmpLink, &st) == 0 && S_ISLNK(st.st_mode));
            remove(tmpLink);

            /* Pre-placed symlink at config.lock must be rejected via O_NOFOLLOW. */
            check_bool("create target2 for config.lock symlink test",
                       writeBytes(target2, "lock-sentinel\n", 14) &&
                       chmod(target2, 0644) == 0);
            remove(lockPath);
            check_bool("create config.lock symlink",
                       symlink(target2, lockPath) == 0);
            check_bool("config set rejects symlink at config.lock",
                       doltliteCredsConfigSet(cfgDir, "user.creds", kid, 0) != 0);
            rbuf[0] = '\0';
            rn = 0;
            tf = fopen(target2, "rb");
            if (tf) {
              rn = fread(rbuf, 1, sizeof(rbuf) - 1, tf);
              rbuf[rn] = '\0';
              fclose(tf);
            }
            check_bool("config.lock symlink target contents preserved",
                       rn == 14 && strcmp(rbuf, "lock-sentinel\n") == 0);
            check_bool("config.lock symlink target mode preserved (0644)",
                       stat(target2, &st) == 0 && (st.st_mode & 0777) == 0644);

            /* Dangling symlink at config.lock must also be rejected and not created. */
            remove(lockPath);
            remove(dangling);
            check_bool("create dangling config.lock symlink",
                       symlink(dangling, lockPath) == 0);
            check_bool("config set rejects dangling symlink at config.lock",
                       doltliteCredsConfigSet(cfgDir, "user.creds", kid, 0) != 0);
            check_bool("dangling config.lock target not created",
                       lstat(dangling, &st) != 0 && errno == ENOENT);

            remove(lockPath);
            remove(target1);
            remove(target2);
            remove(dangling);
          }
          free(tmpLink);
          free(target1);
          free(target2);
          free(dangling);
        }
#endif

        remove(cfgPath);
        remove(lockPath);
#ifdef _WIN32
        _rmdir(cfgDir);
#else
        rmdir(cfgDir);
#endif
      }
      free(cfgDir);
      free(cfgPath);
      free(lockPath);
    }
    sqlite3_free(kid);
  }

  {
    static const struct {
      const char *name;
      const char *a;
      const char *b;
      int expectEqual;
    } keyPairs[] = {
      { "remote key normalizes scheme and host case",
        "HTTPS://Example.COM/Org/Repo",
        "https://example.com/Org/Repo", 1 },
      { "remote key preserves path case",
        "https://example.com/Org/Repo",
        "https://example.com/org/repo", 0 },
      { "remote key strips trailing slashes",
        "https://example.com/repo///",
        "https://example.com/repo", 1 },
      { "remote key strips default https :443",
        "https://example.com:443/repo",
        "https://example.com/repo", 1 },
      { "remote key strips leading-zero default https :0443",
        "https://example.com:0443/repo",
        "https://example.com/repo", 1 },
      { "remote key strips multi-leading-zero default https :000443",
        "HTTPS://EXAMPLE.COM:000443/repo/",
        "https://example.com/repo", 1 },
      { "remote key normalizes leading-zero non-default https port",
        "https://example.com:08443/repo",
        "https://example.com:8443/repo", 1 },
      { "remote key keeps non-default https :80 distinct",
        "https://example.com:080/repo",
        "https://example.com:80/repo", 1 },
      { "remote key does not strip :80 on https",
        "https://example.com:80/repo",
        "https://example.com/repo", 0 },
      { "remote key strips default http :80",
        "http://example.com:80/repo",
        "http://example.com/repo", 1 },
      { "remote key strips leading-zero default http :080",
        "HTTP://EXAMPLE.COM:080/repo",
        "http://example.com/repo", 1 },
      { "remote key normalizes leading-zero non-default http port",
        "http://example.com:08080/repo",
        "http://example.com:8080/repo", 1 },
      { "remote key does not strip :443 on http",
        "http://example.com:443/repo",
        "http://example.com/repo", 0 },
      { "remote key normalizes IPv6 default :0443",
        "https://[::1]:0443/repo",
        "https://[::1]/repo", 1 },
      { "remote key lowercases IPv6 hex and strips :0443",
        "https://[2001:DB8::1]:0443/repo",
        "https://[2001:db8::1]/repo", 1 },
      { "remote key normalizes IPv6 non-default :08443",
        "https://[2001:DB8::1]:08443/repo",
        "https://[2001:db8::1]:8443/repo", 1 },
      { "remote key allows @ in path",
        "https://example.com:0443/@org/repo/",
        "https://example.com/@org/repo", 1 },
    };
    static const struct {
      const char *name;
      const char *url;
    } badUrls[] = {
      { "remote key rejects NULL", NULL },
      { "remote key rejects empty string", "" },
      { "remote key rejects missing scheme", "example.com/repo" },
      { "remote key rejects empty scheme", "://example.com/repo" },
      { "remote key rejects userinfo @ in host",
        "https://trusted.host@evil.example/repo" },
      { "remote key rejects user:pass@ in host",
        "https://user:pass@evil.example/repo" },
      { "remote key rejects user:port@ in host",
        "https://user:443@evil.example/repo" },
      { "remote key rejects @ inside IPv6 brackets",
        "https://[user@::1]/repo" },
      { "remote key rejects port 0", "https://example.com:0/repo" },
      { "remote key rejects port 00", "https://example.com:00/repo" },
      { "remote key rejects port 65536", "https://example.com:65536/repo" },
      { "remote key rejects non-numeric port", "https://example.com:abc/repo" },
      { "remote key rejects trailing port junk", "https://example.com:443x/repo" },
      { "remote key rejects empty port", "https://example.com:/repo" },
      { "remote key rejects empty host", "https:///repo" },
      { "remote key rejects empty host with port", "https://:443/repo" },
      { "remote key rejects unclosed IPv6 bracket", "https://[::1/repo" },
      { "remote key rejects empty IPv6 brackets", "https://[]/repo" },
      { "remote key rejects junk after IPv6 bracket", "https://[::1]junk/repo" },
      { "remote key rejects stray bracket in host", "https://foo[1]/repo" },
      { "remote key rejects query string", "https://example.com/repo?q=1" },
      { "remote key rejects fragment", "https://example.com/repo#frag" },
    };
    size_t k;
    for (k = 0; k < sizeof(keyPairs) / sizeof(keyPairs[0]); k++) {
      char *ka = doltliteCredsRemoteKey(keyPairs[k].a);
      char *kb = doltliteCredsRemoteKey(keyPairs[k].b);
      int eq = (ka != NULL && kb != NULL && strcmp(ka, kb) == 0);
      check_bool(keyPairs[k].name,
                 ka != NULL && kb != NULL &&
                 (keyPairs[k].expectEqual ? eq : !eq));
      sqlite3_free(ka);
      sqlite3_free(kb);
    }
    for (k = 0; k < sizeof(badUrls) / sizeof(badUrls[0]); k++) {
      char *key = doltliteCredsRemoteKey(badUrls[k].url);
      check_bool(badUrls[k].name, key == NULL);
      sqlite3_free(key);
    }
    {
      const char *dir = (argc > 1) ? argv[1] : NULL;
      DoltliteCreds *resolved = NULL;
      char *source = NULL;
      char *error = NULL;
      int rc = doltliteCredsResolve(dir, NULL,
                                    "https://trusted.host@evil.example/repo",
                                    &resolved, &source, &error);
      check_bool("resolve with userinfo URL returns non-OOM error",
                 rc == DOLTLITE_CREDS_ERROR && resolved == NULL &&
                 error != NULL && strstr(error, "out of memory") == NULL &&
                 strstr(error, "invalid remote URL") != NULL);
      doltliteCredsFree(resolved);
      sqlite3_free(source);
      sqlite3_free(error);
    }
  }

  doltliteCredsFree(c);
  doltliteCredsFree(c2);

  printf("\n%s: %d failure(s)\n", failures ? "FAILED" : "OK", failures);
  return failures ? 1 : 0;
}
