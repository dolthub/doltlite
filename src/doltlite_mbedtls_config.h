#ifndef DOLTLITE_MBEDTLS_CONFIG_H
#define DOLTLITE_MBEDTLS_CONFIG_H

#undef MBEDTLS_SELF_TEST
#undef MBEDTLS_AESCE_C
#undef MBEDTLS_AESNI_C
#undef MBEDTLS_ARIA_C
#undef MBEDTLS_CAMELLIA_C
#undef MBEDTLS_CCM_C
#undef MBEDTLS_CMAC_C
#undef MBEDTLS_DES_C
#undef MBEDTLS_ECJPAKE_C
#undef MBEDTLS_LMS_C
#undef MBEDTLS_MD5_C
#undef MBEDTLS_NIST_KW_C
#undef MBEDTLS_PKCS12_C
#undef MBEDTLS_PKCS7_C
#undef MBEDTLS_PADLOCK_C
#undef MBEDTLS_RIPEMD160_C
#undef MBEDTLS_SHA3_C
#undef MBEDTLS_SSL_SRV_C
/* Enable pthread mutex locking for PSA Crypto / TLS 1.3 on multi-threaded
 * POSIX native amalgamation builds. Keep threading disabled on WASM/Emscripten,
 * single-threaded builds (SQLITE_THREADSAFE == 0), and Windows (where MSVC
 * lacks <pthread.h>). */
#if defined(__EMSCRIPTEN__) || defined(__wasi__) || defined(SQLITE_WASM) \
    || (defined(SQLITE_THREADSAFE) && SQLITE_THREADSAFE == 0) \
    || defined(_WIN32)
#undef MBEDTLS_THREADING_C
#undef MBEDTLS_THREADING_PTHREAD
#else
#ifndef MBEDTLS_THREADING_C
#define MBEDTLS_THREADING_C
#endif
#if !defined(MBEDTLS_THREADING_PTHREAD) && !defined(MBEDTLS_THREADING_ALT)
#define MBEDTLS_THREADING_PTHREAD
#endif
#endif
/* Raise the PSA volatile key slot limit from the default 32 so concurrent
 * TLS 1.3 connections (>=2 slots each) do not exhaust the global table. */
#ifndef MBEDTLS_PSA_KEY_SLOT_COUNT
#define MBEDTLS_PSA_KEY_SLOT_COUNT 256
#endif
#undef MBEDTLS_X509_CREATE_C
#undef MBEDTLS_X509_CRL_PARSE_C
#undef MBEDTLS_X509_CSR_PARSE_C
#undef MBEDTLS_X509_CSR_WRITE_C
#undef MBEDTLS_X509_CRT_WRITE_C

#endif
