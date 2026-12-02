
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#ifdef _WIN32
#include <windows.h>
#else
#include <unistd.h>
#endif
#include "doltlite_creds.h"
#include "doltlite_remotesrv.h"
#include "doltlite_parse.h"

static void usage(const char *prog){
  fprintf(stderr,
    "Usage: %s [-p PORT] [--bind ADDR] [--cert FILE --key FILE]\n"
    "          [--auth-keys DIR --audience AUD] DIRECTORY\n"
    "\n"
    "Serve doltlite databases over HTTP/HTTPS.\n"
    "\n"
    "Options:\n"
    "  -p PORT         Listen port (default: 8080; 0 = pick a free port)\n"
    "  --bind ADDR     IPv4 bind address (default: 127.0.0.1)\n"
    "  --cert FILE     PEM certificate chain (enables TLS; requires --key)\n"
    "  --key FILE      PEM private key (requires --cert)\n"
    "  --auth-keys DIR Require a bearer credential; authorized public keys are\n"
    "                  <kid>.jwk files from dolt_creds('export', ...).\n"
    "                  Omitted, requests are\n"
    "                  unauthenticated and may read and push.\n"
    "  --audience AUD  Expected JWT audience (required with --auth-keys)\n"
    "  --pre-receive PROGRAM\n"
    "                  Run PROGRAM before a push moves a branch or tag. It\n"
    "                  gets DOLTLITE_DB, DOLTLITE_DB_PATH, DOLTLITE_REF,\n"
    "                  DOLTLITE_BRANCH, DOLTLITE_TAG, DOLTLITE_OLD,\n"
    "                  DOLTLITE_NEW, DOLTLITE_FORCE and DOLTLITE_KID in its\n"
    "                  environment. Exit status 0 accepts the push; anything\n"
    "                  else refuses it and the first line PROGRAM printed is\n"
    "                  sent to the client. Not available on Windows.\n"
    "  --pre-receive-timeout-ms MS\n"
    "                  Refuse the push when PROGRAM runs longer (default:\n"
    "                  10000).\n"
    "  --timeout-ms MS Body and TLS-handshake budget in ms (default: 30000).\n"
    "                  Request headers must arrive within 2s, or this\n"
    "                  value when it is shorter.\n"
    "  -h              Show this help\n"
    "\n"
    "Example:\n"
    "  %s --cert server.crt --key server.key --auth-keys ./keys \\\n"
    "     --audience 127.0.0.1 -p 9000 /var/lib/doltlite\n",
    prog, prog
  );
}

static volatile sig_atomic_t g_stop = 0;
static void onSignal(int sig){ (void)sig; g_stop = 1; }

int main(int argc, char **argv){
  DoltliteServeOpts o;
  DoltliteServeHooks hooks;
  DoltliteServer *srv;
  const char *zBindShown;
  int i;

  memset(&o, 0, sizeof(o));
  memset(&hooks, 0, sizeof(hooks));
  o.port = 8080;

  for(i=1; i<argc; i++){
    if( strcmp(argv[i], "-p")==0 && i+1<argc ){
      uint64_t value;
      const char *z = argv[++i];
      if( doltliteParseDecimal(z, z+strlen(z), 65535, &value)
          !=DOLTLITE_DECIMAL_OK ){
        fprintf(stderr, "Error: invalid port: %s\n", z);
        return 1;
      }
      o.port = (int)value;
    }else if( strcmp(argv[i], "--bind")==0 && i+1<argc ){
      o.zBindAddr = argv[++i];
      if( !o.zBindAddr[0] ){
        fprintf(stderr, "Error: --bind requires a non-empty address\n");
        return 1;
      }
    }else if( strcmp(argv[i], "--cert")==0 && i+1<argc ){
      o.certFile = argv[++i];
      if( !o.certFile[0] ){
        fprintf(stderr, "Error: --cert requires a non-empty file path\n");
        return 1;
      }
    }else if( strcmp(argv[i], "--key")==0 && i+1<argc ){
      o.keyFile = argv[++i];
      if( !o.keyFile[0] ){
        fprintf(stderr, "Error: --key requires a non-empty file path\n");
        return 1;
      }
    }else if( strcmp(argv[i], "--auth-keys")==0 && i+1<argc ){
      o.authKeysDir = argv[++i];
      if( !o.authKeysDir[0] ){
        fprintf(stderr, "Error: --auth-keys requires a non-empty directory\n");
        return 1;
      }
    }else if( strcmp(argv[i], "--audience")==0 && i+1<argc ){
      o.audience = argv[++i];
      if( !o.audience[0] ){
        fprintf(stderr, "Error: --audience requires a non-empty value\n");
        return 1;
      }
    }else if( strcmp(argv[i], "--pre-receive")==0 && i+1<argc ){
      hooks.zPreReceive = argv[++i];
      if( !hooks.zPreReceive[0] ){
        fprintf(stderr, "Error: --pre-receive requires a non-empty program path\n");
        return 1;
      }
    }else if( strcmp(argv[i], "--pre-receive-timeout-ms")==0 && i+1<argc ){
      uint64_t value;
      const char *z = argv[++i];
      if( doltliteParseDecimal(z, z+strlen(z), 0x7fffffff, &value)
          !=DOLTLITE_DECIMAL_OK || value==0 ){
        fprintf(stderr, "Error: invalid pre-receive timeout: %s\n", z);
        return 1;
      }
      hooks.preReceiveTimeoutMs = (int)value;
    }else if( strcmp(argv[i], "--timeout-ms")==0 && i+1<argc ){
      uint64_t value;
      const char *z = argv[++i];
      if( doltliteParseDecimal(z, z+strlen(z), 0x7fffffff, &value)
          !=DOLTLITE_DECIMAL_OK || value==0 ){
        fprintf(stderr, "Error: invalid timeout: %s\n", z);
        return 1;
      }
      o.timeoutMs = (int)value;
    }else if( strcmp(argv[i], "-h")==0 || strcmp(argv[i], "--help")==0 ){
      usage(argv[0]);
      return 0;
    }else if( argv[i][0]=='-' ){
      fprintf(stderr, "Unknown option: %s\n", argv[i]);
      usage(argv[0]);
      return 1;
    }else{
      if( !argv[i][0] ){
        fprintf(stderr, "Error: directory argument must not be empty\n\n");
        usage(argv[0]);
        return 1;
      }
      if( o.zDir ){
        fprintf(stderr, "Error: unexpected extra argument: %s\n\n", argv[i]);
        usage(argv[0]);
        return 1;
      }
      o.zDir = argv[i];
    }
  }

  if( !o.zDir || !o.zDir[0] ){
    fprintf(stderr, "Error: directory argument required\n\n");
    usage(argv[0]);
    return 1;
  }
  if( (o.certFile!=0) != (o.keyFile!=0) ){
    fprintf(stderr, "Error: --cert and --key must be given together\n");
    return 1;
  }
  if( o.authKeysDir && (!o.audience || !o.audience[0]) ){
    fprintf(stderr, "Error: --audience is required with --auth-keys\n");
    return 1;
  }
  if( o.audience && !o.authKeysDir ){
    fprintf(stderr, "Error: --audience requires --auth-keys\n");
    return 1;
  }
  if( o.authKeysDir && doltliteCredsValidateAuthDir(o.authKeysDir)!=0 ){
    fprintf(stderr,
      "Error: --auth-keys must contain only public JWK files created by "
      "dolt_creds('export', ...)\n");
    return 1;
  }
#ifdef _WIN32
  if( hooks.zPreReceive ){
    fprintf(stderr, "Error: --pre-receive is not supported on Windows\n");
    return 1;
  }
#endif
  if( hooks.preReceiveTimeoutMs && !hooks.zPreReceive ){
    fprintf(stderr,
            "Error: --pre-receive-timeout-ms requires --pre-receive\n");
    return 1;
  }
  signal(SIGINT, onSignal);
  signal(SIGTERM, onSignal);

  srv = doltliteServeAsyncHooks(&o, &hooks);
  if( !srv ){
    fprintf(stderr, "Error: failed to start server "
                    "(check DIRECTORY, --cert/--key, and the bind address)\n");
    return 1;
  }

  zBindShown = o.zBindAddr ? o.zBindAddr : "127.0.0.1";
  printf("doltlite-remotesrv serving %s on %s://%s:%d\n",
         o.zDir, o.certFile ? "https" : "http",
         zBindShown, doltliteServerPort(srv));
  if( o.authKeysDir ){
    printf("credential auth enabled (authorized keys: %s)\n", o.authKeysDir);
  }
  printf("Press Ctrl+C to stop.\n");
  fflush(stdout);

  while( !g_stop ){
#ifdef _WIN32
    Sleep(1000);
#else
    sleep(1);
#endif
  }

  doltliteServerStop(srv);
  return 0;
}
