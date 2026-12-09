/* Plays gpg for doltlite_commit_sign.sh where the shell cannot start a
** script: the same replies as the suite's shell stand-in, with the signature
** read from the file named after --verify. Run as "broken" it signs nothing. */
#include <stdio.h>
#include <string.h>
#ifdef _WIN32
#include <fcntl.h>
#include <io.h>
#endif

int main(int argc, char **argv){
  const char *zKey = "";
  const char *zSigFile = 0;
  long nIn = 0;
  int i;
#ifdef _WIN32
  _setmode(0, _O_BINARY);
  _setmode(1, _O_BINARY);
#endif
  while( getchar()!=EOF ) nIn++;
  if( strstr(argv[0], "broken") ) return 3;
  for(i=1; i<argc; i++){
    if( strcmp(argv[i], "--verify")==0 && i+1<argc ) zSigFile = argv[i+1];
    if( strcmp(argv[i], "--local-user")==0 && i+1<argc ) zKey = argv[i+1];
  }
  if( zSigFile ){
    FILE *f = fopen(zSigFile, "rb");
    int c;
    printf("CHECKED ");
    if( f ){
      while( (c = fgetc(f))!=EOF ) putchar(c);
      fclose(f);
    }
    printf(" over %ld bytes", nIn);
    return 1;
  }
  printf("FAKESIG key=%s bytes=%ld", zKey, nIn);
  return 0;
}
