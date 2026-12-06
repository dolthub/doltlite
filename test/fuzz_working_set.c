#include <stddef.h>
#include <stdint.h>
#include <string.h>

#include "prolly_btree_int.h"

static int g_initialized = 0;

int LLVMFuzzerTestOneInput(const uint8_t *data, size_t size) {
  BtreeBranchState state;
  int rc;

  if (size > 1024 * 1024 || size > (size_t)0x7fffffff) return 0;
  if (!g_initialized) {
    sqlite3_initialize();
    g_initialized = 1;
  }

  rc = btreeParseWorkingSetState(data, (int)size, 1, &state);
  if (rc == SQLITE_OK) {
    if (state.zRebaseOrigBranch) (void)strlen(state.zRebaseOrigBranch);
    if (state.zRebaseReturnBranch) (void)strlen(state.zRebaseReturnBranch);
    (void)state.isMerging;
    (void)state.isRebasing;
  }
  btreeClearBranchState(&state);
  return 0;
}
