# Keep DoltLite build rules here to reduce upstream main.mk conflicts.
BLAKE3_TARGET_TRIPLE := $(shell $(CC) $(CFLAGS) -dumpmachine 2>/dev/null)
ifneq (,$(findstring wasm,$(BLAKE3_TARGET_TRIPLE))$(findstring emscripten,$(BLAKE3_TARGET_TRIPLE)))
  # emcc/wasm32: SIMD intrinsics need -msimd128, which we don't want
  # to require. Stick to portable; dispatch.c compiles down to direct
  # portable calls when neither IS_X86 nor BLAKE3_USE_NEON is set.
  BLAKE3_SIMD_OBJS =
else ifneq (,$(filter x86_64% amd64% i686% i386%,$(BLAKE3_TARGET_TRIPLE)))
  BLAKE3_SIMD_OBJS = blake3_sse2.o blake3_sse41.o blake3_avx2.o blake3_avx512.o
else ifneq (,$(filter aarch64% arm64%,$(BLAKE3_TARGET_TRIPLE)))
  BLAKE3_SIMD_OBJS = blake3_neon.o
else
  BLAKE3_SIMD_OBJS =
endif

ED25519_SRC = fe.c ge.c sc.c sha512.c keypair.c sign.c verify.c
ED25519_OBJS = $(ED25519_SRC:%.c=ed25519_%.o)
MBEDTLS_SRC = $(notdir $(wildcard $(TOP)/ext/mbedtls/library/*.c))
MBEDTLS_OBJS = $(MBEDTLS_SRC:%.c=mbedtls_%.o)
# The credential/TLS stack (ed25519 + mbedtls) is built on every platform. On
# Windows, mbedtls's socket and entropy layers plus our own server sockets and
# BCryptGenRandom need ws2_32 and bcrypt linked (the MSVC #pragma comment(lib)
# in mbedtls doesn't apply under MinGW). Detect a Windows-esque build via the
# DLL suffix (autosetup resolves T.dll to .dll there) or the OS env var.
DOLTLITE_AUTH_OBJS = doltlite_creds.o doltlite_tls.o $(ED25519_OBJS) $(MBEDTLS_OBJS)
DOLTLITE_IS_WINDOWS := $(filter .dll,$(T.dll))$(filter Windows_NT,$(OS))
ifneq ($(DOLTLITE_IS_WINDOWS),)
  LDFLAGS.libsqlite3 += -lws2_32 -lbcrypt -lcrypt32
endif

PROLLY_OBJS = \
              prolly_hash.o prolly_xxhash.o blake3.o blake3_portable.o blake3_dispatch.o $(BLAKE3_SIMD_OBJS) prolly_hashset.o prolly_node.o prolly_cache.o \
              chunk_store.o chunk_store_io.o chunk_store_copy.o chunk_store_lock.o chunk_store_replace.o chunk_store_refs_api.o chunk_store_commit.o chunk_wal.o chunk_refs.o chunk_refs_track.o chunk_recmap.o chunk_refs_map.o chunk_catalog_map.o chunk_index.o chunk_index_spool.o chunk_staging.o chunk_file.o prolly_cursor.o prolly_mutmap.o prolly_chunker.o \
              prolly_mutate.o prolly_mutate_flush.o prolly_overflow.o prolly_addrmap.o prolly_check.o prolly_diff.o prolly_three_way_diff.o prolly_three_way_merge.o \
              prolly_btree.o prolly_btree_open.o prolly_btree_check.o prolly_btree_catalog.o prolly_btree_catalog_serialize.o prolly_btree_catalog_stage.o prolly_btree_catalog_number.o prolly_btree_cursor.o prolly_btree_cursor_seek.o prolly_btree_cursor_payload.o prolly_btree_cursor_count.o prolly_btree_scan.o prolly_btree_mutation.o prolly_btree_row.o \
              prolly_btree_orig.o prolly_btree_state.o prolly_btree_session.o prolly_btree_txn.o prolly_btree_savepoint.o prolly_btree_txn_coord.o pager_shim.o doltlite_backup.o sortkey.o \
              doltlite_chunk_source.o doltlite_stmt_cache.o doltlite.o doltlite_core.o doltlite_cmd.o doltlite_add.o doltlite_clean.o doltlite_commit_cmd.o doltlite_sign.o doltlite_reset.o doltlite_merge_cmd.o doltlite_merge_working.o doltlite_cherry_pick.o doltlite_revert.o doltlite_rebase_plan.o doltlite_rebase_replay.o doltlite_rebase.o doltlite_config.o doltlite_commit.o doltlite_ref.o doltlite_log.o doltlite_commit_ancestors.o doltlite_status.o doltlite_merge_status.o \
              doltlite_diff.o doltlite_diff_table.o doltlite_workspace.o doltlite_branch.o doltlite_branches.o doltlite_checkout.o doltlite_checkout_dot.o doltlite_tag.o doltlite_ancestor.o doltlite_closure.o doltlite_merge.o doltlite_merge_pass1.o doltlite_merge_pass2.o doltlite_merge_predetect.o doltlite_merge_rebuild.o doltlite_merge_rows.o doltlite_merge_vbase.o doltlite_merge_index_key.o doltlite_merge_generated.o doltlite_merge_defaults.o doltlite_merge_schema.o doltlite_merge_ddl_parse.o doltlite_merge_ddl_compose.o doltlite_conflicts.o doltlite_conflicts_table.o doltlite_conflicts_resolve.o doltlite_framed.o doltlite_vtab_util.o \
              doltlite_gc.o doltlite_vacuum_into.o doltlite_chunk_walk.o doltlite_history.o doltlite_at.o doltlite_blame.o doltlite_schema_diff.o doltlite_patch_schema.o doltlite_patch.o doltlite_dump.o doltlite_schemas.o doltlite_diff_stat.o doltlite_json.o doltlite_json_emit.o doltlite_json_diff.o doltlite_json_merge.o doltlite_record.o \
              doltlite_ignore.o doltlite_docs.o doltlite_nonlocal.o doltlite_engine_stats.o doltlite_tests.o doltlite_hashof.o \
              doltlite_constraint_violations.o doltlite_verify_constraints.o \
              doltlite_merge_constraints.o \
              doltlite_merge_constraints_unique.o \
              doltlite_merge_constraints_check.o \
              doltlite_merge_constraints_fk.o \
              doltlite_dbpage.o \
              $(DOLTLITE_REMOTE_OBJS)

DOLTLITE_PROLLY ?= 1
DOLTLITE_VEC1 ?= 1
DOLTLITE_ENABLE_REMOTES ?= 1
DOLTLITE_ENABLE_CHUNK_SOURCE ?= 1
DOLTLITE_VERSION ?= $(shell cat $(TOP)/.dolt_release_version 2>/dev/null || git describe --tags --always 2>/dev/null || echo "dev")
ifeq ($(DOLTLITE_ENABLE_REMOTES),1)
  DOLTLITE_REMOTE_OBJS = $(DOLTLITE_AUTH_OBJS) doltlite_remote.o \
                         doltlite_remote_ops.o \
                         doltlite_remote_sql.o doltlite_remote_sync_sql.o \
                         doltlite_creds_sql.o doltlite_http_wire.o doltlite_http_remote.o \
                         doltlite_remotesrv.o doltlite_remotesrv_http.o
else
  ifeq ($(DOLTLITE_ENABLE_REMOTES),0)
    DOLTLITE_REMOTE_OBJS = doltlite_remote_sql.o
  else
    $(error DOLTLITE_ENABLE_REMOTES must be 0 or 1)
  endif
endif
ifneq ($(DOLTLITE_ENABLE_CHUNK_SOURCE),1)
  ifneq ($(DOLTLITE_ENABLE_CHUNK_SOURCE),0)
    $(error DOLTLITE_ENABLE_CHUNK_SOURCE must be 0 or 1)
  endif
endif
LIBOBJS0 := $(filter-out vec1.o,$(LIBOBJS0))
ifeq ($(DOLTLITE_PROLLY),1)
  # A stock build compiles upstream's sources as they are.
  T.cc.sqlite.extras += -Wdeclaration-after-statement
  # Stabilize hot VDBE/scan loop code alignment on optimized non-size builds.
  # Skip -Os/-Oz (release CLI size gate), -O0, and wasm/emscripten, and probe
  # compiler support so older compilers never fail or warn under -Werror.
  DOLTLITE_ALIGN_FLAGS :=
  ifeq (,$(filter -Os -Oz -O0,$(CFLAGS)))
    ifeq (,$(findstring wasm,$(BLAKE3_TARGET_TRIPLE))$(findstring emscripten,$(BLAKE3_TARGET_TRIPLE)))
      ifeq ($(shell printf 'void f(void){}\n' | $(CC) -x c -O2 -falign-functions=32 -falign-loops=32 -Werror -S - -o - >/dev/null 2>&1 && echo yes),yes)
        DOLTLITE_ALIGN_FLAGS := -falign-functions=32 -falign-loops=32
      else ifeq ($(shell printf 'void f(void){}\n' | $(CC) -x c -O2 -falign-functions=32 -Werror -S - -o - >/dev/null 2>&1 && echo yes),yes)
        DOLTLITE_ALIGN_FLAGS := -falign-functions=32
      endif
    endif
  endif
  LIBOBJS0 := $(filter-out btree.o pager.o wal.o btmutex.o backup.o,$(LIBOBJS0))
  LIBOBJS0 += $(PROLLY_OBJS)
  ifeq ($(DOLTLITE_VEC1),1)
    LIBOBJS0 += vec1.o
    OPT_FEATURE_FLAGS += -DDOLTLITE_VEC1=1
  endif
  # Also compile original btree/pager/wal with renamed symbols for ATTACH
  LIBOBJS0 += btree_orig.o pager_orig.o wal_orig.o btmutex_orig.o backup_orig.o btree_orig_api.o
  OPT_FEATURE_FLAGS += -DDOLTLITE_PROLLY=1 -DDOLTLITE_VERSION='"$(DOLTLITE_VERSION)"'
  OPT_FEATURE_FLAGS += -DDOLTLITE_ENABLE_REMOTES=$(DOLTLITE_ENABLE_REMOTES)
  OPT_FEATURE_FLAGS += -DDOLTLITE_ENABLE_CHUNK_SOURCE=$(DOLTLITE_ENABLE_CHUNK_SOURCE)
  OPT_FEATURE_FLAGS += -DMBEDTLS_THREADING_C -DMBEDTLS_THREADING_PTHREAD \
                       -DMBEDTLS_PSA_KEY_SLOT_COUNT=256
  AMALGAMATION_GEN_FLAGS += --doltlite
  ifeq ($(DOLTLITE_COVERAGE_SOURCE_MAP),1)
    AMALGAMATION_GEN_FLAGS += --source-offsets
  endif
  # Source headers and the portable BLAKE3 sources that aren't in $(SRC) but the
  # amalgamation must inline; copied into tsrc by the .target_source rule.
  # Every doltlite/prolly/chunk source and header is inlined into the
  # amalgamation, so the list is globbed rather than hand-maintained: a
  # new source added to src/ is picked up automatically. A missed entry
  # used to leave the generated engine quietly short a file.
  #
  # The remote server stays in the native build.
  DOLTLITE_TSRC_EXCLUDE = \
    $(TOP)/src/doltlite_remotesrv.c $(TOP)/src/doltlite_remotesrv.h \
    $(TOP)/src/doltlite_remotesrv_http.c $(TOP)/src/doltlite_remotesrv_int.h
  DOLTLITE_AUTH_TSRC = \
    $(wildcard $(TOP)/ext/ed25519/*.c) $(wildcard $(TOP)/ext/ed25519/*.h) \
    $(wildcard $(TOP)/ext/mbedtls/include/mbedtls/*.h) \
    $(wildcard $(TOP)/ext/mbedtls/include/psa/*.h) \
    $(wildcard $(TOP)/ext/mbedtls/library/*.c) \
    $(wildcard $(TOP)/ext/mbedtls/library/*.h)
  DOLTLITE_EXTRA_TSRC = \
    $(TOP)/src/record_codec.h \
    $(TOP)/src/btree_orig_prefix.h $(TOP)/src/btree_orig_api.h \
    $(TOP)/src/btree_orig_api.c \
    $(TOP)/ext/blake3/blake3.c $(TOP)/ext/blake3/blake3_portable.c \
    $(TOP)/ext/blake3/blake3_dispatch.c $(TOP)/ext/blake3/blake3.h \
    $(TOP)/ext/blake3/blake3_impl.h \
    $(TOP)/ext/blake3/blake3_sse2.c $(TOP)/ext/blake3/blake3_neon.c \
    $(TOP)/ext/blake3/blake3_sse41.c $(TOP)/ext/blake3/blake3_avx2.c \
    $(TOP)/ext/blake3/blake3_avx512.c \
    $(filter-out $(DOLTLITE_TSRC_EXCLUDE), \
      $(wildcard $(TOP)/src/doltlite*.c) $(wildcard $(TOP)/src/doltlite*.h) \
      $(wildcard $(TOP)/src/prolly_*.c) $(wildcard $(TOP)/src/prolly_*.h) \
      $(wildcard $(TOP)/src/chunk_*.c) $(wildcard $(TOP)/src/chunk_*.h))
  ifeq ($(DOLTLITE_PROLLY_CHECK),1)
    OPT_FEATURE_FLAGS += -DDOLTLITE_PROLLY_CHECK=1
  endif
  # The non-amalgamation build compiles individual .c files into .o's, so
  # the SHELL_OPT flags the stock sqlite3 target passes at link time never
  # reach the preprocessor. That leaves dbpage.o, stmt.o, dbstat.o, rtree.o,
  # fts3*.o as empty translation units and (worse) strips the matching
  # entries out of main.o's sqlite3BuiltinExtensions[] — so sqlite_dbpage /
  # sqlite_stmt / rtree / fts4 / bytecode / dbstat never register on a
  # doltlite connection. Promote the vtable-enable macros and
  # SQLITE_ENABLE_UNKNOWN_SQL_FUNCTION (the stock CLI registers unknown()
  # by compiling the amalgamation with SHELL_OPT). Deliberately NOT
  # propagating SHELL_OPT wholesale — it also carries behavioral flags
  # like SQLITE_DQS=0 and SQLITE_STRICT_SUBTYPE=1 that would change
  # semantics for code and tests that were written assuming the doltlite
  # default.
  OPT_FEATURE_FLAGS += \
    -DSQLITE_ENABLE_BYTECODE_VTAB \
    -DSQLITE_ENABLE_DBPAGE_VTAB \
    -DSQLITE_ENABLE_DBSTAT_VTAB \
    -DSQLITE_ENABLE_FTS4 \
    -DSQLITE_ENABLE_FTS5 \
    -DSQLITE_ENABLE_RTREE \
    -DSQLITE_ENABLE_STMTVTAB \
    -DSQLITE_ENABLE_UNKNOWN_SQL_FUNCTION
endif

# VEC1=1 compiles sqlite3Vec1Init into main.o; VEC1=0 drops vec1.o from the
# link. Without a flags stamp make reuses main.o and the link fails. Remove
# the objects when flags change: macOS /usr/bin/make is GNU 3.81 and only
# compares timestamps to one second.
DOLTLITE_FEATURE_STAMP = .doltlite-feature-flags
DOLTLITE_FEATURE_STAMP_TEXT = PROLLY=$(DOLTLITE_PROLLY) VEC1=$(DOLTLITE_VEC1) REMOTES=$(DOLTLITE_ENABLE_REMOTES) CHUNK_SOURCE=$(DOLTLITE_ENABLE_CHUNK_SOURCE) PROLLY_CHECK=$(DOLTLITE_PROLLY_CHECK)
_doltlite_feature_stamp_n := $(shell printf '%s\n' "$(DOLTLITE_FEATURE_STAMP_TEXT)" > $(DOLTLITE_FEATURE_STAMP).tmp && if cmp -s $(DOLTLITE_FEATURE_STAMP).tmp $(DOLTLITE_FEATURE_STAMP) 2>/dev/null; then rm -f $(DOLTLITE_FEATURE_STAMP).tmp; else mv $(DOLTLITE_FEATURE_STAMP).tmp $(DOLTLITE_FEATURE_STAMP) && rm -f main.o sqlite3.o; fi)
main.o sqlite3.o: $(DOLTLITE_FEATURE_STAMP)

clean-doltlite-feature-stamp:
	rm -f $(DOLTLITE_FEATURE_STAMP) $(DOLTLITE_FEATURE_STAMP).tmp
tidy: clean-doltlite-feature-stamp
clean: clean-doltlite-feature-stamp
