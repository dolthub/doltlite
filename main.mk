#!/do/not/make
# ^^^^ help out editors which guess this file's type.
###############################################################################
# This is the main makefile for sqlite. It expects to be included from
# a higher-level makefile which configures any dynamic state needed by
# this one (as documented below).
#
# Maintenance reminders:
#
#  - This file must remain devoid of GNU Make-isms.  i.e. it must be
#  POSIX Make compatible. "bmake" (BSD make) is available on most
#  Linux systems, so compatibility is relatively easy to test.  As a
#  harmless exception, this file sometimes uses $(MAKEFILE_LIST) as a
#  dependency. That var, in GNU Make, holds a list of all of the
#  makefiles currently loaded.
#
# The variables listed below must be defined before this script is
# invoked. This file will use defaults, very possibly invalid, for any
# which are not defined.
########################################################################
all:
#
# $(TOP) =
#
# The top-level directory of the source tree.  For canonical builds
# this is the directory that contains this "Makefile.in" and the
# "auto.def" script. For out-of-tree builds, this will differ from
# $(PWD).
#
TOP ?= $(PWD)
#
# $(PACKAGE_VERSION) =
#
# The MAJOR.MINOR.PATCH version number of this build.
#
PACKAGE_VERSION ?=
#
# $(B.cc) =
#
# C Compiler and options for use in building executables that will run
# on the platform that is doing the build.
#
B.cc ?= $(CC)
#
# $(T.cc) =
#
# C Compiler and options for use in building executables that will run
# on the target platform.  This is usually the same as B.cc, unless
# you are cross-compiling. It should only contain flags which are used
# by _all_ build targets.  Flags needed only by specific targets are
# defined elsewhere and applied on a per-target basis.
#
T.cc ?= $(B.cc)
#
# $(AR) =
#
# Tool used to build a static library from object files, without its
# arguments. $(AR.flags) are its flags for creating a lib.
#
AR       ?= ar
AR.flags ?= cr
#
# $(B.exe) =
#
# File extension for executables on the build platform:. .exe for
# Windows and empty everywhere else.
#
B.exe ?=
#
# $(B.dll) and $(B.lib) =
#
# The DLL resp. static library counterparts of $(B.exe).
#
B.dll ?= .so
B.lib ?= .a
#
# $(T.exe) =
#
# File extension for executables on the target platform: .exe for
# Windows and empty everywhere else.
#
T.exe ?= $(B.exe)
#
# $(T.dll) and $(T.lib) =
#
# The DLL resp. static library counterparts of $(T.exe).
#
T.dll ?= $(B.dll)
T.lib ?= $(B.lib)
#
# HAVE_TCL = 1 to enable full tcl support, else 0.
#
HAVE_TCL ?= 0
#
# $(TCLSH_CMD) =
#
# The canonical tclsh.
#
TCLSH_CMD ?= tclsh
#
# JimTCL is part of the autosetup suite and is suitable for all
# current in-tree code-generation TCL jobs, but it requires that we
# build it with non-default flags. The canonical build tree will, if
# no system-level tclsh is found, also have a ./jimsh0 binary. That
# one is a bare-bones build for the configure process, whereas we need
# to build it with another option enabled for use with the various
# code generators.
#
# JIMSH requires a leading path component, even if it's ./, so that it
# can be used as a shell command.
#
# On Windows platforms, if -DHAVE_REALPATH does not work then try
# -DHAVE__FULLPATH (note the double-underscore).
#
CFLAGS.jimsh ?= -DHAVE_REALPATH
JIMSH ?= ./jimsh$(T.exe)
#
# $(B.tclsh) =
#
# The TCL interpreter for in-tree code generation. May be either the
# in-tree JimTCL ($(JIMSH)) or the canonical TCL ($(TCLSH_CMD)). If
# it's JimTCL, it must be compiled with -DHAVE_REALPATH (Unix) or
# -DHAVE__FULLPATH (Windows) so that the Tcl function [file normalize]
# can work.
#
B.tclsh ?= $(JIMSH)

#
# Autotools-conventional vars which are (in this tree) used only by
# package installation rules and for generating sqlite3.pc (pkg-config
# data file).
#
# The following ${XYZdir} vars are provided for the sake of clients
# who expect to be able to override these using autotools-conventional
# dir name vars.
#
prefix      ?= /usr/local
datadir     ?= $(prefix)/share
mandir      ?= $(datadir)/man
includedir  ?= $(prefix)/include
exec_prefix ?= $(prefix)
bindir      ?= $(exec_prefix)/bin
libdir      ?= $(exec_prefix)/lib
# This makefile does not use any of:
# sbindir        ?= $(exec_prefix)/sbin
# sysconfdir     ?= /etc
# sharedstatedir ?= $(prefix)/com
# localstatedir  ?= /var
# runstatedir    ?= /run
# infodir        ?= $(datadir)/info
# libexecdir     ?= $(exec_prefix)/libexec
### end of autotools-compatible install dir vars

#
# $(LDFLAGS.{feature}) and $(CFLAGS.{feature}) =
#
# Linker resp. C/CPP flags required by a specific feature, e.g.
# $(LDFLAGS.pthread) or $(CFLAGS.readline).
#
# Rather that stuffing all CFLAGS and LDFLAGS into a single set, we
# break them down on a per-feature basis and expect the build targets
# to use the one(s) it needs.
#
LDFLAGS.zlib ?= -lz
LDFLAGS.math ?= -lm
LDFLAGS.rpath ?= -Wl,-rpath -Wl,$(prefix)/lib
LDFLAGS.pthread ?= -lpthread
LDFLAGS.dlopen ?= -ldl
LDFLAGS.shlib ?= -shared
LDFLAGS.rt ?= # nanosleep on some platforms
LDFLAGS.icu ?= # -licui18n -licuuc -licudata
CFLAGS.icu ?=
LDFLAGS.libsqlite3.soname ?= # see https://sqlite.org/src/forumpost/5a3b44f510df8ded
LDFLAGS.libsqlite3.os-specific ?= # see https://sqlite.org/forum/forumpost/9dfd5b8fd525a5d7
# libreadline (or a workalike):
# To activate readline in the shell: SHELL_OPT = -DHAVE_READLINE=1
LDFLAGS.readline ?= -lreadline # these vary across platforms
CFLAGS.readline ?= -I$(prefix)/include
# ^^^ When using linenoise instead of readline, do something like:
# SHELL_OPT += -DHAVE_LINENOISE=1
# CFLAGS.readline = -I$(HOME)/linenoise $(HOME)/linenoise/linenoise.c
# LDFLAGS.readline = # empty

#
#
# $(INSTALL) =
#
# Tool for installing files and directories. It must be compatible
# with conventional Unix /usr/bin/install. libtool's install-sh is
# _not_ compatible with this because it _moves_ targets during
# installation, which may break the build of targets which are built
# after others are installed.
#
# Maintenance reminder: we specifically do not strip binaries, as
# discussed in https://sqlite.org/forum/forumpost/9a67df63eda9925c.
#
INSTALL ?= install
#
# $(ENABLE_LIB_SHARED) =
#
# 1 if libsqlite3$(T.dll) should be built.
#
ENABLE_LIB_SHARED ?= 1
#
# $(ENABLE_LIB_STATIC) =
#
# 1 if libsqlite3$(T.lib) should be built. Some components,
# e.g. libtclsqlite3 and some test apps, implicitly require the static
# library and will ignore this preference.
#
ENABLE_LIB_STATIC ?= 1
#
# $(USE_AMALGAMATION)
#
# 1 if the amalgamation (sqlite3.c/h) should be built/used, otherwise
# the library is built from all of its original source files.
# Certain tools, like sqlite3$(T.exe), require the amalgamation and
# will ignore this preference.
#
USE_AMALGAMATION ?= 1
#
# $(LINK_TOOLS_DYNAMICALLY)
#
# If 1, certain binaries which typically statically link against
# libsqlite3 or its component object files will instead link against
# the DLL. The caveat is that running such builds from the source tree
# may require that the user specifically prepend "." to their
# $LD_LIBRARY_PATH so that the dynamic linker does not pick up a
# libsqlite3.so from outside the source tree. Alternately, symlinking
# the in-build-tree $(libsqlite3.DLL) to some dir in the system's
# library path will work for giving the apps access to the in-tree
# DLL.
#
LINK_TOOLS_DYNAMICALLY ?= 0
#
# $(AMALGAMATION_GEN_FLAGS) =
#
# Optional flags for the amalgamation generator.
#
AMALGAMATION_GEN_FLAGS ?= --linemacros=0
#
# EXTRA_SRC = list of C files to append as-is to the generated
# amalgamation. It should arguably be called AMALGAMATION_EXTRA_SRC
# but this older name is already in use by clients.
#
EXTRA_SRC ?=

#
# $(OPT_FEATURE_FLAGS) =
#
# Preprocessor flags for enabling and disabling specific libsqlite3
# features (-DSQLITE_OMIT*, -DSQLITE_ENABLE*). The same set of OMIT
# and ENABLE flags must be passed to the LEMON parser generator and
# the mkkeywordhash tool as well. This is normally set by the
# configure process, and passing a custom value to a
# configure-filtered Makefile may not work.
#
# When using the canonical makefile, add $(OPTIONS)=... on the make
# command line to append additional options to the
# $(OPT_FEATURE_FLAGS). Some flags, because they influence generation
# of the SQL parser, only work if the build is specifically configured
# to account for them. Adding them later, when compiling the
# amalgamation separately, may or may not work.
#
# $(OPTS)=... is another way of influencing C compilation. It is
# distinctly separate from $(OPTIONS) and $(OPT_FEATURE_FLAGS) but,
# like those, $(OPTS) applies to all invocations of $(T.cc) (and some
# invocations of $(B.cc)). The configure process does not set either
# of $(OPTIONS) or $(OPTS).
#
# The difference between $(OPT_FEATURE_FLAGS) and $(OPTS) is that the
# former is historically provided by the configure script, whereas
# $(OPTS) is intended to be provided as an argument to the make
# invocation.
#
OPT_FEATURE_FLAGS ?=
#
# $(SHELL_OPT) =
#
# CFLAGS specific to the sqlite3 CLI shell app and its close cousins.
#
SHELL_OPT ?=
#
# TCL_CONFIG_SH must, for some of the build targets, refer to a valid
# tclConfig.sh. That script will be used to populate most of the other
# TCL-related vars the build needs. The core library does not require
# TCL, but TCL is needed for running tests and certain tools, e.g.
# sqlite3_analyzer.
#
TCL_CONFIG_SH ?=
#
# The command used to run test/testrunner.tcl.  TCL_CONFIG_SH is passed
# on so that the builds which testrunner.tcl configures link against the
# same Tcl library as this build, rather than the one which belongs to
# $(TCLSH_CMD).
#
T.testrunner = TCL_CONFIG_SH="$(TCL_CONFIG_SH)" \
  $(TCLSH_CMD) $(TOP)/test/testrunner.tcl
#
# $(HAVE_WASI_SDK) =
#
# Set to 1 when building with the WASI SDK. This disables certain
# build targets. It is expected that the invoker sets $(CC), $(LD),
# and $(AR) to their counterparts from the wasi-sdk.
#
HAVE_WASI_SDK ?= 0
#
# $(ENABLE_RPATH) tells libtclsqlite3 whether to use an -rpath
# flag. By default it does for historical compatibility. In the
# canonical build configure --disable-rpath disables the use of rpath.
#
ENABLE_RPATH ?= 1

#
# ... and many, many more. Sane defaults are selected where possible.
#
# With the above-described defined, the rest of this make script will
# build the project's deliverables and testing tools.
################################################################################
all:	lint doltlite$(T.exe)

lint:
	@bash $(TOP)/test/lint_layers.sh $(TOP)/src
	@bash $(TOP)/test/lint_new_table_am.sh
	@bash $(TOP)/test/lint_new_table_am.sh --selftest
	@bash $(TOP)/test/lint_suite_finish_exit.sh
	@bash $(TOP)/test/lint_suite_finish_exit.sh --selftest
	@bash $(TOP)/test/lint_native_test_helpers.sh
	@bash $(TOP)/test/lint_native_test_helpers.sh --selftest
	@bash $(TOP)/test/lint_c_test_helpers.sh
	@bash $(TOP)/test/lint_c_test_helpers.sh --selftest
	@bash $(TOP)/test/doltlite_test_harness_test.sh
	@bash $(TOP)/test/remotesrv_test_harness_test.sh
	@bash $(TOP)/test/lint_no_raw_os_fileio.sh $(TOP)/src
	@bash $(TOP)/test/lint_ref_writers.sh $(TOP)
	@bash $(TOP)/test/lint_ref_writers.sh --selftest
	@bash $(TOP)/test/lint_sql_qualification.sh $(TOP)/src
	@bash $(TOP)/test/lint_sql_qualification.sh --selftest
	@bash $(TOP)/test/lint_export_filters.sh $(TOP)/src
	@bash $(TOP)/test/lint_orig_btree_adapter.sh $(TOP)/src
	@bash $(TOP)/test/lint_prolly_guards.sh $(TOP)/src
	@bash $(TOP)/test/lint_prolly_guards_selftest.sh
	@bash $(TOP)/test/check_testfixture_exception_inventory.sh
	@bash $(TOP)/test/check_testfixture_exception_inventory_test.sh
	@bash $(TOP)/test/dolt_oracle_upgrade_test.sh
	@bash $(TOP)/test/sql_oracle_harness_test.sh
	@bash $(TOP)/test/vc_oracle_harness_selftest.sh
	@python3 $(TOP)/test/vc_model_stress_harness_test.py
	@python3 $(TOP)/test/engine_integrity_guard_test.py
	@python3 $(TOP)/test/dolt_table_pushdown_timing_test.py
	@bash $(TOP)/test/run_lint_selftests.sh test/lint_layers_selftest.sh \
	  test/stock_oracle_harness_test.sh

########################################################################
########################################################################
# Modifying anything after this point should not be necessary for most
# builds.
########################################################################
########################################################################

#
# $(CFLAGS.env) holds the any $(CFLAGS) provided at configure- or
# make-time (the latter overriding the former).
#
# $(CFLAGS) should ideally only contain flags which are relevant for
# all binaries built for the target platform. However, many people
# like to pass it to "make" without realizing that it applies to
# dozens of deliverables, and they override core flags (like -fPIC)
# when doing so. To help work around that, we expect all core-most
# CFLAGS, e.g. -fPIC, to be set in $(CFLAGS.core). That enables people
# to pass their other CFLAGS without triggering, e.g., "recompile with
# -fPIC" errors.
#
# Historical note: the pre-3.48 build does not honor CPPFLAGS passed
# to make, so we do not do so here. Both the legacy and 3.48+ builds
# support CPPFLAGS passed at configure-time, and combines them with
# the configure-time CFLAGS.
#
CFLAGS.core ?=
CFLAGS.env  = $(CFLAGS)
T.cc += $(CFLAGS.core) $(CFLAGS.env)
T.cc += $(OPT_FEATURE_FLAGS) $(OPTS)

#
# $(LDFLAGS.configure) represents any LDFLAGS=... the client passes to
# the configure process.  The historical build enabled passing-on of
# user-provided LDFLAGS at configure-time but not make-time. That
# behavior is not possible to fully emulate here because this makefile
# is not filtered by the configure script, so we instead
# "soft-enforce" it by using a level of indirection, which clients who
# read this can (but are not advised to!) bypass by passing
# LDFLAGS.configure=... to this makefile. (We do not guaranty this
# variable name to be stable, so do not rely on that capability!)
#
# A significant difference from the legacy build:
#
# The legacy build applied such LDFLAGS to all link operations for all
# deliverables. The 3.48+ build applies them (as of this writing) more
# selectively: search this file LDFLAGS.configure to see where they're
# set.
#
LDFLAGS.configure ?=

#
# $(INSTALL) invocation for use with non-executable files.
#
INSTALL.noexec = $(INSTALL) -m 0644
# ^^^ do not use GNU-specific flags to $(INSTALL), e.g. --mode=...

#
# T.compile.gcov = gcov-specific compilation flags for the target
# platform.
#
T.compile.gcov ?=
#
# T.link.gcov = gcov-specific link flags for the target platform.
#
T.link.gcov ?=

#
# $(T.compile) = generic target platform compiler invocation,
# differing only from $(T.cc) in that it appends $(T.compile.gcov),
# which is intended for use with gcov-related flags.
#
T.compile = $(T.cc) $(T.compile.gcov)

#
# Extra CFLAGS for both the core sqlite3 components and extensions.
#
# Define -D_HAVE_SQLITE_CONFIG_H so that the code knows it
# can include the generated sqlite_cfg.h.
#
T.cc.sqlite.extras = -D_HAVE_SQLITE_CONFIG_H -DBUILD_sqlite
# Library objects only. Test binaries (T.link) can have large frames.
T.cc.sqlite.frame = -Wframe-larger-than=16384

#
# $(T.cc.sqlite) is $(T.cc) plus any flags which are desired for the
# library as a whole, but not necessarily needed for every binary. It
# will normally get initially populated with flags by the
# configure-generated makefile.
#
T.cc.sqlite ?= $(T.compile) $(T.cc.sqlite.extras) $(T.cc.sqlite.frame)

#
# $(CFLAGS.intree_includes) = -I... flags relevant specifically to
# this tree, including any subdirectories commonly needed for building
# various tools.
#
CFLAGS.intree_includes = \
    -I. -I$(TOP)/src -I$(TOP)/ext/rtree -I$(TOP)/ext/icu \
    -I$(TOP)/ext/fts3 -I$(TOP)/ext/session \
    -I$(TOP)/ext/misc
T.cc.sqlite += $(CFLAGS.intree_includes)

#
# $(T.cc.extension) = compiler invocation for loadable extensions.
#
T.cc.extension = $(T.compile) -I. -I$(TOP)/src $(T.cc.sqlite.extras) -DSQLITE_CORE

#
# $(T.link) = compiler invocation for when the target will be an
# executable for the target platform.
#
# $(T.link.gcov) = optional config-specific flags for $(T.link),
# intended for use with gcov-related flags.
#
# $(T.test.tmpdir) = scratch root for C test databases, unique per build
# directory so concurrent checkouts on one host do not share /tmp paths.
#
ifndef T.test.tmpdir
T.test.tmpdir := /tmp/dltest-$(shell printf '%s' "$(CURDIR)" | cksum | cut -d' ' -f1)
endif
T.link = $(T.compile) $(T.cc.sqlite.extras) $(CFLAGS.intree_includes) \
    $(T.link.gcov) -DDOLTLITE_TEST_TMPDIR='"$(T.test.tmpdir)"'
#
# $(T.link.shared) = $(T.link) invocation specifically for shared libraries
#
T.link.shared = $(T.link) $(LDFLAGS.shlib)

#
# $(LDFLAGS.libsqlite3) should be used with any deliverable for which
# any of the following apply:
#
#  - Results in building libsqlite3.so
#  - Compiles sqlite3.c in to an application
#  - Links with libsqlite3.a
#  - Links in either of $(LIBOBJSO) or $(LIBOBJS1)
#
# These flags are for the target build platform, not necessarily
# localhost.  i.e. it should be used with $(T.cc.sqlite) or $(T.link)
# but not $(B.cc).
#
LDFLAGS.libsqlite3 = \
  $(LDFLAGS.rpath) $(LDFLAGS.pthread) \
  $(LDFLAGS.math) $(LDFLAGS.dlopen) \
  $(LDFLAGS.zlib) $(LDFLAGS.icu) \
  $(LDFLAGS.rt) $(LDFLAGS.configure)

#
# $(install-dir.XYZ) = dirs for installation.
#
# Design note: these should arguably all be defined with surrounding
# double-quotes so that targets which have spaces in their paths will
# work, but that leads to Make treating the quotes as part of the dir
# name, which in turn leads to it never finding a matching name in the
# filesystem and always invoking ($(INSTALL) -d ...) for them. The
# moral of this story is that spaces in installation paths will break
# the install process.
#
install-dir.bin = $(DESTDIR)$(bindir)
install-dir.lib = $(DESTDIR)$(libdir)
install-dir.include = $(DESTDIR)$(includedir)
install-dir.pkgconfig = $(DESTDIR)$(libdir)/pkgconfig
install-dir.man1 = $(DESTDIR)$(mandir)/man1
install-dir.all = $(install-dir.bin) $(install-dir.include) \
  $(install-dir.lib) $(install-dir.man1) \
  $(install-dir.pkgconfig)
$(install-dir.all):
	@if [ ! -d "$@" ]; then set -x; $(INSTALL) -d "$@"; fi
# ^^^^ on some platforms, install -d fails if the target already exists.

#
# After jimsh is compiled, we run some sanity checks to ensure that
# it was built in a way compatible with this project's scripts:
#
# 1) Ensure that it was built with realpath() or _fullpath() support.
# Without that flag the [file normalize] command will always resolve
# to an empty string.
#
# 2) Ensure that it is built with -DJIM_COMPAT (which may be
# hard-coded into jimsh0.c). Without this, the [expr] command accepts
# only a single argument. (That said: the real fix for that is to
# update any scripts which still pass multiple arguments to [expr].)
#
$(JIMSH): $(TOP)/autosetup/jimsh0.c
	$(B.cc) -o $@ $(CFLAGS.jimsh) $(TOP)/autosetup/jimsh0.c
	@if [ x = "x$$($(JIMSH) -e 'file normalize $(JIMSH)' 2>/dev/null)" ]; then \
		echo "$(JIMSH) was built without -DHAVE_REALPATH or -DHAVE__FULLPATH." 1>&2; \
		exit 1; \
	fi
	@if [ x3 != "x$$($(JIMSH) -e 'expr 1 + 2' 2>/dev/null)" ]; then \
		echo "$(JIMSH) was built without -DJIM_COMPAT." 1>&2; \
		exit 1; \
	fi
distclean-jimsh:
	rm -f $(JIMSH)
distclean: distclean-jimsh

#
# $(MAKE_SANITY_CHECK) = a set of checks for various make vars which
# must be provided to this file before including it. If any are
# missing, this target fails. It does (almost) no semantic validation,
# only checks to see that appropriate vars are not empty.
#
# The dependency on $(MAKEFILE_LIST) is a GNU-make-ism but its use is
# harmless in other flavors of Make.
#
MAKE_SANITY_CHECK = .main.mk.checks
$(MAKE_SANITY_CHECK): $(MAKEFILE_LIST) $(TOP)/auto.def
	@if [ x = "x$(TOP)" ]; then echo "Missing TOP var" 1>&2; exit 1; fi
	@if [ ! -d "$(TOP)" ]; then echo "$(TOP) is not a directory" 1>&2; exit 1; fi
	@if [ ! -f "$(TOP)/auto.def" ]; then echo "$(TOP) does not appear to be the top-most source dir" 1>&2; exit 1; fi
	@if [ x = "x$(PACKAGE_VERSION)" ]; then echo "PACKAGE_VERSION must be set to the library's X.Y.Z-format version number" 1>&2; exit 1; fi
	@if [ x = "x$(B.cc)" ]; then echo "Missing B.cc var" 1>&2; exit 1; fi
	@if [ x = "x$(T.cc)" ]; then echo "Missing T.cc var" 1>&2; exit 1; fi
	@if [ x = "x$(B.tclsh)" ]; then echo "Missing B.tclsh var" 1>&2; exit 1; fi
	@if [ x = "x$(AR)" ]; then echo "Missing AR var" 1>&2; exit 1; fi
	touch $@
clean-sanity-check:
	rm -f $(MAKE_SANITY_CHECK)
clean: clean-sanity-check

#
# Object files for the SQLite library (non-amalgamation).
#
LIBOBJS0 = alter.o analyze.o attach.o auth.o \
         backup.o bitvec.o btmutex.o btree.o build.o \
         callback.o carray.o complete.o ctime.o \
         date.o dbpage.o dbstat.o delete.o \
         expr.o fault.o fkey.o \
         fts3.o fts3_aux.o fts3_expr.o fts3_hash.o fts3_icu.o \
         fts3_porter.o fts3_snippet.o fts3_tokenizer.o fts3_tokenizer1.o \
         fts3_tokenize_vtab.o \
         fts3_unicode.o fts3_unicode2.o fts3_write.o \
         fts5.o \
         func.o global.o hash.o \
         icu.o insert.o json.o legacy.o loadext.o \
         main.o malloc.o mem0.o mem1.o mem2.o mem3.o mem5.o \
         memdb.o memjournal.o \
         mutex.o mutex_noop.o mutex_unix.o mutex_w32.o \
         notify.o opcodes.o os.o os_kv.o os_unix.o os_win.o \
         pager.o parse.o pcache.o pcache1.o pragma.o prepare.o printf.o \
         random.o resolve.o rowset.o rtree.o \
         vec1.o \
         sqlite3session.o select.o sqlite3rbu.o status.o stmt.o \
         table.o threads.o tokenize.o treeview.o trigger.o \
         update.o upsert.o utf.o util.o vacuum.o \
         vdbe.o vdbeapi.o vdbeaux.o vdbeblob.o vdbemem.o vdbesort.o \
         vdbetrace.o vdbevtab.o vtab.o \
         wal.o walker.o where.o wherecode.o whereexpr.o \
         window.o
#
# Prolly engine and version-control layer (see doltlite.mk).
#
include $(TOP)/doltlite.mk

#
# DOLTLITE_SINGLE_FILE=1 compiles the SQL core, the storage engine and the
# version-control layer as one translation unit, so the compiler inlines
# across what are otherwise some 250 files. That is how the stock SQLite the
# benchmarks compare against is built.
#
# The unit is doltlite_engine.c: the amalgamation without its remote client,
# TLS and credential code. Those stay objects, along with the remote server
# the amalgamation never has, and so do BLAKE3's SIMD sources, which need
# their own -m flags. The engine's internals stay static, apart from the few
# the remote objects call (listed in tool/mksqlite3c.tcl), so the C unit
# tests, which reach into the engine, do not link in this mode.
#
DOLTLITE_SINGLE_FILE ?= 0
ifeq ($(DOLTLITE_SINGLE_FILE),1)
LIBOBJS0 := libdoltlite.single.o $(BLAKE3_SIMD_OBJS) $(DOLTLITE_REMOTE_OBJS)
endif

LIBOBJS = $(LIBOBJS0)

#
# Object files for the amalgamation.
#
LIBOBJS1 = sqlite3.o

#
# Determine the real value of LIBOBJ based on whether the amalgamation
# is enabled or not.
#
LIBOBJ = $(LIBOBJS$(USE_AMALGAMATION))
$(LIBOBJ): $(MAKE_SANITY_CHECK)

#
# All of the source code files.
#
SRC = \
  $(TOP)/src/alter.c \
  $(TOP)/src/analyze.c \
  $(TOP)/src/attach.c \
  $(TOP)/src/auth.c \
  $(TOP)/src/backup.c \
  $(TOP)/src/bitvec.c \
  $(TOP)/src/btmutex.c \
  $(TOP)/src/btree.c \
  $(TOP)/src/btree.h \
  $(TOP)/src/btreeInt.h \
  $(TOP)/src/build.c \
  $(TOP)/src/callback.c \
  $(TOP)/src/carray.c \
  $(TOP)/src/complete.c \
  ctime.c \
  $(TOP)/src/date.c \
  $(TOP)/src/dbpage.c \
  $(TOP)/src/dbstat.c \
  $(TOP)/src/delete.c \
  $(TOP)/src/expr.c \
  $(TOP)/src/fault.c \
  $(TOP)/src/fkey.c \
  $(TOP)/src/func.c \
  $(TOP)/src/global.c \
  $(TOP)/src/hash.c \
  $(TOP)/src/hash.h \
  $(TOP)/src/hwtime.h \
  $(TOP)/src/insert.c \
  $(TOP)/src/json.c \
  $(TOP)/src/legacy.c \
  $(TOP)/src/loadext.c \
  $(TOP)/src/main.c \
  $(TOP)/src/malloc.c \
  $(TOP)/src/mem0.c \
  $(TOP)/src/mem1.c \
  $(TOP)/src/mem2.c \
  $(TOP)/src/mem3.c \
  $(TOP)/src/mem5.c \
  $(TOP)/src/memdb.c \
  $(TOP)/src/memjournal.c \
  $(TOP)/src/msvc.h \
  $(TOP)/src/mutex.c \
  $(TOP)/src/mutex.h \
  $(TOP)/src/mutex_noop.c \
  $(TOP)/src/mutex_unix.c \
  $(TOP)/src/mutex_w32.c \
  $(TOP)/src/notify.c \
  $(TOP)/src/os.c \
  $(TOP)/src/os.h \
  $(TOP)/src/os_common.h \
  $(TOP)/src/os_setup.h \
  $(TOP)/src/os_kv.c \
  $(TOP)/src/os_unix.c \
  $(TOP)/src/os_win.c \
  $(TOP)/src/os_win.h \
  $(TOP)/src/pager.c \
  $(TOP)/src/pager.h \
  $(TOP)/src/parse.y \
  $(TOP)/src/pcache.c \
  $(TOP)/src/pcache.h \
  $(TOP)/src/pcache1.c \
  $(TOP)/src/pragma.c \
  pragma.h \
  $(TOP)/src/prepare.c \
  $(TOP)/src/printf.c \
  $(TOP)/src/random.c \
  $(TOP)/src/resolve.c \
  $(TOP)/src/rowset.c \
  $(TOP)/src/select.c \
  $(TOP)/src/status.c \
  $(TOP)/src/shell.c.in \
  $(TOP)/src/sqlite.h.in \
  $(TOP)/src/sqlite3ext.h \
  $(TOP)/src/sqliteInt.h \
  $(TOP)/src/sqliteLimit.h \
  $(TOP)/src/table.c \
  tclsqlite-ex.c \
  $(TOP)/src/threads.c \
  $(TOP)/src/tokenize.c \
  $(TOP)/src/treeview.c \
  $(TOP)/src/trigger.c \
  $(TOP)/src/utf.c \
  $(TOP)/src/update.c \
  $(TOP)/src/upsert.c \
  $(TOP)/src/util.c \
  $(TOP)/src/vacuum.c \
  $(TOP)/src/vdbe.c \
  $(TOP)/src/vdbe.h \
  $(TOP)/src/vdbeapi.c \
  $(TOP)/src/vdbeaux.c \
  $(TOP)/src/vdbeblob.c \
  $(TOP)/src/vdbemem.c \
  $(TOP)/src/vdbesort.c \
  $(TOP)/src/vdbetrace.c \
  $(TOP)/src/vdbevtab.c \
  $(TOP)/src/vdbeInt.h \
  $(TOP)/src/vtab.c \
  $(TOP)/src/vxworks.h \
  $(TOP)/src/wal.c \
  $(TOP)/src/wal.h \
  $(TOP)/src/walker.c \
  $(TOP)/src/where.c \
  $(TOP)/src/wherecode.c \
  $(TOP)/src/whereexpr.c \
  $(TOP)/src/whereInt.h \
  $(TOP)/src/window.c

SRC += \
  $(TOP)/src/prolly_hash.c \
  $(TOP)/src/prolly_hash.h \
  $(TOP)/src/prolly_xxhash.c \
  $(TOP)/src/prolly_xxhash.h \
  $(TOP)/src/prolly_node.c \
  $(TOP)/src/prolly_node.h \
  $(TOP)/src/prolly_cache.c \
  $(TOP)/src/prolly_cache.h \
  $(TOP)/src/chunk_index_spool.c \
  $(TOP)/src/chunk_store.c \
  $(TOP)/src/chunk_store.h \
  $(TOP)/src/chunk_store_int.h \
  $(TOP)/src/prolly_cursor.c \
  $(TOP)/src/prolly_cursor.h \
  $(TOP)/src/prolly_mutmap.c \
  $(TOP)/src/prolly_mutmap.h \
  $(TOP)/src/prolly_chunker.c \
  $(TOP)/src/prolly_chunker.h \
  $(TOP)/src/prolly_overflow.c \
  $(TOP)/src/prolly_overflow.h \
  $(TOP)/src/prolly_mutate.c \
  $(TOP)/src/prolly_mutate.h \
  $(TOP)/src/prolly_diff.c \
  $(TOP)/src/prolly_diff.h \
  $(TOP)/src/prolly_three_way_diff.c \
  $(TOP)/src/prolly_three_way_diff.h \
  $(TOP)/src/prolly_three_way_merge.c \
  $(TOP)/src/prolly_three_way_merge.h \
  $(TOP)/src/prolly_btree.c \
  $(TOP)/src/prolly_btree_open.c \
  $(TOP)/src/prolly_btree_check.c \
  $(TOP)/src/prolly_btree_catalog.c \
  $(TOP)/src/prolly_btree_catalog_serialize.c \
  $(TOP)/src/prolly_btree_catalog_stage.c \
  $(TOP)/src/prolly_btree_cursor.c \
  $(TOP)/src/prolly_btree_cursor_seek.c \
  $(TOP)/src/prolly_btree_cursor_payload.c \
  $(TOP)/src/prolly_btree_cursor_count.c \
  $(TOP)/src/prolly_btree_mutation.c \
  $(TOP)/src/prolly_btree_row.c \
  $(TOP)/src/prolly_btree_orig.c \
  $(TOP)/src/prolly_btree_state.c \
  $(TOP)/src/prolly_btree_session.c \
  $(TOP)/src/prolly_btree_txn.c \
  $(TOP)/src/prolly_btree_savepoint.c \
  $(TOP)/src/prolly_btree_txn_coord.c \
  $(TOP)/src/prolly_btree_bridge.h \
  $(TOP)/src/prolly_btree_int.h \
  $(TOP)/src/pager_shim.c \
  $(TOP)/src/pager_shim.h \
  $(TOP)/src/doltlite_backup.c \
  $(TOP)/src/sortkey.c \
  $(TOP)/src/sortkey.h

# Source code for extensions
#
SRC += \
  $(TOP)/ext/fts3/fts3.c \
  $(TOP)/ext/fts3/fts3.h \
  $(TOP)/ext/fts3/fts3Int.h \
  $(TOP)/ext/fts3/fts3_aux.c \
  $(TOP)/ext/fts3/fts3_expr.c \
  $(TOP)/ext/fts3/fts3_hash.c \
  $(TOP)/ext/fts3/fts3_hash.h \
  $(TOP)/ext/fts3/fts3_icu.c \
  $(TOP)/ext/fts3/fts3_porter.c \
  $(TOP)/ext/fts3/fts3_snippet.c \
  $(TOP)/ext/fts3/fts3_tokenizer.h \
  $(TOP)/ext/fts3/fts3_tokenizer.c \
  $(TOP)/ext/fts3/fts3_tokenizer1.c \
  $(TOP)/ext/fts3/fts3_tokenize_vtab.c \
  $(TOP)/ext/fts3/fts3_unicode.c \
  $(TOP)/ext/fts3/fts3_unicode2.c \
  $(TOP)/ext/fts3/fts3_write.c
SRC += \
  $(TOP)/ext/icu/sqliteicu.h \
  $(TOP)/ext/icu/icu.c
SRC += \
  $(TOP)/ext/rtree/rtree.h \
  $(TOP)/ext/rtree/rtree.c \
  $(TOP)/ext/rtree/geopoly.c
SRC += \
  $(TOP)/ext/vec1/vec1.c
SRC += \
  $(TOP)/ext/session/sqlite3session.c \
  $(TOP)/ext/session/sqlite3session.h
SRC += \
  $(TOP)/ext/rbu/sqlite3rbu.h \
  $(TOP)/ext/rbu/sqlite3rbu.c
SRC += \
  $(TOP)/ext/misc/stmt.c

# Generated source code files
#
SRC += \
  keywordhash.h \
  opcodes.c \
  opcodes.h \
  parse.c \
  parse.h \
  sqlite_cfg.h \
  shell.c \
  sqlite3.h

# Source code to the test files.
#
TESTSRC = \
  $(TOP)/src/test1.c \
  $(TOP)/src/test2.c \
  $(TOP)/src/test3.c \
  $(TOP)/src/test4.c \
  $(TOP)/src/test5.c \
  $(TOP)/src/test6.c \
  $(TOP)/src/test8.c \
  $(TOP)/src/test9.c \
  $(TOP)/src/test_autoext.c \
  $(TOP)/src/test_backup.c \
  $(TOP)/src/test_bestindex.c \
  $(TOP)/src/test_blob.c \
  $(TOP)/src/test_btree.c \
  $(TOP)/src/test_config.c \
  $(TOP)/src/test_delete.c \
  $(TOP)/src/test_demovfs.c \
  $(TOP)/src/test_devsym.c \
  $(TOP)/src/test_fs.c \
  $(TOP)/src/test_func.c \
  $(TOP)/src/test_hexio.c \
  $(TOP)/src/test_init.c \
  $(TOP)/src/test_intarray.c \
  $(TOP)/src/test_journal.c \
  $(TOP)/src/test_malloc.c \
  $(TOP)/src/test_md5.c \
  $(TOP)/src/test_multiplex.c \
  $(TOP)/src/test_mutex.c \
  $(TOP)/src/test_onefile.c \
  $(TOP)/src/test_osinst.c \
  $(TOP)/src/test_pcache.c \
  $(TOP)/src/test_quota.c \
  $(TOP)/src/test_rtree.c \
  $(TOP)/src/test_schema.c \
  $(TOP)/src/test_superlock.c \
  $(TOP)/src/test_syscall.c \
  $(TOP)/src/test_tclsh.c \
  $(TOP)/src/test_tclvar.c \
  $(TOP)/src/test_thread.c \
  $(TOP)/src/test_vdbecov.c \
  $(TOP)/src/test_vfs.c \
  $(TOP)/src/test_window.c \
  $(TOP)/src/test_wsd.c       \
  $(TOP)/ext/fts3/fts3_term.c \
  $(TOP)/ext/fts3/fts3_test.c  \
  $(TOP)/ext/session/test_session.c \
  $(TOP)/ext/recover/sqlite3recover.c \
  $(TOP)/ext/recover/dbdata.c \
  $(TOP)/ext/recover/test_recover.c \
  $(TOP)/ext/intck/test_intck.c  \
  $(TOP)/ext/intck/sqlite3intck.c \
  $(TOP)/ext/rbu/test_rbu.c

# Statically linked extensions
#
TESTSRC += \
  $(TOP)/ext/expert/sqlite3expert.c \
  $(TOP)/ext/expert/test_expert.c \
  $(TOP)/ext/misc/amatch.c \
  $(TOP)/ext/misc/appendvfs.c \
  $(TOP)/ext/misc/basexx.c \
  $(TOP)/ext/misc/cksumvfs.c \
  $(TOP)/ext/misc/closure.c \
  $(TOP)/ext/misc/csv.c \
  $(TOP)/ext/misc/decimal.c \
  $(TOP)/ext/misc/diskused.c \
  $(TOP)/ext/misc/eval.c \
  $(TOP)/ext/misc/explain.c \
  $(TOP)/ext/misc/fileio.c \
  $(TOP)/ext/misc/fuzzer.c \
  $(TOP)/ext/fts5/fts5_tcl.c \
  $(TOP)/ext/fts5/fts5_test_mi.c \
  $(TOP)/ext/fts5/fts5_test_tok.c \
  $(TOP)/ext/misc/ieee754.c \
  $(TOP)/ext/misc/mmapwarm.c \
  $(TOP)/ext/misc/nextchar.c \
  $(TOP)/ext/misc/normalize.c \
  $(TOP)/ext/misc/optname.c \
  $(TOP)/ext/misc/prefixes.c \
  $(TOP)/ext/misc/qpvtab.c \
  $(TOP)/ext/misc/randomjson.c \
  $(TOP)/ext/misc/regexp.c \
  $(TOP)/ext/misc/remember.c \
  $(TOP)/ext/misc/series.c \
  $(TOP)/ext/misc/spellfix.c \
  $(TOP)/ext/misc/stmtrand.c \
  $(TOP)/ext/misc/strdup.c \
  $(TOP)/ext/misc/totype.c \
  $(TOP)/ext/misc/tryeval.c \
  $(TOP)/ext/misc/unionvtab.c \
  $(TOP)/ext/misc/wholenumber.c \
  $(TOP)/ext/misc/zipfile.c \
  $(TOP)/ext/rtree/test_rtreedoc.c

# Source code to the library files needed by the test fixture
#
TESTSRC2 = \
  $(TOP)/src/attach.c \
  $(TOP)/src/backup.c \
  $(TOP)/src/bitvec.c \
  $(TOP)/src/btree.c \
  $(TOP)/src/build.c \
  $(TOP)/src/carray.c \
  ctime.c \
  $(TOP)/src/date.c \
  $(TOP)/src/dbpage.c \
  $(TOP)/src/dbstat.c \
  $(TOP)/src/expr.c \
  $(TOP)/src/func.c \
  $(TOP)/src/global.c \
  $(TOP)/src/insert.c \
  $(TOP)/src/wal.c \
  $(TOP)/src/main.c \
  $(TOP)/src/mem5.c \
  $(TOP)/src/os.c \
  $(TOP)/src/os_kv.c \
  $(TOP)/src/os_unix.c \
  $(TOP)/src/os_win.c \
  $(TOP)/src/pager.c \
  $(TOP)/src/pragma.c \
  $(TOP)/src/prepare.c \
  $(TOP)/src/printf.c \
  $(TOP)/src/random.c \
  $(TOP)/src/pcache.c \
  $(TOP)/src/pcache1.c \
  $(TOP)/src/select.c \
  $(TOP)/src/tokenize.c \
  $(TOP)/src/treeview.c \
  $(TOP)/src/utf.c \
  $(TOP)/src/util.c \
  $(TOP)/src/vdbeapi.c \
  $(TOP)/src/vdbeaux.c \
  $(TOP)/src/vdbe.c \
  $(TOP)/src/vdbemem.c \
  $(TOP)/src/vdbetrace.c \
  $(TOP)/src/vdbevtab.c \
  $(TOP)/src/where.c \
  $(TOP)/src/wherecode.c \
  $(TOP)/src/whereexpr.c \
  $(TOP)/src/window.c \
  parse.c \
  $(TOP)/ext/fts3/fts3.c \
  $(TOP)/ext/fts3/fts3_aux.c \
  $(TOP)/ext/fts3/fts3_expr.c \
  $(TOP)/ext/fts3/fts3_tokenizer.c \
  $(TOP)/ext/fts3/fts3_write.c \
  $(TOP)/ext/session/sqlite3session.c \
  $(TOP)/ext/misc/stmt.c \
  fts5.c

# Header files used by all library source files.
#
HDR = \
   $(TOP)/src/btree.h \
   $(TOP)/src/btreeInt.h \
   $(TOP)/src/hash.h \
   $(TOP)/src/hwtime.h \
   keywordhash.h \
   $(TOP)/src/msvc.h \
   $(TOP)/src/mutex.h \
   opcodes.h \
   $(TOP)/src/os.h \
   $(TOP)/src/os_common.h \
   $(TOP)/src/os_setup.h \
   $(TOP)/src/os_win.h \
   $(TOP)/src/pager.h \
   $(TOP)/src/pcache.h \
   parse.h  \
   pragma.h \
   sqlite3.h  \
   $(TOP)/src/sqlite3ext.h \
   $(TOP)/src/sqliteInt.h  \
   $(TOP)/src/sqliteLimit.h \
   $(TOP)/src/vdbe.h \
   $(TOP)/src/vdbeInt.h \
   $(TOP)/src/vxworks.h \
   $(TOP)/src/whereInt.h \
   sqlite_cfg.h
HDR += \
   $(TOP)/src/doltlite_catalog_types.h \
   $(TOP)/src/doltlite_remote.h \
   $(TOP)/src/doltlite_wasm.h \
   $(TOP)/src/record_codec.h \
   $(TOP)/src/prolly_hash.h \
   $(TOP)/src/prolly_xxhash.h \
   $(TOP)/src/prolly_node.h \
   $(TOP)/src/prolly_cache.h \
   $(TOP)/src/chunk_store.h \
   $(TOP)/src/prolly_cursor.h \
   $(TOP)/src/prolly_mutmap.h \
   $(TOP)/src/prolly_chunker.h \
   $(TOP)/src/prolly_overflow.h \
   $(TOP)/src/prolly_mutate.h \
   $(TOP)/src/prolly_diff.h \
   $(TOP)/src/prolly_three_way_diff.h \
   $(TOP)/src/prolly_three_way_merge.h \
   $(TOP)/src/pager_shim.h \
   $(TOP)/src/sortkey.h
# Reminder: sqlite_cfg.h is typically created by the configure script

# Header files used by extensions
#
EXTHDR += \
  $(TOP)/ext/fts3/fts3.h \
  $(TOP)/ext/fts3/fts3Int.h \
  $(TOP)/ext/fts3/fts3_hash.h \
  $(TOP)/ext/fts3/fts3_tokenizer.h
EXTHDR += \
  $(TOP)/ext/rtree/rtree.h \
  $(TOP)/ext/rtree/geopoly.c
EXTHDR += \
  $(TOP)/ext/icu/sqliteicu.h
EXTHDR += \
  $(TOP)/ext/rtree/sqlite3rtree.h

#
# Executables needed for testing
#
TESTPROGS = \
  testfixture$(T.exe) \
  sqlite3$(T.exe) \
  sqldiff$(T.exe) \
  dbhash$(T.exe) \
  sqltclsh$(T.exe)

# Databases containing fuzzer test cases
#
FUZZDATA = \
  $(TOP)/test/fuzzdata1.db \
  $(TOP)/test/fuzzdata2.db \
  $(TOP)/test/fuzzdata3.db \
  $(TOP)/test/fuzzdata4.db \
  $(TOP)/test/fuzzdata5.db \
  $(TOP)/test/fuzzdata6.db \
  $(TOP)/test/fuzzdata7.db \
  $(TOP)/test/fuzzdata8.db

#
# Standard options to testfixture
#
TESTOPTS = --verbose=file --output=test-out.txt

FUZZERSHELL_OPT =
FUZZCHECK_OPT += -I$(TOP)/test
FUZZCHECK_OPT += -I$(TOP)/ext/recover
FUZZCHECK_OPT += \
  -DSQLITE_OSS_FUZZ \
  -DSQLITE_DECIMAL_MAX_DIGIT=1000 \
  -DSQLITE_ENABLE_BYTECODE_VTAB \
  -DSQLITE_ENABLE_CARRAY \
  -DSQLITE_ENABLE_DBPAGE_VTAB \
  -DSQLITE_ENABLE_DBSTAT_VTAB \
  -DSQLITE_ENABLE_DESERIALIZE \
  -DSQLITE_ENABLE_EXPLAIN_COMMENTS \
  -DSQLITE_ENABLE_FTS3_PARENTHESIS \
  -DSQLITE_ENABLE_FTS4 \
  -DSQLITE_ENABLE_FTS5 \
  -DSQLITE_ENABLE_GEOPOLY \
  -DSQLITE_ENABLE_MATH_FUNCTIONS \
  -DSQLITE_ENABLE_MEMSYS5 \
  -DSQLITE_ENABLE_NORMALIZE \
  -DSQLITE_ENABLE_OFFSET_SQL_FUNC \
  -DSQLITE_ENABLE_PERCENTILE \
  -DSQLITE_ENABLE_PREUPDATE_HOOK \
  -DSQLITE_ENABLE_RTREE \
  -DSQLITE_ENABLE_SESSION \
  -DSQLITE_ENABLE_STMTVTAB \
  -DSQLITE_ENABLE_UNKNOWN_SQL_FUNCTION \
  -DSQLITE_ENABLE_STAT4 \
  -DSQLITE_ENABLE_STMT_SCANSTATUS \
  -DSQLITE_JSON_MAX_DEPTH=500 \
  -DSQLITE_MAX_MEMORY=50000000 \
  -DSQLITE_MAX_MMAP_SIZE=0 \
  -DSQLITE_OMIT_LOAD_EXTENSION \
  -DSQLITE_PRINTF_PRECISION_LIMIT=1000 \
  -DSQLITE_PRIVATE="" \
  -DSQLITE_STRICT_SUBTYPE=1 \
  -DSQLITE_STATIC_RANDOMJSON

FUZZCHECK_SRC = sqlite3.c \
   $(TOP)/test/fuzzcheck.c \
   $(TOP)/test/ossfuzz.c \
   $(TOP)/test/fuzzinvariants.c \
   $(TOP)/ext/recover/dbdata.c \
   $(TOP)/ext/recover/sqlite3recover.c \
   $(TOP)/test/vt02.c \
   $(TOP)/ext/misc/base64.c \
   $(TOP)/ext/misc/base85.c \
   $(TOP)/ext/misc/completion.c \
   $(TOP)/ext/misc/decimal.c \
   $(TOP)/ext/misc/diskused.c \
   $(TOP)/ext/misc/ieee754.c \
   $(TOP)/ext/misc/randomjson.c \
   $(TOP)/ext/misc/regexp.c \
   $(TOP)/ext/misc/series.c \
   $(TOP)/ext/misc/shathree.c \
   $(TOP)/ext/misc/sha1.c \
   $(TOP)/ext/misc/stmtrand.c \
   $(TOP)/ext/misc/strdup.c

FUZZCHECK_DEP = sqlite3.h
DBFUZZ_OPT =
ST_OPT = -DSQLITE_OS_KV_OPTIONAL

$(TCLSH_CMD):
has_tclsh84:
	sh $(TOP)/tool/cktclsh.sh 8.4 $(TCLSH_CMD)
	touch has_tclsh84

has_tclsh85:
	sh $(TOP)/tool/cktclsh.sh 8.5 $(TCLSH_CMD)
	touch has_tclsh85

#
# $(T.tcl.env.sh) is a shell script intended for source'ing to set
# various TCL config info in the current shell context:
#
# - All info exported by tclConfig.sh
#
# - TCLLIBDIR = the first entry from TCL's $auto_path which refers to
#   an existing dir, then append /sqlite3 to it. If TCLLIBDIR is
#   provided via the environment, that value is used instead.
#
# Maintenance reminder: the ./ at the start of the name is required or /bin/sh
# refuses to source it:
#
#   . .tclenv.sh    ==> .tclenv.sh: not found
#   . ./.tclenv.sh  ==> fine
#
# It took half an hour to figure that out.
#
T.tcl.env.sh = ./.tclenv.sh
$(T.tcl.env.sh): $(TCLSH_CMD) $(TCL_CONFIG_SH) $(MAKEFILE_LIST)
	@if [ x = "x$(TCL_CONFIG_SH)" ]; then \
		echo 'TCL_CONFIG_SH must be set to point to a "tclConfig.sh"' 1>&2; exit 1; \
	fi; \
	if [ x != "x$(TCLLIBDIR)" ]; then \
		echo "# generated by main.mk"; \
		echo TCLLIBDIR="$(TCLLIBDIR)"; \
	else \
		ld= ; \
		for d in `echo "puts stdout \\$$auto_path" | $(TCLSH_CMD)`; do \
			if [ -d "$$d" ]; then ld=$$d; break; fi; \
		done; \
		if [ x = "x$$ld" ]; then echo "Cannot determine TCLLIBDIR" 1>&2; exit 1; fi; \
		echo "# generated by main.mk"; \
		echo "TCLLIBDIR=$$ld/sqlite3$(PACKAGE_VERSION)"; \
	fi > $@; \
	echo ". \"$(TCL_CONFIG_SH)\" || exit \$$?" >> $@; \
	echo "Created $@"

#
# $(T.tcl.env.source) is shell code to be run as part of any
# compilation or link step which requires vars from
# $(TCL_CONFIG_SH). All targets which use this should also have a
# dependency on $(T.tcl.env.sh).
#
T.tcl.env.source = . $(T.tcl.env.sh) || exit $$?

#
# $(T.compile.tcl) and $(T.link.tcl) are TCL-specific counterparts for
# $(T.compile) and $(T.link) which first invoke
# $(T.tcl.env.source). Any targets which used them must have a
# dependency on $(T.tcl.env.sh)
#
# -DBUILD_sqlite is required for cross-compilation on Unix-on-Windows
# environments: https://sqlite.org/forum/forumpost/fe9e99eb27c8c2ba
#
T.compile.tcl = $(T.tcl.env.source); $(T.compile) $(CFLAGS.intree_includes) -DBUILD_sqlite
T.link.tcl = $(T.tcl.env.source); $(T.link)

#
# This target creates a directory named "tsrc" and fills it with
# copies of all of the C source code and header files needed to
# build on the target system.  Some of the C source code and header
# files are automatically generated.  This target takes care of
# all that automatic generation.
#
# DOLTLITE_EXTRA_TSRC is copied into tsrc below, so it must also be a
# prerequisite: without it, editing a doltlite/prolly/chunk source leaves
# the amalgamation stale, and every amalgamation consumer (testfixture
# above all) silently tests the previously generated engine.
.target_source: $(MAKE_SANITY_CHECK) $(SRC) $(DOLTLITE_EXTRA_TSRC) \
    $(DOLTLITE_AUTH_TSRC) \
    $(TOP)/tool/vdbe-compress.tcl fts5.c $(B.tclsh)
	rm -rf tsrc
	mkdir tsrc
	cp -f $(SRC) tsrc
	$(if $(DOLTLITE_EXTRA_TSRC),cp -f $(DOLTLITE_EXTRA_TSRC) tsrc)
	$(if $(DOLTLITE_AUTH_TSRC),mkdir -p tsrc/ed25519 tsrc/mbedtls tsrc/psa tsrc/mbedtls_library)
	$(if $(DOLTLITE_AUTH_TSRC),cp -f $(TOP)/ext/ed25519/*.c $(TOP)/ext/ed25519/*.h tsrc/ed25519)
	$(if $(DOLTLITE_AUTH_TSRC),cp -f $(TOP)/ext/mbedtls/include/mbedtls/*.h tsrc/mbedtls)
	$(if $(DOLTLITE_AUTH_TSRC),cp -f $(TOP)/ext/mbedtls/include/psa/*.h tsrc/psa)
	$(if $(DOLTLITE_AUTH_TSRC),cp -f $(TOP)/ext/mbedtls/library/*.c $(TOP)/ext/mbedtls/library/*.h tsrc/mbedtls_library)
	rm -f tsrc/sqlite.h.in tsrc/parse.y
	$(B.tclsh) $(TOP)/tool/vdbe-compress.tcl $(OPTS) <tsrc/vdbe.c >vdbe.new
	mv -f vdbe.new tsrc/vdbe.c
	cp fts5.c fts5.h tsrc
	touch .target_source

#
# libsqlite3.DLL.basename = the base name of the resulting DLL. This
# is typically libsqlite3 but varies wildly on Unix-like Windows
# environments (msys, cygwin, and friends). Conversely, the base name
# of the static library ($(libsqlite3.LIB)) is constant on all tested
# platforms.
#
libsqlite3.DLL.basename ?= libsqlite3
#
# libsqlite3.DLL => the DLL library
#
libsqlite3.DLL = $(libsqlite3.DLL.basename)$(T.dll)
#
# libsqlite3.out.implib => "import library" file generated by the
# --out-implib linker flag. Not commonly used on Unix systems but is
# on the Windows-side Unix-esque environments and typically has a
# value of "libsqlite3.dll.a". It is expected to match the filename,
# if any, provided by the -Wl,--out-implib,FILENAME flag.
#
libsqlite3.out.implib ?=
#
# libsqlite3.LIB => the static library
#
libsqlite3.LIB = libsqlite3$(T.lib)

#
# libsqlite3.DLL.install-rules => the suffix of the symoblic name of
# the makefile rules for installing the DLL. Must be one of
# (unix-generic, msys, mingw, cygwin, darwin) and a target named
# install-dll-THATNAME is responsible for DLL installation.
libsqlite3.DLL.install-rules ?= unix-generic

# Rules to build the LEMON compiler generator
#
lemon$(B.exe): $(MAKE_SANITY_CHECK) $(TOP)/tool/lemon.c $(TOP)/tool/lempar.c
	$(B.cc) -o $@ $(TOP)/tool/lemon.c
	cp $(TOP)/tool/lempar.c .

# Rules to build the program that generates the source-id
#
mksourceid$(B.exe): $(MAKE_SANITY_CHECK) $(TOP)/tool/mksourceid.c
	$(B.cc) -o $@ $(TOP)/tool/mksourceid.c

sqlite3.h: $(MAKE_SANITY_CHECK) $(TOP)/src/sqlite.h.in \
    $(TOP)/manifest mksourceid$(B.exe) \
		$(TOP)/VERSION $(B.tclsh)
	$(B.tclsh) $(TOP)/tool/mksqlite3h.tcl $(TOP) -o sqlite3.h

# doltlite.h is the same content as sqlite3.h under our preferred name.
# Generated alongside the SQLite header so source builds and installed
# packages expose the same include path (#include "doltlite.h").
doltlite.h: sqlite3.h
	cp sqlite3.h doltlite.h

sqlite3.c:	.target_source sqlite3.h $(TOP)/tool/mksqlite3c.tcl src-verify$(B.exe) \
		$(B.tclsh) $(EXTRA_SRC)
	$(B.tclsh) $(TOP)/tool/mksqlite3c.tcl $(AMALGAMATION_GEN_FLAGS) $(EXTRA_SRC)
	cp tsrc/sqlite3ext.h .
	cp $(TOP)/ext/session/sqlite3session.h .

sqlite3r.h: sqlite3.h $(B.tclsh)
	$(B.tclsh) $(TOP)/tool/mksqlite3h.tcl $(TOP) --enable-recover -o sqlite3r.h

sqlite3r.c: sqlite3.c sqlite3r.h $(B.tclsh)
	cp $(TOP)/ext/recover/sqlite3recover.c tsrc/
	cp $(TOP)/ext/recover/sqlite3recover.h tsrc/
	cp $(TOP)/ext/recover/dbdata.c tsrc/
	$(B.tclsh) $(TOP)/tool/mksqlite3c.tcl --enable-recover $(AMALGAMATION_GEN_FLAGS) $(EXTRA_SRC)

sqlite3ext.h: .target_source
	cp tsrc/sqlite3ext.h .

# Rules to build individual *.o files from generated *.c files. This
# applies to:
#
#     parse.o
#     opcodes.o
#
DEPS_OBJ_COMMON = $(MAKE_SANITY_CHECK) $(HDR) \
  $(TOP)/src/doltlite_internal.h $(TOP)/src/prolly_btree_bridge.h \
  $(TOP)/src/prolly_btree_int.h
parse.o:	parse.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c parse.c

opcodes.o:	opcodes.c
	$(T.cc.sqlite) -c opcodes.c

# Rules to build individual *.o files from files in the src directory.
#
alter.o:	$(TOP)/src/alter.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/alter.c

analyze.o:	$(TOP)/src/analyze.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/analyze.c

attach.o:	$(TOP)/src/attach.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/attach.c

auth.o:	$(TOP)/src/auth.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/auth.c

backup.o:	$(TOP)/src/backup.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/backup.c

bitvec.o:	$(TOP)/src/bitvec.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/bitvec.c

btmutex.o:	$(TOP)/src/btmutex.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/btmutex.c

btree.o:	$(TOP)/src/btree.c $(DEPS_OBJ_COMMON) $(TOP)/src/pager.h
	$(T.cc.sqlite) -c $(TOP)/src/btree.c

prolly_hash.o:	$(TOP)/src/prolly_hash.c $(DEPS_OBJ_COMMON) \
		$(TOP)/ext/blake3/blake3.h
	$(T.cc.sqlite) -I$(TOP)/ext/blake3 -c $(TOP)/src/prolly_hash.c

prolly_xxhash.o:	$(TOP)/src/prolly_xxhash.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/prolly_xxhash.c

doltlite_creds.o:	$(TOP)/src/doltlite_creds.c \
		$(TOP)/src/doltlite_parse.h $(DEPS_OBJ_COMMON) \
		$(TOP)/ext/ed25519/ed25519.h
	$(T.cc.sqlite) -I$(TOP)/ext/ed25519 -c $(TOP)/src/doltlite_creds.c

doltlite_tls.o:	$(TOP)/src/doltlite_tls.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -I$(TOP)/ext/mbedtls/include -c $(TOP)/src/doltlite_tls.c

ed25519_%.o:	$(TOP)/ext/ed25519/%.c
	$(T.compile) -Wno-declaration-after-statement -I$(TOP)/ext/ed25519 -c $< -o $@

mbedtls_%.o:	$(TOP)/ext/mbedtls/library/%.c
	$(T.compile) -Wno-declaration-after-statement -Wno-frame-larger-than \
		-I$(TOP)/ext/mbedtls/include -c $< -o $@

# Vendored BLAKE3 sources use C99 mid-block declarations that the
# rest of doltlite's tree bans via -Wdeclaration-after-statement.
# Disable that warning for the blake3/ ext sources only.
BLAKE3_CFLAGS = -Wno-declaration-after-statement -Wno-frame-larger-than \
		-I$(TOP)/ext/blake3

blake3.o:	$(TOP)/ext/blake3/blake3.c $(TOP)/ext/blake3/blake3.h \
		$(TOP)/ext/blake3/blake3_impl.h
	$(T.cc.sqlite) $(BLAKE3_CFLAGS) -c $(TOP)/ext/blake3/blake3.c

blake3_portable.o:	$(TOP)/ext/blake3/blake3_portable.c \
		$(TOP)/ext/blake3/blake3.h \
		$(TOP)/ext/blake3/blake3_impl.h
	$(T.cc.sqlite) $(BLAKE3_CFLAGS) -c $(TOP)/ext/blake3/blake3_portable.c

blake3_dispatch.o:	$(TOP)/ext/blake3/blake3_dispatch.c \
		$(TOP)/ext/blake3/blake3.h \
		$(TOP)/ext/blake3/blake3_impl.h
	$(T.cc.sqlite) $(BLAKE3_CFLAGS) -c $(TOP)/ext/blake3/blake3_dispatch.c

# BLAKE3 SIMD source files. Each needs its own -m flag so the
# corresponding intrinsics header is enabled even when the rest of
# the tree is compiled with a baseline ISA. The dispatcher only calls
# these at runtime when the host CPU advertises support, so it's safe
# to compile them unconditionally on x86_64.
blake3_sse2.o:	$(TOP)/ext/blake3/blake3_sse2.c \
		$(TOP)/ext/blake3/blake3.h \
		$(TOP)/ext/blake3/blake3_impl.h
	$(T.cc.sqlite) $(BLAKE3_CFLAGS) -msse2 -c $(TOP)/ext/blake3/blake3_sse2.c

blake3_sse41.o:	$(TOP)/ext/blake3/blake3_sse41.c \
		$(TOP)/ext/blake3/blake3.h \
		$(TOP)/ext/blake3/blake3_impl.h
	$(T.cc.sqlite) $(BLAKE3_CFLAGS) -msse4.1 -c $(TOP)/ext/blake3/blake3_sse41.c

blake3_avx2.o:	$(TOP)/ext/blake3/blake3_avx2.c \
		$(TOP)/ext/blake3/blake3.h \
		$(TOP)/ext/blake3/blake3_impl.h
	$(T.cc.sqlite) $(BLAKE3_CFLAGS) -mavx2 -c $(TOP)/ext/blake3/blake3_avx2.c

blake3_avx512.o:	$(TOP)/ext/blake3/blake3_avx512.c \
		$(TOP)/ext/blake3/blake3.h \
		$(TOP)/ext/blake3/blake3_impl.h
	$(T.cc.sqlite) $(BLAKE3_CFLAGS) -mavx512f -mavx512vl -c $(TOP)/ext/blake3/blake3_avx512.c

# NEON is part of the AArch64 baseline, so no extra -m flag is needed.
blake3_neon.o:	$(TOP)/ext/blake3/blake3_neon.c \
		$(TOP)/ext/blake3/blake3.h \
		$(TOP)/ext/blake3/blake3_impl.h
	$(T.cc.sqlite) $(BLAKE3_CFLAGS) -c $(TOP)/ext/blake3/blake3_neon.c

prolly_hashset.o:	$(TOP)/src/prolly_hashset.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/prolly_hashset.c

prolly_node.o:	$(TOP)/src/prolly_node.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/prolly_node.c

prolly_cache.o:	$(TOP)/src/prolly_cache.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/prolly_cache.c

chunk_store.o:	$(TOP)/src/chunk_store.c $(TOP)/src/chunk_store_int.h $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/chunk_store.c

chunk_store_io.o:	$(TOP)/src/chunk_store_io.c $(TOP)/src/chunk_store_int.h $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/chunk_store_io.c

chunk_store_copy.o:	$(TOP)/src/chunk_store_copy.c $(TOP)/src/chunk_store_int.h $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/chunk_store_copy.c

chunk_store_lock.o:	$(TOP)/src/chunk_store_lock.c $(TOP)/src/chunk_store_int.h $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/chunk_store_lock.c

chunk_store_replace.o:	$(TOP)/src/chunk_store_replace.c $(TOP)/src/chunk_store_int.h $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/chunk_store_replace.c

chunk_store_refs_api.o:	$(TOP)/src/chunk_store_refs_api.c $(TOP)/src/chunk_store_int.h $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/chunk_store_refs_api.c

chunk_store_commit.o:	$(TOP)/src/chunk_store_commit.c $(TOP)/src/chunk_store_int.h $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/chunk_store_commit.c

chunk_wal.o:	$(TOP)/src/chunk_wal.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/chunk_wal.c

chunk_refs.o:	$(TOP)/src/chunk_refs.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/chunk_refs.c

chunk_segments.o:	$(TOP)/src/chunk_segments.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/chunk_segments.c

chunk_index_spool.o:	$(TOP)/src/chunk_index_spool.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/chunk_index_spool.c

chunk_index.o:	$(TOP)/src/chunk_index.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/chunk_index.c

chunk_staging.o:	$(TOP)/src/chunk_staging.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/chunk_staging.c

chunk_file.o:	$(TOP)/src/chunk_file.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/chunk_file.c

prolly_cursor.o:	$(TOP)/src/prolly_cursor.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/prolly_cursor.c

prolly_mutmap.o:	$(TOP)/src/prolly_mutmap.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/prolly_mutmap.c

prolly_chunker.o:	$(TOP)/src/prolly_chunker.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/prolly_chunker.c

prolly_mutate.o:	$(TOP)/src/prolly_mutate.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/prolly_mutate.c

prolly_check.o:	$(TOP)/src/prolly_check.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/prolly_check.c

prolly_overflow.o:	$(TOP)/src/prolly_overflow.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/prolly_overflow.c

prolly_diff.o:	$(TOP)/src/prolly_diff.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/prolly_diff.c

prolly_three_way_diff.o:	$(TOP)/src/prolly_three_way_diff.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/prolly_three_way_diff.c

prolly_three_way_merge.o:	$(TOP)/src/prolly_three_way_merge.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/prolly_three_way_merge.c

prolly_btree.o:	$(TOP)/src/prolly_btree.c $(TOP)/src/prolly_btree_int.h $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/prolly_btree.c

prolly_btree_open.o:	$(TOP)/src/prolly_btree_open.c $(TOP)/src/prolly_btree_int.h $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/prolly_btree_open.c

prolly_btree_check.o:	$(TOP)/src/prolly_btree_check.c $(TOP)/src/prolly_btree_int.h $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/prolly_btree_check.c

prolly_btree_catalog.o:	$(TOP)/src/prolly_btree_catalog.c $(TOP)/src/prolly_btree_int.h $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/prolly_btree_catalog.c

prolly_btree_catalog_serialize.o:	$(TOP)/src/prolly_btree_catalog_serialize.c $(TOP)/src/prolly_btree_int.h $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/prolly_btree_catalog_serialize.c

prolly_btree_catalog_stage.o:	$(TOP)/src/prolly_btree_catalog_stage.c $(TOP)/src/prolly_btree_int.h $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/prolly_btree_catalog_stage.c

prolly_btree_cursor.o:	$(TOP)/src/prolly_btree_cursor.c $(TOP)/src/prolly_btree_int.h $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/prolly_btree_cursor.c

prolly_btree_cursor_seek.o:	$(TOP)/src/prolly_btree_cursor_seek.c $(TOP)/src/prolly_btree_int.h $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/prolly_btree_cursor_seek.c

prolly_btree_cursor_count.o:$(TOP)/src/prolly_btree_cursor_count.c $(TOP)/src/prolly_btree_int.h $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/prolly_btree_cursor_count.c

prolly_btree_cursor_payload.o:	$(TOP)/src/prolly_btree_cursor_payload.c $(TOP)/src/prolly_btree_int.h $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/prolly_btree_cursor_payload.c


prolly_btree_mutation.o:	$(TOP)/src/prolly_btree_mutation.c $(TOP)/src/prolly_btree_int.h $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/prolly_btree_mutation.c

prolly_btree_row.o:	$(TOP)/src/prolly_btree_row.c $(TOP)/src/prolly_btree_int.h $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/prolly_btree_row.c

prolly_btree_orig.o:	$(TOP)/src/prolly_btree_orig.c $(TOP)/src/prolly_btree_int.h $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/prolly_btree_orig.c

prolly_btree_state.o:	$(TOP)/src/prolly_btree_state.c $(TOP)/src/prolly_btree_int.h $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/prolly_btree_state.c

prolly_btree_session.o:	$(TOP)/src/prolly_btree_session.c $(TOP)/src/prolly_btree_int.h $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/prolly_btree_session.c

prolly_btree_txn.o:	$(TOP)/src/prolly_btree_txn.c $(TOP)/src/prolly_btree_int.h $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/prolly_btree_txn.c

prolly_btree_savepoint.o:	$(TOP)/src/prolly_btree_savepoint.c $(TOP)/src/prolly_btree_int.h $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/prolly_btree_savepoint.c

prolly_btree_txn_coord.o:	$(TOP)/src/prolly_btree_txn_coord.c $(TOP)/src/prolly_btree_int.h $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/prolly_btree_txn_coord.c

doltlite_chunk_source.o:	$(TOP)/src/doltlite_chunk_source.c $(TOP)/src/prolly_btree_int.h $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_chunk_source.c

pager_shim.o:	$(TOP)/src/pager_shim.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/pager_shim.c

doltlite_backup.o:	$(TOP)/src/doltlite_backup.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_backup.c

btree_orig.o:	$(TOP)/src/btree_orig.c $(TOP)/src/btree_orig_prefix.h $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/btree_orig.c

pager_orig.o:	$(TOP)/src/pager_orig.c $(TOP)/src/btree_orig_prefix.h $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/pager_orig.c

wal_orig.o:	$(TOP)/src/wal_orig.c $(TOP)/src/btree_orig_prefix.h $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/wal_orig.c

btmutex_orig.o:	$(TOP)/src/btmutex_orig.c $(TOP)/src/btree_orig_prefix.h $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/btmutex_orig.c

backup_orig.o:	$(TOP)/src/backup_orig.c $(TOP)/src/btree_orig_prefix.h $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/backup_orig.c

btree_orig_api.o:	$(TOP)/src/btree_orig_api.c $(TOP)/src/btree_orig_api.h $(TOP)/src/btree_orig_prefix.h $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/btree_orig_api.c

sortkey.o:	$(TOP)/src/sortkey.c $(TOP)/src/sortkey.h $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/sortkey.c

doltlite.o:	$(TOP)/src/doltlite.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite.c

doltlite_core.o:	$(TOP)/src/doltlite_core.c $(TOP)/src/doltlite_test_hooks.h $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_core.c

doltlite_cmd.o:	$(TOP)/src/doltlite_cmd.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_cmd.c

doltlite_add.o:	$(TOP)/src/doltlite_add.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_add.c

doltlite_clean.o:	$(TOP)/src/doltlite_clean.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_clean.c

doltlite_commit_cmd.o:	$(TOP)/src/doltlite_commit_cmd.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_commit_cmd.c

doltlite_sign.o:	$(TOP)/src/doltlite_sign.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_sign.c

doltlite_reset.o:	$(TOP)/src/doltlite_reset.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_reset.c

doltlite_merge_cmd.o:	$(TOP)/src/doltlite_merge_cmd.c $(TOP)/src/doltlite_merge_int.h $(TOP)/src/doltlite_test_hooks.h $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_merge_cmd.c

doltlite_merge_working.o:	$(TOP)/src/doltlite_merge_working.c $(TOP)/src/doltlite_merge_int.h $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_merge_working.c

doltlite_cherry_pick.o:	$(TOP)/src/doltlite_cherry_pick.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_cherry_pick.c

doltlite_revert.o:	$(TOP)/src/doltlite_revert.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_revert.c

doltlite_rebase_plan.o:	$(TOP)/src/doltlite_rebase_plan.c $(TOP)/src/doltlite_rebase_int.h $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_rebase_plan.c

doltlite_rebase_replay.o:	$(TOP)/src/doltlite_rebase_replay.c $(TOP)/src/doltlite_rebase_int.h $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_rebase_replay.c

doltlite_rebase.o:	$(TOP)/src/doltlite_rebase.c $(TOP)/src/doltlite_rebase_int.h $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_rebase.c

doltlite_config.o:	$(TOP)/src/doltlite_config.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_config.c

doltlite_commit.o:	$(TOP)/src/doltlite_commit.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_commit.c

doltlite_log.o:	$(TOP)/src/doltlite_log.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_log.c

doltlite_commit_ancestors.o:	$(TOP)/src/doltlite_commit_ancestors.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_commit_ancestors.c

doltlite_status.o:	$(TOP)/src/doltlite_status.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_status.c

doltlite_ref.o:	$(TOP)/src/doltlite_ref.c \
		$(TOP)/src/doltlite_parse.h $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_ref.c

doltlite_diff.o:	$(TOP)/src/doltlite_diff.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_diff.c

doltlite_branch.o:	$(TOP)/src/doltlite_branch.c $(TOP)/src/doltlite_branch_int.h $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_branch.c

doltlite_branches.o:	$(TOP)/src/doltlite_branches.c $(TOP)/src/doltlite_branch_int.h $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_branches.c

doltlite_checkout.o:	$(TOP)/src/doltlite_checkout.c $(TOP)/src/doltlite_branch_int.h $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_checkout.c

doltlite_checkout_dot.o:	$(TOP)/src/doltlite_checkout_dot.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_checkout_dot.c

doltlite_tag.o:	$(TOP)/src/doltlite_tag.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_tag.c

doltlite_ancestor.o:	$(TOP)/src/doltlite_ancestor.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_ancestor.c

doltlite_conflicts.o:	$(TOP)/src/doltlite_conflicts.c $(TOP)/src/doltlite_conflicts_int.h $(TOP)/src/doltlite_merge_int.h $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_conflicts.c

doltlite_conflicts_resolve.o:	$(TOP)/src/doltlite_conflicts_resolve.c $(TOP)/src/doltlite_conflicts_int.h $(TOP)/src/doltlite_merge_int.h $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_conflicts_resolve.c

doltlite_framed.o:	$(TOP)/src/doltlite_framed.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_framed.c

doltlite_vtab_util.o:	$(TOP)/src/doltlite_vtab_util.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_vtab_util.c

doltlite_gc.o:	$(TOP)/src/doltlite_gc.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_gc.c

doltlite_chunk_walk.o:	$(TOP)/src/doltlite_chunk_walk.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_chunk_walk.c

doltlite_diff_table.o:	$(TOP)/src/doltlite_diff_table.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_diff_table.c

doltlite_workspace.o:	$(TOP)/src/doltlite_workspace.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_workspace.c

doltlite_history.o:	$(TOP)/src/doltlite_history.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_history.c

doltlite_at.o:	$(TOP)/src/doltlite_at.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_at.c

doltlite_blame.o:	$(TOP)/src/doltlite_blame.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_blame.c

doltlite_schema_diff.o:	$(TOP)/src/doltlite_schema_diff.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_schema_diff.c

doltlite_merge_status.o:	$(TOP)/src/doltlite_merge_status.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_merge_status.c

doltlite_dump.o: $(TOP)/src/doltlite_dump.c $(TOP)/src/doltlite_export_int.h $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_dump.c

doltlite_patch_schema.o:	$(TOP)/src/doltlite_patch_schema.c $(TOP)/src/doltlite_patch_int.h $(TOP)/src/doltlite_export_int.h $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_patch_schema.c

doltlite_patch.o:	$(TOP)/src/doltlite_patch.c $(TOP)/src/doltlite_patch_int.h $(TOP)/src/doltlite_export_int.h $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_patch.c

doltlite_schemas.o:	$(TOP)/src/doltlite_schemas.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_schemas.c

doltlite_diff_stat.o:	$(TOP)/src/doltlite_diff_stat.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_diff_stat.c

doltlite_dbpage.o:	$(TOP)/src/doltlite_dbpage.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_dbpage.c

doltlite_record.o:	$(TOP)/src/doltlite_record.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_record.c

doltlite_ignore.o:	$(TOP)/src/doltlite_ignore.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_ignore.c

doltlite_docs.o:	$(TOP)/src/doltlite_docs.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_docs.c

doltlite_nonlocal.o:	$(TOP)/src/doltlite_nonlocal.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_nonlocal.c

doltlite_engine_stats.o:	$(TOP)/src/doltlite_engine_stats.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_engine_stats.c

doltlite_tests.o:	$(TOP)/src/doltlite_tests.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_tests.c

doltlite_hashof.o:	$(TOP)/src/doltlite_hashof.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_hashof.c

doltlite_constraint_violations.o:	$(TOP)/src/doltlite_constraint_violations.c $(TOP)/src/doltlite_test_hooks.h $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_constraint_violations.c

doltlite_verify_constraints.o:	$(TOP)/src/doltlite_verify_constraints.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_verify_constraints.c

doltlite_merge_constraints.o:	$(TOP)/src/doltlite_merge_constraints.c $(TOP)/src/doltlite_merge_constraints_int.h $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_merge_constraints.c

doltlite_merge_constraints_unique.o:	$(TOP)/src/doltlite_merge_constraints_unique.c $(TOP)/src/doltlite_merge_constraints_int.h $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_merge_constraints_unique.c

doltlite_merge_constraints_check.o:	$(TOP)/src/doltlite_merge_constraints_check.c $(TOP)/src/doltlite_merge_constraints_int.h $(TOP)/src/doltlite_merge_ddl_int.h $(TOP)/src/doltlite_merge_int.h $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_merge_constraints_check.c

doltlite_merge_constraints_fk.o:	$(TOP)/src/doltlite_merge_constraints_fk.c $(TOP)/src/doltlite_merge_constraints_int.h $(TOP)/src/doltlite_merge_int.h $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_merge_constraints_fk.c

doltlite_merge.o:	$(TOP)/src/doltlite_merge.c $(TOP)/src/doltlite_merge_int.h $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_merge.c

doltlite_merge_pass1.o:	$(TOP)/src/doltlite_merge_pass1.c $(TOP)/src/doltlite_merge_int.h $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_merge_pass1.c

doltlite_merge_pass2.o:	$(TOP)/src/doltlite_merge_pass2.c $(TOP)/src/doltlite_merge_int.h $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_merge_pass2.c
doltlite_merge_predetect.o:	$(TOP)/src/doltlite_merge_predetect.c $(TOP)/src/doltlite_merge_int.h $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_merge_predetect.c

doltlite_merge_rebuild.o:	$(TOP)/src/doltlite_merge_rebuild.c $(TOP)/src/doltlite_merge_int.h $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_merge_rebuild.c

doltlite_merge_rows.o:	$(TOP)/src/doltlite_merge_rows.c $(TOP)/src/doltlite_merge_int.h $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_merge_rows.c

doltlite_merge_vbase.o:	$(TOP)/src/doltlite_merge_vbase.c $(TOP)/src/doltlite_merge_int.h $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_merge_vbase.c

doltlite_merge_index_key.o:	$(TOP)/src/doltlite_merge_index_key.c $(TOP)/src/doltlite_merge_int.h $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_merge_index_key.c

doltlite_merge_generated.o:	$(TOP)/src/doltlite_merge_generated.c $(TOP)/src/doltlite_merge_int.h $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_merge_generated.c

doltlite_merge_defaults.o:	$(TOP)/src/doltlite_merge_defaults.c $(TOP)/src/doltlite_merge_int.h $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_merge_defaults.c

doltlite_merge_schema.o:	$(TOP)/src/doltlite_merge_schema.c $(TOP)/src/doltlite_merge_int.h $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_merge_schema.c

doltlite_merge_ddl_parse.o:	$(TOP)/src/doltlite_merge_ddl_parse.c $(TOP)/src/doltlite_merge_ddl_int.h $(TOP)/src/doltlite_merge_int.h $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_merge_ddl_parse.c

doltlite_merge_ddl_compose.o:	$(TOP)/src/doltlite_merge_ddl_compose.c $(TOP)/src/doltlite_merge_ddl_int.h $(TOP)/src/doltlite_merge_int.h $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_merge_ddl_compose.c

doltlite_remote.o:	$(TOP)/src/doltlite_remote.c $(TOP)/src/doltlite_remote_int.h $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_remote.c

doltlite_remote_ops.o:	$(TOP)/src/doltlite_remote_ops.c $(TOP)/src/doltlite_remote_int.h $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_remote_ops.c

doltlite_remote_sql.o:	$(TOP)/src/doltlite_remote_sql.c $(TOP)/src/doltlite_remote_sql_int.h $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_remote_sql.c

doltlite_remote_sync_sql.o:	$(TOP)/src/doltlite_remote_sync_sql.c $(TOP)/src/doltlite_remote_sql_int.h $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_remote_sync_sql.c

doltlite_creds_sql.o:	$(TOP)/src/doltlite_creds_sql.c $(TOP)/src/doltlite_remote_sql_int.h $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_creds_sql.c

doltlite_http_remote.o:	$(TOP)/src/doltlite_http_remote.c \
		$(TOP)/src/doltlite_parse.h $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_http_remote.c

doltlite_remotesrv.o:	$(TOP)/src/doltlite_remotesrv.c \
		$(TOP)/src/doltlite_remotesrv_int.h \
		$(TOP)/src/doltlite_parse.h $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_remotesrv.c

doltlite_remotesrv_http.o:	$(TOP)/src/doltlite_remotesrv_http.c \
		$(TOP)/src/doltlite_remotesrv_int.h \
		$(TOP)/src/doltlite_parse.h $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/doltlite_remotesrv_http.c

build.o:	$(TOP)/src/build.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/build.c

callback.o:	$(TOP)/src/callback.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/callback.c

carray.o:	$(TOP)/src/carray.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/carray.c

complete.o:	$(TOP)/src/complete.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/complete.c

ctime.c:	$(TOP)/tool/mkctimec.tcl $(B.tclsh)
	$(B.tclsh) $(TOP)/tool/mkctimec.tcl

ctime.o:	ctime.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c ctime.c

date.o:	$(TOP)/src/date.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/date.c

dbpage.o:	$(TOP)/src/dbpage.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/dbpage.c

dbstat.o:	$(TOP)/src/dbstat.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/dbstat.c

delete.o:	$(TOP)/src/delete.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/delete.c

expr.o:	$(TOP)/src/expr.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/expr.c

fault.o:	$(TOP)/src/fault.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/fault.c

fkey.o:	$(TOP)/src/fkey.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/fkey.c

func.o:	$(TOP)/src/func.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/func.c

global.o:	$(TOP)/src/global.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/global.c

hash.o:	$(TOP)/src/hash.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/hash.c

insert.o:	$(TOP)/src/insert.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/insert.c

json.o:	$(TOP)/src/json.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/json.c

legacy.o:	$(TOP)/src/legacy.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/legacy.c

loadext.o:	$(TOP)/src/loadext.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/loadext.c

main.o:	$(TOP)/src/main.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/main.c

malloc.o:	$(TOP)/src/malloc.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/malloc.c

mem0.o:	$(TOP)/src/mem0.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/mem0.c

mem1.o:	$(TOP)/src/mem1.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/mem1.c

mem2.o:	$(TOP)/src/mem2.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/mem2.c

mem3.o:	$(TOP)/src/mem3.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/mem3.c

mem5.o:	$(TOP)/src/mem5.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/mem5.c

memdb.o:	$(TOP)/src/memdb.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/memdb.c

memjournal.o:	$(TOP)/src/memjournal.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/memjournal.c

mutex.o:	$(TOP)/src/mutex.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/mutex.c

mutex_noop.o:	$(TOP)/src/mutex_noop.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/mutex_noop.c

mutex_unix.o:	$(TOP)/src/mutex_unix.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/mutex_unix.c

mutex_w32.o:	$(TOP)/src/mutex_w32.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/mutex_w32.c

notify.o:	$(TOP)/src/notify.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/notify.c

pager.o:	$(TOP)/src/pager.c $(DEPS_OBJ_COMMON) $(TOP)/src/pager.h
	$(T.cc.sqlite) -c $(TOP)/src/pager.c

pcache.o:	$(TOP)/src/pcache.c $(DEPS_OBJ_COMMON) $(TOP)/src/pcache.h
	$(T.cc.sqlite) -c $(TOP)/src/pcache.c

pcache1.o:	$(TOP)/src/pcache1.c $(DEPS_OBJ_COMMON) $(TOP)/src/pcache.h
	$(T.cc.sqlite) -c $(TOP)/src/pcache1.c

os.o:	$(TOP)/src/os.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/os.c

os_kv.o:	$(TOP)/src/os_kv.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/os_kv.c

os_unix.o:	$(TOP)/src/os_unix.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/os_unix.c

os_win.o:	$(TOP)/src/os_win.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/os_win.c

pragma.o:	$(TOP)/src/pragma.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/pragma.c

prepare.o:	$(TOP)/src/prepare.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/prepare.c

printf.o:	$(TOP)/src/printf.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/printf.c

random.o:	$(TOP)/src/random.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/random.c

resolve.o:	$(TOP)/src/resolve.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/resolve.c

rowset.o:	$(TOP)/src/rowset.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/rowset.c

select.o:	$(TOP)/src/select.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/select.c

status.o:	$(TOP)/src/status.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/status.c

sqlite3.o:	sqlite3.h sqlite3.c
	$(T.cc.sqlite) -c sqlite3.c

doltlite_engine.c:	sqlite3.c
	$(B.tclsh) $(TOP)/tool/mksqlite3c.tcl $(AMALGAMATION_GEN_FLAGS) \
		--doltlite-external-remotes $(EXTRA_SRC)

libdoltlite.single.o:	sqlite3.h doltlite_engine.c
	$(T.cc.sqlite) -DDOLTLITE_BLAKE3_SIMD_OBJECTS -c doltlite_engine.c -o $@

table.o:	$(TOP)/src/table.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/table.c

threads.o:	$(TOP)/src/threads.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/threads.c

tokenize.o:	$(TOP)/src/tokenize.c keywordhash.h $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/tokenize.c

treeview.o:	$(TOP)/src/treeview.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/treeview.c

trigger.o:	$(TOP)/src/trigger.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/trigger.c

update.o:	$(TOP)/src/update.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/update.c

upsert.o:	$(TOP)/src/upsert.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/upsert.c

utf.o:	$(TOP)/src/utf.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/utf.c

util.o:	$(TOP)/src/util.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/util.c

vacuum.o:	$(TOP)/src/vacuum.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/vacuum.c

vdbe.o:	$(TOP)/src/vdbe.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/vdbe.c

vdbeapi.o:	$(TOP)/src/vdbeapi.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/vdbeapi.c

vdbeaux.o:	$(TOP)/src/vdbeaux.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/vdbeaux.c

vdbeblob.o:	$(TOP)/src/vdbeblob.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/vdbeblob.c

vdbemem.o:	$(TOP)/src/vdbemem.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/vdbemem.c

vdbesort.o:	$(TOP)/src/vdbesort.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/vdbesort.c

vdbetrace.o:	$(TOP)/src/vdbetrace.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/vdbetrace.c

vdbevtab.o:	$(TOP)/src/vdbevtab.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/vdbevtab.c

vtab.o:	$(TOP)/src/vtab.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/vtab.c

wal.o:	$(TOP)/src/wal.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/wal.c

walker.o:	$(TOP)/src/walker.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/walker.c

where.o:	$(TOP)/src/where.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/where.c

wherecode.o:	$(TOP)/src/wherecode.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/wherecode.c

whereexpr.o:	$(TOP)/src/whereexpr.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/whereexpr.c

window.o:	$(TOP)/src/window.c $(DEPS_OBJ_COMMON)
	$(T.cc.sqlite) -c $(TOP)/src/window.c

tclsqlite.o:	$(T.tcl.env.sh) tclsqlite-ex.c $(DEPS_OBJ_COMMON)
	$(T.compile.tcl) -DUSE_TCL_STUBS=1 $$TCL_INCLUDE_SPEC \
		-c tclsqlite-ex.c -o tclsqlite.o

tclsqlite-shell.o:	$(T.tcl.env.sh) tclsqlite-ex.c $(DEPS_OBJ_COMMON)
	$(T.compile.tcl) -DTCLSH -o $@ -c tclsqlite-ex.c $$TCL_INCLUDE_SPEC

tclsqlite-stubs.o:	$(T.tcl.env.sh) tclsqlite-ex.c $(DEPS_OBJ_COMMON)
	$(T.compile.tcl) -DUSE_TCL_STUBS=1 -o $@ -c tclsqlite-ex.c $$TCL_INCLUDE_SPEC

#
# STATIC_TCLSQLITE3 = 1 to statically link tclsqlite3, else
# 0. Requires static versions of all requisite libraries. Primarily
# intended for use with static-friendly environments like Alpine
# Linux. It won't work on glibc-based systems.
#
STATIC_TCLSQLITE3 ?= 0
#
# tclsqlite3.(deps|flags).N = N is $(STATIC_TCLSQLITE3)
#
tclsqlite3.deps.1 = sqlite3.o
tclsqlite3.flags.1 = -static $(tclsqlite3.deps.1)
tclsqlite3.deps.0 = $(libsqlite3.DLL)
tclsqlite3.flags.0 = $(tclsqlite3.deps.0)
tclsqlite3$(T.exe):	$(T.tcl.env.sh) tclsqlite-shell.o $(tclsqlite3.deps.$(STATIC_TCLSQLITE3))
	$(T.link.tcl) -o $@ tclsqlite-shell.o \
		$(tclsqlite3.flags.$(STATIC_TCLSQLITE3)) $$TCL_INCLUDE_SPEC $$TCL_LIB_SPEC \
		$(LDFLAGS.libsqlite3)
tclsqlite3$(T.exe)-1: tclsqlite3$(T.exe)
tclsqlite3$(T.exe)-0:
tcl: tclsqlite3$(T.exe)-$(HAVE_TCL)

# Rules to build opcodes.c and opcodes.h
#
opcodes.c:	opcodes.h $(TOP)/tool/mkopcodec.tcl $(B.tclsh)
	$(B.tclsh) $(TOP)/tool/mkopcodec.tcl opcodes.h >opcodes.c

opcodes.h:	parse.h $(TOP)/src/vdbe.c \
		$(TOP)/tool/mkopcodeh.tcl $(B.tclsh)
	cat parse.h $(TOP)/src/vdbe.c | $(B.tclsh) $(TOP)/tool/mkopcodeh.tcl >opcodes.h

# Rules to build parse.c and parse.h - the outputs of lemon.
#
parse.h:	parse.c

parse.c:	$(TOP)/src/parse.y lemon$(B.exe)
	cp $(TOP)/src/parse.y .
	./lemon$(B.exe) $(OPT_FEATURE_FLAGS) $(OPTS) -S parse.y

pragma.h:	$(TOP)/tool/mkpragmatab.tcl $(B.tclsh)
	$(B.tclsh) $(TOP)/tool/mkpragmatab.tcl

sqlite3rc.h:	$(TOP)/src/sqlite3.rc $(TOP)/VERSION $(B.tclsh)
	echo '#ifndef SQLITE_RESOURCE_VERSION' >$@
	echo -n '#define SQLITE_RESOURCE_VERSION ' >>$@
	cat $(TOP)/VERSION | $(B.tclsh) $(TOP)/tool/replace.tcl exact . , >>$@
	echo '#endif' >>sqlite3rc.h

mkkeywordhash$(B.exe): $(TOP)/tool/mkkeywordhash.c
	$(B.cc) -o $@ $(OPT_FEATURE_FLAGS) $(OPTS) $(TOP)/tool/mkkeywordhash.c
keywordhash.h:	mkkeywordhash$(B.exe)
	./mkkeywordhash$(B.exe) > $@

#
# sqlite3.c split into many smaller files.
#
sqlite3-all.c:	sqlite3.c $(TOP)/tool/split-sqlite3c.tcl $(B.tclsh)
	$(B.tclsh) $(TOP)/tool/split-sqlite3c.tcl

#
# Static libsqlite3
#
$(libsqlite3.LIB): $(LIBOBJ)
	$(AR) $(AR.flags) $@ $(LIBOBJ)
$(libsqlite3.LIB)-1: $(libsqlite3.LIB)
$(libsqlite3.LIB)-0 $(libsqlite3.LIB)-:
lib: $(libsqlite3.LIB)-$(ENABLE_LIB_STATIC)
all: lib

#
# Dynamic libsqlite3
#
$(libsqlite3.DLL):	$(LIBOBJ)
	$(T.link.shared) -o $@ $(LIBOBJ) $(LDFLAGS.libsqlite3) \
		$(LDFLAGS.libsqlite3.os-specific) $(LDFLAGS.libsqlite3.soname)
$(libsqlite3.DLL)-1: $(libsqlite3.DLL)
$(libsqlite3.DLL)-0 $(libsqlite3.DLL)-:
so: $(libsqlite3.DLL)-$(ENABLE_LIB_SHARED)
all: so

#
# DLL installation...
#
# On most Unix-like platforms, install the $(libsqlite3.DLL) as
# $(libsqlite3.DLL).$(PACKAGE_VERSION) and create symlinks which point
# to it:
#
# - libsqlite3.so.$(PACKAGE_VERSION)
# - libsqlite3.so.0      =symlink-> libsqlite3.so.$(PACKAGE_VERSION) (see below)
# - libsqlite3.so        =symlink-> libsqlite3.so.3
#
# Different rules apply for platforms where $(T.dll)==.dylib and for
# the "Unix on Windows" environments.
#
# The link named libsqlite3.so.0 is provided in an attempt to reduce
# downstream disruption when performing upgrades from pre-3.48 to a
# version 3.48 or higher.  That name is considered a legacy remnant
# and may eventually be removed from this installation process.
#
# Historically libtool installed the library like so:
#
#  libsqlite3.so     -> libsqlite3.so.0.8.6
#  libsqlite3.so.0   -> libsqlite3.so.0.8.6
#  libsqlite3.so.0.8.6
#
# The historical SQLite build always used a version number of 0.8.6
# for reasons lost to history but having something to do with libtool
# (which is no longer used in this tree). In order to retain filename
# compatibility for systems which have libraries installed using those
# conventions:
#
# 1) If libsqlite3.so.0.8.6 is found in the target installation
#    directory then it is re-linked to point to the newer-style
#    names. We cannot retain both the old and new installation because
#    they both share the high-level name $(libsqlite3.DLL). The
#    down-side of this is that it may upset packaging tools when we
#    replace libsqlite3.so (from a legacy package) with a new symlink.
#
# 2) If INSTALL_SO_086_LINK=1 and point (1) does not apply then links
#    to the legacy-style names are created. The primary intent of this
#    is to enable chains of operations such as the hypothetical (apt
#    remove sqlite3-3.47.0 && apt install sqlite3-3.48.0). In such
#    cases, condition (1) would never trigger but applications might
#    still expect to see the legacy file names.
#
# In either case, libsqlite3.la, if found, is deleted because it would
# contain stale state, referring to non-libtool-generated libraries.
#

install-dll-out-implib: $(install-dir.lib) $(libsqlite3.DLL)
	if [ x != "x$(libsqlite3.out.implib)" ] && [ -f "$(libsqlite3.out.implib)" ]; then \
		$(INSTALL) $(libsqlite3.out.implib) "$(install-dir.lib)"; \
	fi

install-dll-unix-generic: install-dll-out-implib
	$(INSTALL) $(libsqlite3.DLL) "$(install-dir.lib)"
	@echo "Setting up $(libsqlite3.DLL) version symlinks..."; \
	cd "$(install-dir.lib)" || exit $$?; \
	rm -f $(libsqlite3.DLL).0 $(libsqlite3.DLL).$(PACKAGE_VERSION) || exit $$?; \
	mv $(libsqlite3.DLL) $(libsqlite3.DLL).$(PACKAGE_VERSION) || exit $$?; \
	ln -s $(libsqlite3.DLL).$(PACKAGE_VERSION) $(libsqlite3.DLL) || exit $$?; \
	ln -s $(libsqlite3.DLL).$(PACKAGE_VERSION) $(libsqlite3.DLL).0 || exit $$?; \
	ls -la $(libsqlite3.DLL) $(libsqlite3.DLL).[a03]*; \
	if [ -e $(libsqlite3.DLL).0.8.6 ]; then \
		echo "ACHTUNG: legacy libtool-compatible install found. Re-linking it..."; \
		rm -f libsqlite3.la $(libsqlite3.DLL).0.8.6 || exit $$?; \
		ln -s $(libsqlite3.DLL).$(PACKAGE_VERSION) $(libsqlite3.DLL).0.8.6 || exit $$?; \
		ls -la $(libsqlite3.DLL).0.8.6; \
	elif [ x1 = "x$(INSTALL_SO_086_LINK)" ]; then \
		echo "ACHTUNG: installing legacy libtool-style links because INSTALL_SO_086_LINK=1"; \
		rm -f libsqlite3.la $(libsqlite3.DLL).0.8.6 || exit $$?; \
		ln -s $(libsqlite3.DLL).$(PACKAGE_VERSION) $(libsqlite3.DLL).0.8.6 || exit $$?; \
		ls -la $(libsqlite3.DLL).0.8.6; \
	fi

install-dll-msys: install-dll-out-implib $(install-dir.bin)
	$(INSTALL) $(libsqlite3.DLL) "$(install-dir.bin)"
# ----------------------------------------------^^^ yes, bin
# Each of {msys,mingw,cygwin} uses a different name for the DLL, but
# that is already accounted for via $(libsqlite3.DLL).
install-dll-mingw:  install-dll-msys
install-dll-cygwin: install-dll-msys

install-dll-darwin: $(install-dir.lib) $(libsqlite3.DLL)
	$(INSTALL) $(libsqlite3.DLL) "$(install-dir.lib)"
	@echo "Setting up $(libsqlite3.DLL) version symlinks..."; \
	cd "$(install-dir.lib)" || exit $$?; \
	rm -f libsqlite3.0$(T.dll) libsqlite3.$(PACKAGE_VERSION)$(T.dll) || exit $$?; \
	dllname=libsqlite3.$(PACKAGE_VERSION)$(T.dll); \
	mv $(libsqlite3.DLL) $$dllname || exit $$?; \
	ln -s $$dllname $(libsqlite3.DLL) || exit $$?; \
	ln -s $$dllname libsqlite3.0$(T.dll) || exit $$?; \
	ls -la $$dllname $(libsqlite3.DLL) libsqlite3.0$(T.dll)

install-dll-1: install-dll-$(libsqlite3.DLL.install-rules)
install-dll-0 install-dll-:
install-dll: install-dll-$(ENABLE_LIB_SHARED)
install: install-dll

#
# Install $(libsqlite3.LIB)
#
install-lib-1: $(install-dir.lib) $(libsqlite3.LIB)
	$(INSTALL.noexec) $(libsqlite3.LIB) "$(install-dir.lib)"
install-lib-0 install-lib-:
install-lib: install-lib-$(ENABLE_LIB_STATIC)
install: install-lib

#
# Install C header files
#
install-headers: sqlite3.h $(install-dir.include)
	$(INSTALL.noexec) sqlite3.h "$(TOP)/src/sqlite3ext.h" "$(install-dir.include)"
install: install-headers

#
# If TCL_EXT_DLL_BASENAME is not set then guess the Tcl extension's
# DLL name depending on the Tcl version.  This does not account for
# Cygwin's naming - the canonical build will usually set it, but
# static makefiles importing this one will need to account for that on
# their own. They can do that by setting libtclsqlite3.basename-[89]
# to appropriate names (cygsqlite resp. cygtcl9sqlite).
#
TCL_MAJOR_VERSION ?= 0
libtclsqlite3.basename-8 ?= libsqlite
libtclsqlite3.basename-9 ?= libtcl9sqlite
TCL_EXT_DLL_BASENAME ?= $(libtclsqlite3.basename-$(TCL_MAJOR_VERSION))
libtclsqlite3.DLL ?= $(TCL_EXT_DLL_BASENAME)$(PACKAGE_VERSION)$(T.dll)

#
# libtclsqlite3...
#
pkgIndex.tcl: $(TOP)/main.mk
	echo 'package ifneeded sqlite3 $(PACKAGE_VERSION) [list load [file join $$dir $(libtclsqlite3.DLL)] Sqlite3]' > $@
pkgIndex.tcl-1: pkgIndex.tcl
pkgIndex.tcl-0 pkgIndex.tcl-:
tcl: pkgIndex.tcl-$(HAVE_TCL)

#
# Tcl's proper rpath is defined as TCL_LD_SEARCH_FLAGS in
# tclConfig.sh, but it's defined in such a way as to be useless for a
# _static_ makefile like this one, so we're _guessing_ that the linker
# supports the -rpath flag in the form hard-coded here.
#
libtclsqlite3.rpath-0    =
libtclsqlite3.rpath-1    = -Wl,-rpath,$$TCLLIBDIR
libtclsqlite3.rpath-     = $(libtclsqlite3.rpath-1)

$(libtclsqlite3.DLL): $(T.tcl.env.sh) tclsqlite.o $(LIBOBJ)
	$(T.tcl.env.source); \
	$(T.link.shared) -o $@ tclsqlite.o \
		$$TCL_INCLUDE_SPEC $$TCL_STUB_LIB_SPEC $(LDFLAGS.libsqlite3) \
		$(LIBOBJ) $(libtclsqlite3.rpath-$(ENABLE_RPATH))
$(libtclsqlite3.DLL)-1: $(libtclsqlite3.DLL)
$(libtclsqlite3.DLL)-0 $(libtclsqlite3.DLL)-:
libtcl: $(libtclsqlite3.DLL)-$(HAVE_TCL)
tcl: libtcl
all: tcl

install-tcl-1: $(libtclsqlite3.DLL) pkgIndex.tcl
	$(T.tcl.env.source); \
	$(INSTALL) -d "$(DESTDIR)$$TCLLIBDIR"; \
	$(INSTALL) $(libtclsqlite3.DLL) "$(DESTDIR)$$TCLLIBDIR"; \
	$(INSTALL.noexec) pkgIndex.tcl "$(DESTDIR)$$TCLLIBDIR"
install-tcl-0 install-tcl-:
	@echo "TCL support disabled, so not installing $(libtclsqlite3.DLL)"
install-tcl: install-tcl-$(HAVE_TCL)
install: install-tcl

TCLSQLITEEX = \
  $(TOP)/ext/qrf/qrf.h \
  $(TOP)/ext/qrf/qrf.c \
  $(TOP)/src/tclsqlite.c

tclsqlite-ex.c:	$(TCLSQLITEEX) $(TOP)/tool/mkcombo.tcl $(B.tclsh)
	$(B.tclsh) $(TOP)/tool/mkcombo.tcl $(TCLSQLITEEX) -o $@

tclsqlite3.c:	sqlite3.c tclsqlite-ex.c
	echo '#ifndef USE_SYSTEM_SQLITE' >tclsqlite3.c
	cat sqlite3.c >>tclsqlite3.c
	echo '#endif /* USE_SYSTEM_SQLITE */' >>tclsqlite3.c
	cat tclsqlite-ex.c >>tclsqlite3.c

#
# $(CFLAGS.tclextension) = CFLAGS for the tclextension* targets.
#
CFLAGS.tclextension = $(CFLAGS.intree_includes) $(CFLAGS.env) \
  $(OPT_FEATURE_FLAGS) $(OPTS) $(CFLAGS.icu)
#
# Build the SQLite TCL extension in a way that make it compatible
# with whatever version of TCL is running as $TCLSH_CMD, possibly defined
# by --with-tclsh=/path/to/tclsh.
#
tclextension: tclsqlite3.c
	$(TCLSH_CMD) $(TOP)/tool/buildtclext.tcl --build-only \
		--tclConfig.sh $(TCL_CONFIG_SH) --cc "$(T.cc)" \
		--extlibs "$(LDFLAGS.icu)" $(CFLAGS.tclextension)

#
# Install the SQLite TCL extension in a way that is appropriate for $TCLSH_CMD
# to find it.
#
tclextension-install: tclsqlite3.c
	$(TCLSH_CMD) $(TOP)/tool/buildtclext.tcl --destdir "$(DESTDIR)" \
		--tclConfig.sh $(TCL_CONFIG_SH) --cc "$(T.cc)" \
		--extlibs "$(LDFLAGS.icu)" $(CFLAGS.tclextension)

#
# Uninstall the SQLite TCL extension that is used by $TCLSH_CMD.
#
tclextension-uninstall:
	$(TCLSH_CMD) $(TOP)/tool/buildtclext.tcl --uninstall \
		--tclConfig.sh $(TCL_CONFIG_SH)

#
# List all installed the SQLite TCL extensions that is are accessible
# by $TCLSH_CMD, including prior versions.
#
tclextension-list:
	@ $(TCLSH_CMD) $(TOP)/tool/buildtclext.tcl --info \
		--tclConfig.sh $(TCL_CONFIG_SH)

# Verify that the SQLite TCL extension that is loaded by default
# in $(TCLSH_CMD) is the same as the version of SQLite for the
# current source tree
#
tclextension-verify: sqlite3.h
	@ $(TCLSH_CMD) $(TOP)/tool/buildtclext.tcl --version-check \
		--tclConfig.sh $(TCL_CONFIG_SH)

# Run all of the tclextension targets in order, ending with uninstall.
tclextension-all:
	$(MAKE) tclextension
	$(MAKE) tclextension-install
	$(MAKE) tclextension-list
	$(MAKE) tclextension-verify
	$(MAKE) tclextension-uninstall

#
# FTS5 things
#
FTS5_SRC = \
   $(TOP)/ext/fts5/fts5.h \
   $(TOP)/ext/fts5/fts5Int.h \
   $(TOP)/ext/fts5/fts5_aux.c \
   $(TOP)/ext/fts5/fts5_buffer.c \
   $(TOP)/ext/fts5/fts5_main.c \
   $(TOP)/ext/fts5/fts5_config.c \
   $(TOP)/ext/fts5/fts5_expr.c \
   $(TOP)/ext/fts5/fts5_hash.c \
   $(TOP)/ext/fts5/fts5_index.c \
   fts5parse.c fts5parse.h \
   $(TOP)/ext/fts5/fts5_storage.c \
   $(TOP)/ext/fts5/fts5_tokenize.c \
   $(TOP)/ext/fts5/fts5_unicode2.c \
   $(TOP)/ext/fts5/fts5_varint.c \
   $(TOP)/ext/fts5/fts5_vocab.c  \

fts5parse.c:	$(TOP)/ext/fts5/fts5parse.y lemon$(B.exe)
	cp $(TOP)/ext/fts5/fts5parse.y .
	rm -f fts5parse.h
	./lemon$(B.exe) $(OPTS) -S fts5parse.y

fts5parse.h: fts5parse.c

fts5.c: $(FTS5_SRC) $(B.tclsh)
	$(B.tclsh) $(TOP)/ext/fts5/tool/mkfts5c.tcl
	cp $(TOP)/ext/fts5/fts5.h .

fts5.o:	fts5.c $(DEPS_OBJ_COMMON) $(EXTHDR)
	$(T.cc.extension) -c fts5.c

#
# vec1 loadable extension. Not part of the amalgamation or any
# distributed package; built only by explicitly running "make vec1.so".
#
# If $(CFLAGS.vec1.avx2) is not empty (configure sets it to "-mavx2
# -mfma" when the compiler accepts them), vec1.c is compiled twice -
# once with scalar code and once with AVX2 - and both objects linked
# into a single extension that picks one at runtime based on the CPU.
# Otherwise a single scalar-only build is done.
#
# Deliberately does not use $(T.cc.extension), as that defines
# SQLITE_CORE, which is wrong for a loadable extension.
#
# $(CFLAGS.vec1.opt) is appended after $(CFLAGS), so it overrides any
# -O option there (e.g. configure's default -O2). vec1 relies on the
# unrolling and inlining that -O3 provides. To build with the -O level
# from $(CFLAGS) instead, pass "CFLAGS.vec1.opt=" to make.
#
CFLAGS.vec1.avx2 ?=
CFLAGS.vec1.opt ?= -O3
T.cc.vec1 = $(T.compile) -I. -I$(TOP)/src $(CFLAGS.vec1.opt)
vec1$(T.dll): $(TOP)/ext/vec1/vec1.c sqlite3.h
	@if test -n "$(CFLAGS.vec1.avx2)"; then set -x; \
	  $(T.cc.vec1) -DVEC1SIMD=SCALAR -c $(TOP)/ext/vec1/vec1.c \
	    -o vec1-scalar.o || exit $$?; \
	  $(T.cc.vec1) -DVEC1SIMD=AVX2 $(CFLAGS.vec1.avx2) \
	    -c $(TOP)/ext/vec1/vec1.c -o vec1-avx2.o || exit $$?; \
	  $(T.compile) $(LDFLAGS.shlib) -o $@ vec1-scalar.o vec1-avx2.o \
	    $(LDFLAGS.math) $(LDFLAGS.pthread) || exit $$?; \
	else set -x; \
	  $(T.cc.vec1) $(LDFLAGS.shlib) -o $@ $(TOP)/ext/vec1/vec1.c \
	    $(LDFLAGS.math) $(LDFLAGS.pthread) || exit $$?; \
	fi

#
# vec1 built with only its scalar kernels, which ext/vec1/test/vec1scalar.test
# loads beside the testfixture to compare against the SIMD paths.
#
vec1testscalar$(T.dll): $(TOP)/ext/vec1/vec1.c sqlite3.h
	$(T.cc.vec1) -DVEC1_TEST_SCALAR $(LDFLAGS.shlib) -o $@ \
	  $(TOP)/ext/vec1/vec1.c $(LDFLAGS.math) $(LDFLAGS.pthread)

sqlite3rbu.o:	$(TOP)/ext/rbu/sqlite3rbu.c $(DEPS_OBJ_COMMON) $(EXTHDR)
	$(T.cc.extension) -c $(TOP)/ext/rbu/sqlite3rbu.c

#
# Rules to build the 'testfixture' application.
#
# If using the amalgamation, use sqlite3.c directly to build the test
# fixture.  Otherwise link against libsqlite3.a.  (This distinction is
# necessary because the test fixture requires non-API symbols which are
# hidden when the library is built via the amalgamation).
#
TESTFIXTURE_FLAGS  = -DSQLITE_TEST=1 -DSQLITE_CRASH_TEST=1
TESTFIXTURE_FLAGS += -DTCLSH_INIT_PROC=sqlite3TestInit
TESTFIXTURE_FLAGS += -DSQLITE_SERVER=1 -DSQLITE_PRIVATE="" -DSQLITE_CORE
TESTFIXTURE_FLAGS += -DBUILD_sqlite
TESTFIXTURE_FLAGS += -DSQLITE_SERIES_CONSTRAINT_VERIFY=1
TESTFIXTURE_FLAGS += -DSQLITE_DEFAULT_PAGE_SIZE=1024
TESTFIXTURE_FLAGS += -DSQLITE_ENABLE_STMTVTAB
TESTFIXTURE_FLAGS += -DSQLITE_ENABLE_DBPAGE_VTAB
TESTFIXTURE_FLAGS += -DSQLITE_ENABLE_BYTECODE_VTAB
TESTFIXTURE_FLAGS += -DSQLITE_ENABLE_CARRAY
TESTFIXTURE_FLAGS += -DSQLITE_ENABLE_PERCENTILE
TESTFIXTURE_FLAGS += -DSQLITE_CKSUMVFS_STATIC
TESTFIXTURE_FLAGS += -DSQLITE_STATIC_RANDOMJSON
TESTFIXTURE_FLAGS += -DSQLITE_STRICT_SUBTYPE=1

ifeq ($(DOLTLITE_PROLLY),1)
  TESTSRC2_FILTERED = $(filter-out %/btree.c %/pager.c %/wal.c %/backup.c,$(TESTSRC2))
  TESTFIXTURE_SRC0 = $(TESTSRC2_FILTERED) $(libsqlite3.LIB)
else
  TESTFIXTURE_SRC0 = $(TESTSRC2) $(libsqlite3.LIB)
endif
TESTFIXTURE_SRC1 = sqlite3.c
TESTFIXTURE_SRC = $(TESTSRC) tclsqlite-ex.c
TESTFIXTURE_SRC += $(TESTFIXTURE_SRC$(USE_AMALGAMATION))

T.testlink = $(T.link) $(1) -o $@ $(2) $(3)
ifeq ($(DOLTLITE_SPLIT_TEST_COMPILE),1)
  TEST_COMPILE_DEP = $(TOP)/tool/compile-test.py
  T.testlink = python3 $(TOP)/tool/compile-test.py --cc $(T.link) \
    --cflags $(1) --sources $(2) --ldflags $(3) --output $@
endif

testfixture$(T.exe):	$(T.tcl.env.sh) has_tclsh85 $(TESTFIXTURE_SRC) $(TEST_COMPILE_DEP)
	$(T.tcl.env.source); \
		$(call T.testlink,-DSQLITE_NO_SYNC=1 $(TESTFIXTURE_FLAGS) $$TCL_INCLUDE_SPEC,\
		$(TESTFIXTURE_SRC),$$TCL_LIB_SPEC $$TCL_LIBS $(LDFLAGS.libsqlite3))

coretestprogs:	testfixture$(B.exe) sqlite3$(B.exe)

testprogs:	$(TESTPROGS) srcck1$(B.exe) fuzzcheck$(T.exe) sessionfuzz$(T.exe)

#
# Fuzz testing
#
# WARNING: When the "fuzztest" target is run by the testrunner.tcl script,
# it does not actually run this code. Instead, it schedules equivalent
# commands. Therefore, if this target is updated, then code in
# testrunner_data.tcl (search for "trd_fuzztest_data") must also be updated.
#
fuzztest:	fuzzcheck$(T.exe) $(FUZZDATA) sessionfuzz$(T.exe)
	./fuzzcheck$(T.exe) $(FUZZDATA)
	./sessionfuzz$(T.exe) run $(TOP)/test/sessionfuzz-data1.db

valgrindfuzz:	fuzzcheck$(T.exe) $(FUZZDATA) sessionfuzz$(T.exe)
	valgrind ./fuzzcheck$(T.exe) --cell-size-check --limit-mem 10M $(FUZZDATA)
	valgrind ./sessionfuzz$(T.exe) run $(TOP)/test/sessionfuzz-data1.db

#
# The veryquick.test TCL tests.
#
tcltest:	./testfixture$(T.exe)
	./testfixture$(T.exe) $(TOP)/test/veryquick.test $(TESTOPTS)

#
# Runs all the same tests cases as the "tcltest" target but uses
# the testrunner.tcl script to run them in multiple cores
# concurrently.
testrunner:	testfixture$(T.exe)
	./testfixture$(T.exe) $(TOP)/test/testrunner.tcl

#
# This is the testing target preferred by the core SQLite developers.
# It runs tests under a standard configuration, regardless of how
# ./configure was run.  The devs run "make devtest" prior to each
# check-in, at a minimum.  Probably other tests too, but at least this
# one.
#
devtest:	srctree-check sourcetest
	$(T.testrunner) mdevtest $(TSTRNNR_OPTS)

mdevtest: srctree-check has_tclsh85
	$(T.testrunner) mdevtest $(TSTRNNR_OPTS)

sdevtest: has_tclsh85
	$(T.testrunner) sdevtest $(TSTRNNR_OPTS)

retest: has_tclsh85
	$(T.testrunner) retest

errors:
	$(T.testrunner) errors

status:
	$(T.testrunner) status -d 2

# Like releasetest, except it omits srctree-check and verify-source so
# that it can be used on a modified source tree.
#
xdevtest: has_tclsh85
	$(T.testrunner) release $(TSTRNNR_OPTS)

#
# Validate that various generated files in the source tree
# are up-to-date.
#
srctree-check:	$(TOP)/tool/srctree-check.tcl tuning-verify
	$(TCLSH_CMD) $(TOP)/tool/srctree-check.tcl

#
# Verify that the Tuning(D,ID) macros in the source code agree with the
# defaults in the sqlite3Tuning[] array of src/global.c.  This is part of
# srctree-check, and thus of devtest, mdevtest and releasetest.
#
tuning-verify:	$(TOP)/tool/tuningverify.tcl
	$(TCLSH_CMD) $(TOP)/tool/tuningverify.tcl $(TOP)

#
# Testing for a release
#
releasetest: srctree-check has_tclsh85 verify-source
	$(T.testrunner) release $(TSTRNNR_OPTS)

#
# Legacy testing targets, no longer used by the developers and
# now aliased to one of the commonly used testing targets.
#
quicktest:	devtest
test:	devtest
fulltest:	releasetest
alltest:	releasetest
soaktest:	releasetest
fulltestonly:	releasetest

#
# Run a test using valgrind.  This can take a really long time
# because valgrind is so much slower than a native machine.
#
valgrindtest:	$(TESTPROGS) valgrindfuzz
	OMIT_MISUSE=1 valgrind -v ./testfixture$(T.exe) $(TOP)/test/permutations.test valgrind $(TESTOPTS)

#
# A very fast test that checks basic sanity.  The name comes from
# the 60s-era electronics testing:  "Turn it on and see if smoke
# comes out."
#
smoketest:	$(TESTPROGS) fuzzcheck$(T.exe)
	./testfixture$(T.exe) $(TOP)/test/main.test $(TESTOPTS)

shelltest:
	$(T.testrunner) release shell

# Test performance of floating-point conversions.
#
fp-speed-test:	fp-speed-1$(T.exe) fp-speed-2$(T.exe)
	./fp-speed-1 1000000
	./fp-speed-2 1000000

#
# sqlite3_analyzer.c build depends on $(LINK_TOOLS_DYNAMICALLY).
#
sqlite3_analyzer.c.flags.0 = -DINCLUDE_SQLITE3_C=1
sqlite3_analyzer.c.flags.1 =
sqlite3_analyzer.c: sqlite3.c tclsqlite-ex.c $(TOP)/tool/spaceanal.tcl \
                    $(TOP)/tool/mkccode.tcl $(TOP)/tool/sqlite3_analyzer.c.in
	$(B.tclsh) $(TOP)/tool/mkccode.tcl $(TOP)/tool/sqlite3_analyzer.c.in \
		$(sqlite3_analyzer.c.flags.$(LINK_TOOLS_DYNAMICALLY)) \
		$(OPT_FEATURE_FLAGS) \
		> $@

#
# sqlite3_analyzer's build mode depends on $(LINK_TOOLS_DYNAMICALLY).
#
sqlite3_analyzer.flags.1 = -L. -lsqlite3
sqlite3_analyzer.flags.0 = $(LDFLAGS.libsqlite3)
sqlite3_analyzer.deps.1 = $(libsqlite3.DLL)
sqlite3_analyzer.deps.0 =
sqlite3_analyzer$(T.exe): $(T.tcl.env.sh) sqlite3_analyzer.c \
                          $(sqlite3_analyzer.deps.$(LINK_TOOLS_DYNAMICALLY))
	$(T.link.tcl) sqlite3_analyzer.c -o $@ \
		$(sqlite3_analyzer.flags.$(LINK_TOOLS_DYNAMICALLY)) \
		$$TCL_LIB_SPEC $$TCL_INCLUDE_SPEC $$TCL_LIBS
# ^^^^ the order of those flags is relevant for
# $(sqlite3_analyzer.flags.1): if the $$TCL_... flags come first they
# can cause the $@ to link to an out-of-tree libsqlite3.so, which may
# or may not fail or otherwise cause confusion.

sqltclsh.c: sqlite3.c tclsqlite-ex.c $(TOP)/tool/sqltclsh.tcl \
            $(TOP)/ext/misc/appendvfs.c $(TOP)/tool/mkccode.tcl \
            $(TOP)/tool/sqltclsh.c.in
	$(B.tclsh) $(TOP)/tool/mkccode.tcl $(TOP)/tool/sqltclsh.c.in >sqltclsh.c

sqltclsh$(T.exe): $(T.tcl.env.sh) sqltclsh.c
	$(T.link.tcl) sqltclsh.c -o $@ $$TCL_INCLUDE_SPEC \
		$(LDFLAGS.libsqlite3) $$TCL_LIB_SPEC $$TCL_LIBS
# xbin: target for generic binaries which aren't usually built. It is
# used primarily for testing the build process.
xbin: sqltclsh$(T.exe) sqlite3_analyzer$(T.exe)

sqlite3_expert$(T.exe): $(TOP)/ext/expert/sqlite3expert.h $(TOP)/ext/expert/sqlite3expert.c \
                       $(TOP)/ext/expert/expert.c sqlite3.c
	$(T.link) $(TOP)/ext/expert/sqlite3expert.c \
		$(TOP)/ext/expert/expert.c sqlite3.c -o sqlite3_expert $(LDFLAGS.libsqlite3)
xbin: sqlite3_expert$(T.exe)

dbtotxt$(T.exe): $(TOP)/tool/dbtotxt.c
	$(T.link)-o $@ $(TOP)/tool/dbtotxt.c $(LDFLAGS.configure)
xbin: dbtotxt$(T.exe)

showdb$(T.exe):	$(TOP)/tool/showdb.c sqlite3.o
	$(T.link) -o $@ $(TOP)/tool/showdb.c sqlite3.o $(LDFLAGS.libsqlite3)
xbin: showdb$(T.exe)

showstat4$(T.exe):	$(TOP)/tool/showstat4.c sqlite3.o
	$(T.link) -o $@ $(TOP)/tool/showstat4.c sqlite3.o $(LDFLAGS.libsqlite3)
xbin: showstat4$(T.exe)

showjournal$(T.exe):	$(TOP)/tool/showjournal.c sqlite3.o
	$(T.link) -o $@ $(TOP)/tool/showjournal.c sqlite3.o $(LDFLAGS.libsqlite3)
xbin: showjournal$(T.exe)

showwal$(T.exe):	$(TOP)/tool/showwal.c sqlite3.o
	$(T.link) -o $@ $(TOP)/tool/showwal.c sqlite3.o $(LDFLAGS.libsqlite3)
xbin: showwal$(T.exe)

showshm$(T.exe):	$(TOP)/tool/showshm.c
	$(T.link) -o $@ $(TOP)/tool/showshm.c $(LDFLAGS.configure)
xbin: showshm$(T.exe)

showtmlog$(T.exe):	$(TOP)/tool/showtmlog.c
	$(T.link) -o $@ $(TOP)/tool/showtmlog.c $(LDFLAGS.configure)
xbin: showshm$(T.exe)

index_usage$(T.exe): $(TOP)/tool/index_usage.c sqlite3.o
	$(T.link) $(SHELL_OPT) -o $@ $(TOP)/tool/index_usage.c sqlite3.o \
		$(LDFLAGS.libsqlite3)
xbin: index_usage$(T.exe)

# Reminder: changeset does not build without -DSQLITE_ENABLE_SESSION
changeset$(T.exe):	$(TOP)/ext/session/changeset.c sqlite3.o
	$(T.link) -o $@ $(TOP)/ext/session/changeset.c sqlite3.o \
		$(LDFLAGS.libsqlite3)
xbin: changeset$(T.exe)

changesetfuzz$(T.exe):	$(TOP)/ext/session/changesetfuzz.c sqlite3.o
	$(T.link) -o $@ $(TOP)/ext/session/changesetfuzz.c sqlite3.o \
		$(LDFLAGS.libsqlite3)
xbin: changesetfuzz$(T.exe)

rollback-test$(T.exe):	$(TOP)/tool/rollback-test.c sqlite3.o
	$(T.link) -o $@ $(TOP)/tool/rollback-test.c sqlite3.o $(LDFLAGS.libsqlite3)
xbin: rollback-test$(T.exe)

atrc$(T.exe): $(TOP)/test/atrc.c sqlite3.o
	$(T.link) -o $@ $(TOP)/test/atrc.c sqlite3.o $(LDFLAGS.libsqlite3)
xbin: atrc$(T.exe)

LogEst$(T.exe):	$(TOP)/tool/logest.c sqlite3.h
	$(T.link) -I. -o $@ $(TOP)/tool/logest.c $(LDFLAGS.configure)
xbin: LogEst$(T.exe)

wordcount$(T.exe):	$(TOP)/test/wordcount.c sqlite3.o
	$(T.link) -o $@ $(TOP)/test/wordcount.c sqlite3.o $(LDFLAGS.libsqlite3)
xbin: wordcount$(T.exe)

speedtest1$(T.exe):	$(TOP)/test/speedtest1.c sqlite3.c Makefile
	$(T.link) $(ST_OPT) -o $@ $(TOP)/test/speedtest1.c sqlite3.c \
		$(LDFLAGS.libsqlite3)
xbin: speedtest1$(T.exe)

fp-speed-1$(T.exe):	$(TOP)/test/fp-speed-1.c sqlite3.o Makefile
	$(T.link) $(ST_OPT) -o $@ $(TOP)/test/fp-speed-1.c sqlite3.o \
		$(LDFLAGS.libsqlite3)

fp-speed-2$(T.exe):	$(TOP)/test/fp-speed-2.c sqlite3.o Makefile
	$(T.link) $(ST_OPT) -o $@ $(TOP)/test/fp-speed-2.c sqlite3.o \
		$(LDFLAGS.libsqlite3)

startup$(T.exe):	$(TOP)/test/startup.c sqlite3.c
	$(T.link) -Os -g -USQLITE_THREADSAFE -DSQLITE_THREADSAFE=0 \
		-o $@ $(TOP)/test/startup.c sqlite3.c $(LDFLAGS.libsqlite3)
xbin: startup$(T.exe)

KV_OPT += -DSQLITE_DIRECT_OVERFLOW_READ

kvtest$(T.exe):	$(TOP)/test/kvtest.c sqlite3.c
	$(T.link) $(KV_OPT) -o $@ $(TOP)/test/kvtest.c sqlite3.c \
		$(LDFLAGS.libsqlite3)
xbin: kvtest$(T.exe)

#
# rbu$(T.exe) requires building with -DSQLITE_ENABLE_RBU, which
# specifically does not have an --enable-rbu flag in the configure
# script.
rbu$(T.exe): $(TOP)/ext/rbu/rbu.c $(TOP)/ext/rbu/sqlite3rbu.c sqlite3.o
	$(T.link) -I. -o $@ $(TOP)/ext/rbu/rbu.c sqlite3.o $(LDFLAGS.libsqlite3)

loadfts$(T.exe): $(TOP)/tool/loadfts.c $(libsqlite3.LIB)
	$(T.link) $(TOP)/tool/loadfts.c $(libsqlite3.LIB) \
		-o $@ $(LDFLAGS.libsqlite3)
xbin: loadfts$(T.exe)

# This target will fail if the SQLite amalgamation contains any exported
# symbols that do not begin with "sqlite3_". It is run as part of the
# releasetest.tcl script.
#
VALIDIDS=' sqlite3(changeset|changegroup|session|rebaser)?_'
checksymbols: sqlite3.o
	nm -g --defined-only sqlite3.o
	nm -g --defined-only sqlite3.o | egrep -v $(VALIDIDS); test $$? -ne 0
	echo '0 errors out of 1 tests'

# Build the amalgamation-autoconf package.  The amalgamation-tarball target builds
# a tarball named for the version number.  Ex:  sqlite-autoconf-3110000.tar.gz.
# The snapshot-tarball target builds a tarball named by the SHA3 hash
#
amalgamation-tarball: sqlite3.c sqlite3rc.h
	TOP=$(TOP) sh $(TOP)/tool/mkautoconfamal.sh --normal

snapshot-tarball: sqlite3.c sqlite3rc.h
	TOP=$(TOP) sh $(TOP)/tool/mkautoconfamal.sh --snapshot

# Build a ZIP archive snapshot of the latest check-in.
#
sqlite-src.zip:	$(TOP)/tool/mksrczip.tcl
	$(TCLSH_CMD) $(TOP)/tool/mksrczip.tcl

# Build a ZIP archive of the amalgamation
#
sqlite-amalgamation.zip:	$(TOP)/tool/mkamalzip.tcl sqlite3.c sqlite3.h shell.c sqlite3ext.h
	$(TCLSH_CMD) $(TOP)/tool/mkamalzip.tcl

# Build all the source code deliverables
#
src-archives: sqlite-amalgamation.zip amalgamation-tarball sqlite-src.zip
	ls -ltr *.zip *.tar.gz | tail -3

# Build a ZIP archive containing various command-line tools.
#
tool-zip:	sqlite3$(T.exe) sqldiff$(T.exe) \
            sqlite3_rsync$(T.exe) $(TOP)/tool/mktoolzip.tcl
	strip sqlite3$(T.exe) sqldiff$(T.exe) sqlite3_rsync$(T.exe)
	$(TCLSH_CMD) $(TOP)/tool/mktoolzip.tcl

snapshot-zip:	testfixture$(T.exe) sqlite3$(T.exe) sqldiff$(T.exe) \
            sqlite3_rsync$(T.exe) $(TOP)/tool/mktoolzip.tcl
	strip sqlite3$(T.exe) sqldiff$(T.exe) sqlite3_rsync$(T.exe)
	$(TCLSH_CMD) $(TOP)/tool/mktoolzip.tcl --snapshot

clean-tool-zip:
	rm -f sqlite-tools-*.zip

clean: clean-tool-zip

#
# The next few rules are used to support the "threadtest" target. Building
# threadtest runs a few thread-safety tests that are implemented in C. This
# target is invoked by the releasetest.tcl script.
#
THREADTEST3_SRC = $(TOP)/test/threadtest3.c    \
                  $(TOP)/test/tt3_checkpoint.c \
                  $(TOP)/test/tt3_index.c      \
                  $(TOP)/test/tt3_vacuum.c      \
                  $(TOP)/test/tt3_stress.c      \
                  $(TOP)/test/tt3_lookaside1.c

threadtest3$(T.exe): sqlite3.o $(THREADTEST3_SRC)
	$(T.link) $(TOP)/test/threadtest3.c $(TOP)/src/test_multiplex.c sqlite3.o \
		-o $@ $(LDFLAGS.libsqlite3)
xbin: threadtest3$(T.exe)

threadtest: threadtest3$(T.exe)
	./threadtest3$(T.exe)

threadtest5: sqlite3.c $(TOP)/test/threadtest5.c
	$(T.link) $(TOP)/test/threadtest5.c sqlite3.c -o $@ $(LDFLAGS.libsqlite3)
xbin: threadtest5

#
# STATIC_CLI_SHELL = 1 to statically link sqlite3$(T.exe), else
# 0. Requires static versions of all requisite libraries. Primarily
# intended for use with static-friendly environments like Alpine
# Linux.
#
STATIC_CLI_SHELL ?= 0
#
# sqlite3-shell-static.flags.N = N is $(STATIC_CLI_SHELL)
#
sqlite3-shell-static.flags.1 = -static
sqlite3-shell-static.flags.0 =
#
# When building sqlite3$(T.exe) we specifically embed a copy of
# sqlite3.c, and not link to libsqlite3.so or libsqlite3.a, because
# the shell needs to be able to enable arbitrary library features,
# some of which have significant performance impacts. For example,,
# SQLITE_ENABLE_EXPLAIN_COMMENTS has been measured as having a 5.2%
# runtime performance hit, which is fine for use in the shell but is
# not appropriate for the canonical library build.
#
sqlite3$(T.exe):	shell.c sqlite3.c $(TEST_COMPILE_DEP)
	$(call T.testlink,$(sqlite3-shell-static.flags.$(STATIC_CLI_SHELL)) \
		$(CFLAGS.readline) $(SHELL_OPT) $(CFLAGS.icu),shell.c sqlite3.c,\
		$(LDFLAGS.libsqlite3) $(LDFLAGS.readline))
#
# Build sqlite3$(T.exe) by default except in wasi-sdk builds.  Yes, the
# semantics of 0 and 1 are confusingly swapped here.
#
sqlite3$(T.exe)-1:
sqlite3$(T.exe)-0: sqlite3$(T.exe)
# Doltlite: doltlite binary is the default (built via all: doltlite rule above).
# Stock sqlite3 shell can still be built explicitly: make sqlite3
# all: sqlite3$(T.exe)-$(HAVE_WASI_SDK)

# The "sqlite3d" CLI is build using separate source files.  This
# is useful during development and debugging.
#
sqlite3d$(T.exe):	shell.c $(LIBOBJS0)
	$(T.link) -o $@ \
		shell.c $(LIBOBJS0) \
		$(CFLAGS.readline) $(SHELL_OPT) \
		$(LDFLAGS.libsqlite3) $(LDFLAGS.readline)

# Doltlite: the default binary name for this fork.
# Uses non-amalgamation build with the prolly tree engine.
# Rename main→sqlite3_shell_main so our wrapper can provide main()
shell_renamed.c: shell.c
	sed 's/^int SQLITE_CDECL main(/int SQLITE_CDECL sqlite3_shell_main(/' shell.c > $@

doltlite$(T.exe):	shell_renamed.c $(TOP)/src/shell_wrapper.c $(LIBOBJS0)
	$(T.link) -o $@ \
		shell_renamed.c $(TOP)/src/shell_wrapper.c $(LIBOBJS0) \
		$(CFLAGS.readline) $(SHELL_OPT) \
		$(LDFLAGS.libsqlite3) $(LDFLAGS.readline)

# Doltlite crash-test shell: same CLI surface as doltlite, but linked
# with the TCL/test-only pieces needed by SQLITE_TEST builds.
doltlite-crashtest$(T.exe): $(T.tcl.env.sh) has_tclsh85 shell_renamed.c $(TOP)/src/shell_wrapper.c $(LIBOBJS0) $(TOP)/ext/fts3/fts3_term.c
	$(T.link.tcl) -DSQLITE_TEST=1 -DSQLITE_CRASH_TEST=1 \
		-DSQLITE_CORE -DBUILD_sqlite -DSQLITE_PRIVATE="" -o $@ \
		shell_renamed.c $(TOP)/src/shell_wrapper.c $(LIBOBJS0) \
		$(TOP)/ext/fts3/fts3_term.c \
		$(CFLAGS.readline) $(SHELL_OPT) \
		$$TCL_LIB_SPEC $$TCL_INCLUDE_SPEC $$TCL_LIBS \
		-L/usr/local/lib -L/opt/homebrew/lib \
		$(LDFLAGS.libsqlite3) $(LDFLAGS.readline)

crash_recovery_test_sqlite_test$(T.exe): $(T.tcl.env.sh) has_tclsh85 $(TOP)/test/crash_recovery_test.c $(LIBOBJS0) $(TOP)/ext/fts3/fts3_term.c
	$(T.link.tcl) -DSQLITE_TEST=1 -DSQLITE_CRASH_TEST=1 \
		-DSQLITE_CORE -DBUILD_sqlite -DSQLITE_PRIVATE="" -o $@ \
		$(TOP)/test/crash_recovery_test.c $(TOP)/ext/fts3/fts3_term.c $(LIBOBJS0) \
		$(SHELL_OPT) \
		$$TCL_LIB_SPEC $$TCL_INCLUDE_SPEC $$TCL_LIBS \
		-L/usr/local/lib -L/opt/homebrew/lib \
		-lz -lpthread -lm

# These C probes link directly against libdoltlite.a.
DOLTLITE_C_TEST_HDRS = \
	$(TOP)/test/lib/test_tmpdir.h \
	$(TOP)/test/lib/c_test_common.h \
	$(TOP)/test/lib/c_test_sql.h \
	$(TOP)/test/lib/c_test_retry.h

DOLTLITE_C_TESTS = \
	ancestor_test$(T.exe) \
	sql_transaction_test$(T.exe) \
	cross_branch_test$(T.exe) \
	concurrent_write_test$(T.exe) \
	concurrent_commit_test$(T.exe) \
	concurrent_stress_test$(T.exe) \
	prolly_txn_stress_test$(T.exe) \
	vc_concurrency_test$(T.exe) \
	vc_ref_mutation_stress_test$(T.exe) \
	multi_process_test$(T.exe) \
	multi_process_gc_test$(T.exe) \
	multi_process_merge_rebase_test$(T.exe) \
	multi_process_peer_write_test$(T.exe) \
	invariant_test$(T.exe) \
	corruption_test$(T.exe) \
	gc_tip_survival_test$(T.exe) \
	detached_head_test$(T.exe) \
	prepared_stmt_reuse_test$(T.exe) \
	catalog_serialize_determinism_test$(T.exe) \
	clone_error_code_test$(T.exe) \
	three_way_diff_test$(T.exe) \
	three_way_merge_fast_test$(T.exe) \
	prolly_cache_budget_test$(T.exe) \
	prolly_hashset_test$(T.exe) \
	prolly_chunker_boundary_test$(T.exe) \
	prolly_node_search_test$(T.exe) \
	prolly_mutmap_order_test$(T.exe) \
	prolly_btree_saveposition_test$(T.exe) \
	scoped_refs_push_test$(T.exe) \
	remote_chunk_integrity_test$(T.exe) \
	remote_partial_push_test$(T.exe) \
	chunk_source_test$(T.exe) \
	dump_test$(T.exe) \
	sequence_reload_test$(T.exe) \
	chunk_store_fork_lock_test$(T.exe) \
	chunk_store_put_bounds_test$(T.exe) \
	chunk_store_read_batch_test$(T.exe) \
	remotesrv_init_failure_test$(T.exe) \
	commit_deserialize_test$(T.exe) \
	serialize_pending_test$(T.exe) \
	readonly_reader_writer_test$(T.exe) \
	authorizer_internal_sql_test$(T.exe) \
	vc_result_code_test$(T.exe) \
	vc_commit_hook_test$(T.exe) \
	integrity_check_counts_test$(T.exe) \
	count_range_override_test$(T.exe) \
	vc_cas_swallow_test$(T.exe) \
	remote_push_lock_busy_test$(T.exe) \
	fetch_tracking_order_test$(T.exe) \
	http_conn_lost_test$(T.exe) \
	creds_connection_test$(T.exe) \
	http_transfer_test$(T.exe) \
	file_remote_read_lock_test$(T.exe) \
	fetch_download_lock_test$(T.exe) \
	push_tracking_precondition_test$(T.exe) \
	record_info_stack_test$(T.exe) \
	sortkey_test$(T.exe) \
	oom_dolt_fault_test$(T.exe) \
	crash_recovery_test$(T.exe) \
	concurrent_branch_test$(T.exe) \
	concurrent_refs_merge_test$(T.exe) \
	vc_model_stress_test$(T.exe)

$(DOLTLITE_C_TESTS) doltlite_regression_test_c$(T.exe): $(DOLTLITE_C_TEST_HDRS)

vc_model_stress_test$(T.exe): $(TOP)/test/vc_model_stress_test.c libdoltlite$(T.lib)
	$(T.link) -I. -I$(TOP)/src -o $@ $(TOP)/test/vc_model_stress_test.c \
		libdoltlite$(T.lib) -lz -lpthread -lm

serialize_pending_test$(T.exe): $(TOP)/test/serialize_pending_test.c $(TOP)/test/lib/temp_db_dir.h libdoltlite$(T.lib)
	$(T.link) -I. -I$(TOP)/src -o $@ $(TOP)/test/serialize_pending_test.c \
		libdoltlite$(T.lib) -lz -lpthread -lm

ancestor_test$(T.exe): $(TOP)/test/ancestor_test.c libdoltlite$(T.lib)
	$(T.link) -I. -I$(TOP)/src -o $@ $(TOP)/test/ancestor_test.c \
		libdoltlite$(T.lib) -lz -lpthread -lm

authorizer_internal_sql_test$(T.exe): $(TOP)/test/authorizer_internal_sql_test.c libdoltlite$(T.lib)
	$(T.link) -I. -I$(TOP)/src -o $@ $(TOP)/test/authorizer_internal_sql_test.c \
		libdoltlite$(T.lib) -lz -lpthread -lm

vc_result_code_test$(T.exe): $(TOP)/test/vc_result_code_test.c libdoltlite$(T.lib)
	$(T.link) -I. -I$(TOP)/src -o $@ $(TOP)/test/vc_result_code_test.c \
		libdoltlite$(T.lib) -lz -lpthread -lm

vc_commit_hook_test$(T.exe): $(TOP)/test/vc_commit_hook_test.c libdoltlite$(T.lib)
	$(T.link) -I. -I$(TOP)/src -o $@ $(TOP)/test/vc_commit_hook_test.c \
		libdoltlite$(T.lib) -lz -lpthread -lm

integrity_check_counts_test$(T.exe): $(TOP)/test/integrity_check_counts_test.c libdoltlite$(T.lib)
	$(T.link) -I. -I$(TOP)/src -o $@ $(TOP)/test/integrity_check_counts_test.c \
		libdoltlite$(T.lib) -lz -lpthread -lm

count_range_override_test$(T.exe): $(TOP)/test/count_range_override_test.c libdoltlite$(T.lib)
	$(T.link) -I. -I$(TOP)/src -o $@ $(TOP)/test/count_range_override_test.c \
		libdoltlite$(T.lib) -lz -lpthread -lm

vc_cas_swallow_test$(T.exe): $(TOP)/test/vc_cas_swallow_test.c libdoltlite$(T.lib)
	$(T.link) -I. -I$(TOP)/src -o $@ $(TOP)/test/vc_cas_swallow_test.c \
		libdoltlite$(T.lib) -lz -lpthread -lm

remote_push_lock_busy_test$(T.exe): $(TOP)/test/remote_push_lock_busy_test.c libdoltlite$(T.lib)
	$(T.link) -I. -I$(TOP)/src -o $@ $(TOP)/test/remote_push_lock_busy_test.c \
		libdoltlite$(T.lib) -lz -lpthread -lm

fetch_tracking_order_test$(T.exe): $(TOP)/test/fetch_tracking_order_test.c libdoltlite$(T.lib)
	$(T.link) -I. -I$(TOP)/src -o $@ $(TOP)/test/fetch_tracking_order_test.c \
		libdoltlite$(T.lib) -lz -lpthread -lm

creds_connection_test$(T.exe): $(TOP)/test/creds_connection_test.c libdoltlite$(T.lib)
	$(T.link) -I. -I$(TOP)/src -o $@ $(TOP)/test/creds_connection_test.c \
		libdoltlite$(T.lib) -lz -lpthread -lm

http_transfer_test$(T.exe): $(TOP)/test/http_transfer_test.c libdoltlite$(T.lib)
	$(T.link) -I. -I$(TOP)/src -o $@ $(TOP)/test/http_transfer_test.c \
		libdoltlite$(T.lib) -lz -lpthread -lm

http_conn_lost_test$(T.exe): $(TOP)/test/http_conn_lost_test.c libdoltlite$(T.lib)
	$(T.link) -I. -I$(TOP)/src -o $@ $(TOP)/test/http_conn_lost_test.c \
		libdoltlite$(T.lib) -lz -lpthread -lm

file_remote_read_lock_test$(T.exe): $(TOP)/test/file_remote_read_lock_test.c libdoltlite$(T.lib)
	$(T.link) -I. -I$(TOP)/src -o $@ $(TOP)/test/file_remote_read_lock_test.c \
		libdoltlite$(T.lib) -lz -lpthread -lm

fetch_download_lock_test$(T.exe): $(TOP)/test/fetch_download_lock_test.c libdoltlite$(T.lib)
	$(T.link) -I. -I$(TOP)/src -o $@ $(TOP)/test/fetch_download_lock_test.c \
		libdoltlite$(T.lib) -lz -lpthread -lm

push_tracking_precondition_test$(T.exe): $(TOP)/test/push_tracking_precondition_test.c libdoltlite$(T.lib)
	$(T.link) -I. -I$(TOP)/src -o $@ $(TOP)/test/push_tracking_precondition_test.c \
		libdoltlite$(T.lib) -lz -lpthread -lm

record_info_stack_test$(T.exe): $(TOP)/test/record_info_stack_test.c libdoltlite$(T.lib)
	$(T.link) -I. -I$(TOP)/src -o $@ $(TOP)/test/record_info_stack_test.c \
		libdoltlite$(T.lib) -lz -lpthread -lm

sortkey_test$(T.exe): $(TOP)/test/sortkey_test.c libdoltlite$(T.lib)
	$(T.link) -I. -I$(TOP)/src -o $@ $(TOP)/test/sortkey_test.c \
		libdoltlite$(T.lib) -lz -lpthread -lm

readonly_reader_writer_test$(T.exe): $(TOP)/test/readonly_reader_writer_test.c libdoltlite$(T.lib)
	$(T.link) -I. -I$(TOP)/src -o $@ $(TOP)/test/readonly_reader_writer_test.c \
		libdoltlite$(T.lib) -lz -lpthread -lm

clone_error_code_test$(T.exe): $(TOP)/test/clone_error_code_test.c libdoltlite$(T.lib)
	$(T.link) -I. -I$(TOP)/src -o $@ $(TOP)/test/clone_error_code_test.c \
		libdoltlite$(T.lib) -lz -lpthread -lm

sql_transaction_test$(T.exe): $(TOP)/test/sql_transaction_test.c libdoltlite$(T.lib)
	$(T.link) -I. -I$(TOP)/src -o $@ $(TOP)/test/sql_transaction_test.c \
		libdoltlite$(T.lib) -lz -lpthread -lm

cross_branch_test$(T.exe): $(TOP)/test/cross_branch_test.c libdoltlite$(T.lib)
	$(T.link) -I. -I$(TOP)/src -o $@ $(TOP)/test/cross_branch_test.c \
		libdoltlite$(T.lib) -lz -lpthread -lm

concurrent_write_test$(T.exe): $(TOP)/test/concurrent_write_test.c libdoltlite$(T.lib)
	$(T.link) -I. -I$(TOP)/src -o $@ $(TOP)/test/concurrent_write_test.c \
		libdoltlite$(T.lib) -lz -lpthread -lm

concurrent_commit_test$(T.exe): $(TOP)/test/concurrent_commit_test.c libdoltlite$(T.lib)
	$(T.link) -I. -I$(TOP)/src -o $@ $(TOP)/test/concurrent_commit_test.c \
		libdoltlite$(T.lib) -lz -lpthread -lm

concurrent_stress_test$(T.exe): $(TOP)/test/concurrent_stress_test.c libdoltlite$(T.lib)
	$(T.link) -I. -I$(TOP)/src -o $@ $(TOP)/test/concurrent_stress_test.c \
		libdoltlite$(T.lib) -lz -lpthread -lm

prolly_txn_stress_test$(T.exe): $(TOP)/test/prolly_txn_stress_test.c libdoltlite$(T.lib)
	$(T.link) -I. -I$(TOP)/src -o $@ $(TOP)/test/prolly_txn_stress_test.c \
		libdoltlite$(T.lib) -lz -lpthread -lm

vc_concurrency_test$(T.exe): $(TOP)/test/vc_concurrency_test.c libdoltlite$(T.lib)
	$(T.link) -I. -I$(TOP)/src -o $@ $(TOP)/test/vc_concurrency_test.c \
		libdoltlite$(T.lib) -lz -lpthread -lm

vc_ref_mutation_stress_test$(T.exe): $(TOP)/test/vc_ref_mutation_stress_test.c libdoltlite$(T.lib)
	$(T.link) -I. -I$(TOP)/src -o $@ $(TOP)/test/vc_ref_mutation_stress_test.c \
		libdoltlite$(T.lib) -lz -lpthread -lm

multi_process_test$(T.exe): $(TOP)/test/multi_process_test.c libdoltlite$(T.lib)
	$(T.link) -I. -I$(TOP)/src -o $@ $(TOP)/test/multi_process_test.c \
		libdoltlite$(T.lib) -lz -lpthread -lm

multi_process_gc_test$(T.exe): $(TOP)/test/multi_process_gc_test.c libdoltlite$(T.lib)
	$(T.link) -I. -I$(TOP)/src -o $@ $(TOP)/test/multi_process_gc_test.c \
		libdoltlite$(T.lib) -lz -lpthread -lm

multi_process_merge_rebase_test$(T.exe): $(TOP)/test/multi_process_merge_rebase_test.c libdoltlite$(T.lib)
	$(T.link) -I. -I$(TOP)/src -o $@ $(TOP)/test/multi_process_merge_rebase_test.c \
		libdoltlite$(T.lib) -lz -lpthread -lm

multi_process_peer_write_test$(T.exe): $(TOP)/test/multi_process_peer_write_test.c libdoltlite$(T.lib)
	$(T.link) -I. -I$(TOP)/src -o $@ $(TOP)/test/multi_process_peer_write_test.c \
		libdoltlite$(T.lib) -lz -lpthread -lm

sequence_reload_test$(T.exe): $(TOP)/test/sequence_reload_test.c libdoltlite$(T.lib)
	$(T.link) -I. -I$(TOP)/src -o $@ $(TOP)/test/sequence_reload_test.c \
		libdoltlite$(T.lib) -lz -lpthread -lm

chunk_store_fork_lock_test$(T.exe): $(TOP)/test/chunk_store_fork_lock_test.c libdoltlite$(T.lib)
	$(T.link) -I. -I$(TOP)/src -o $@ $(TOP)/test/chunk_store_fork_lock_test.c \
		libdoltlite$(T.lib) -lz -lpthread -lm

chunk_store_put_bounds_test$(T.exe): $(TOP)/test/chunk_store_put_bounds_test.c libdoltlite$(T.lib)
	$(T.link) -I. -I$(TOP)/src -o $@ $(TOP)/test/chunk_store_put_bounds_test.c \
		libdoltlite$(T.lib) -lz -lpthread -lm

chunk_store_read_batch_test$(T.exe): $(TOP)/test/chunk_store_read_batch_test.c libdoltlite$(T.lib)
	$(T.link) -I. -I$(TOP)/src -o $@ $(TOP)/test/chunk_store_read_batch_test.c \
		libdoltlite$(T.lib) -lz -lpthread -lm

remotesrv_init_failure_test$(T.exe): $(TOP)/test/remotesrv_init_failure_test.c libdoltlite$(T.lib)
	$(T.link) -I. -I$(TOP)/src -o $@ $(TOP)/test/remotesrv_init_failure_test.c \
		libdoltlite$(T.lib) -lz -lpthread -lm

# commit_deserialize_test includes doltlite_commit.h (which pulls sqliteInt.h),
# so it needs the DoltLite defines; the deserializer is an exported entry point,
# so it links the static archive.
commit_deserialize_test$(T.exe): $(TOP)/test/commit_deserialize_test.c libdoltlite$(T.lib)
	$(T.link) -I. -I$(TOP)/src -DDOLTLITE_PROLLY=1 -D_HAVE_SQLITE_CONFIG_H \
		-o $@ $(TOP)/test/commit_deserialize_test.c \
		libdoltlite$(T.lib) -lz -lpthread -lm

invariant_test$(T.exe): $(TOP)/test/invariant_test.c libdoltlite$(T.lib)
	$(T.link) -I. -I$(TOP)/src -o $@ $(TOP)/test/invariant_test.c \
		libdoltlite$(T.lib) -lz -lpthread -lm

corruption_test$(T.exe): $(TOP)/test/corruption_test.c libdoltlite$(T.lib)
	$(T.link) -I. -I$(TOP)/src -o $@ $(TOP)/test/corruption_test.c \
		libdoltlite$(T.lib) -lz -lpthread -lm

gc_tip_survival_test$(T.exe): $(TOP)/test/gc_tip_survival_test.c libdoltlite$(T.lib)
	$(T.link) -I. -I$(TOP)/src -o $@ $(TOP)/test/gc_tip_survival_test.c \
		libdoltlite$(T.lib) -lz -lpthread -lm

detached_head_test$(T.exe): $(TOP)/test/detached_head_test.c libdoltlite$(T.lib)
	$(T.link) -I. -I$(TOP)/src -o $@ $(TOP)/test/detached_head_test.c \
		libdoltlite$(T.lib) -lz -lpthread -lm

prepared_stmt_reuse_test$(T.exe): $(TOP)/test/prepared_stmt_reuse_test.c $(TOP)/test/lib/temp_db_dir.h libdoltlite$(T.lib)
	$(T.link) -I. -I$(TOP)/src -o $@ $(TOP)/test/prepared_stmt_reuse_test.c \
		libdoltlite$(T.lib) -lz -lpthread -lm

catalog_serialize_determinism_test$(T.exe): $(TOP)/test/catalog_serialize_determinism_test.c libdoltlite$(T.lib)
	$(T.link) -I. -I$(TOP)/src -o $@ $(TOP)/test/catalog_serialize_determinism_test.c \
		libdoltlite$(T.lib) -lz -lpthread -lm

# three_way_diff_test pokes prolly internals directly; needs sqliteInt.h
# (-I. brings in sqlite_cfg.h, -I$(TOP)/src brings in sqliteInt.h and the
# prolly_*.h headers) and the LIBOBJS0 objects (not the static archive, since
# the test references prolly_* symbols that the linker may otherwise drop).
three_way_diff_test$(T.exe): $(TOP)/test/three_way_diff_test.c $(LIBOBJS0)
	$(T.link) -I. -I$(TOP)/src -DDOLTLITE_PROLLY=1 -D_HAVE_SQLITE_CONFIG_H \
		-o $@ $(TOP)/test/three_way_diff_test.c $(LIBOBJS0) \
		-lz -lpthread -lm

three_way_merge_fast_test$(T.exe): $(TOP)/test/three_way_merge_fast_test.c $(LIBOBJS0)
	$(T.link) -I. -I$(TOP)/src -DDOLTLITE_PROLLY=1 -D_HAVE_SQLITE_CONFIG_H \
		-o $@ $(TOP)/test/three_way_merge_fast_test.c $(LIBOBJS0) \
		-lz -lpthread -lm

# prolly_hashset_test includes prolly_hashset.h (which pulls sqliteInt.h via
# prolly_hash.h), so it needs the same defines as three_way_diff_test; the
# hashset entry points are exported, so it links the static archive.
prolly_hashset_test$(T.exe): $(TOP)/test/prolly_hashset_test.c libdoltlite$(T.lib)
	$(T.link) -I. -I$(TOP)/src -DDOLTLITE_PROLLY=1 -D_HAVE_SQLITE_CONFIG_H \
		-o $@ $(TOP)/test/prolly_hashset_test.c \
		libdoltlite$(T.lib) -lz -lpthread -lm

prolly_cache_budget_test$(T.exe): $(TOP)/test/prolly_cache_budget_test.c libdoltlite$(T.lib)
	$(T.link) -I. -I$(TOP)/src -DDOLTLITE_PROLLY=1 -D_HAVE_SQLITE_CONFIG_H \
		-o $@ $(TOP)/test/prolly_cache_budget_test.c \
		libdoltlite$(T.lib) -lz -lpthread -lm

prolly_chunker_boundary_test$(T.exe): $(TOP)/test/prolly_chunker_boundary_test.c libdoltlite$(T.lib)
	$(T.link) -I. -I$(TOP)/src -DDOLTLITE_PROLLY=1 -D_HAVE_SQLITE_CONFIG_H \
		-o $@ $(TOP)/test/prolly_chunker_boundary_test.c \
		libdoltlite$(T.lib) -lz -lpthread -lm

prolly_node_search_test$(T.exe): $(TOP)/test/prolly_node_search_test.c libdoltlite$(T.lib)
	$(T.link) -I. -I$(TOP)/src -DDOLTLITE_PROLLY=1 -D_HAVE_SQLITE_CONFIG_H \
		-o $@ $(TOP)/test/prolly_node_search_test.c \
		libdoltlite$(T.lib) -lz -lpthread -lm

prolly_mutmap_order_test$(T.exe): $(TOP)/test/prolly_mutmap_order_test.c libdoltlite$(T.lib)
	$(T.link) -I. -I$(TOP)/src -DDOLTLITE_PROLLY=1 -D_HAVE_SQLITE_CONFIG_H \
		-o $@ $(TOP)/test/prolly_mutmap_order_test.c \
		libdoltlite$(T.lib) -lz -lpthread -lm

prolly_btree_saveposition_test$(T.exe): $(TOP)/test/prolly_btree_saveposition_test.c libdoltlite$(T.lib)
	$(T.link) -I. -I$(TOP)/src -DDOLTLITE_PROLLY=1 -D_HAVE_SQLITE_CONFIG_H \
		-o $@ $(TOP)/test/prolly_btree_saveposition_test.c \
		libdoltlite$(T.lib) -lz -lpthread -lm

# scoped_refs_push_test drives the push-scope validator directly; like the
# other prolly-internal tests it needs the DoltLite defines and links the
# static archive for the exported doltliteValidateScopedRefsUpdate entry point.
scoped_refs_push_test$(T.exe): $(TOP)/test/scoped_refs_push_test.c libdoltlite$(T.lib)
	$(T.link) -I. -I$(TOP)/src -DDOLTLITE_PROLLY=1 -D_HAVE_SQLITE_CONFIG_H \
		-o $@ $(TOP)/test/scoped_refs_push_test.c \
		libdoltlite$(T.lib) -lz -lpthread -lm

remote_chunk_integrity_test$(T.exe): $(TOP)/test/remote_chunk_integrity_test.c libdoltlite$(T.lib)
	$(T.link) -I. -I$(TOP)/src -DDOLTLITE_PROLLY=1 -D_HAVE_SQLITE_CONFIG_H \
		-o $@ $(TOP)/test/remote_chunk_integrity_test.c \
		libdoltlite$(T.lib) -lz -lpthread -lm

remote_partial_push_test$(T.exe): $(TOP)/test/remote_partial_push_test.c libdoltlite$(T.lib)
	$(T.link) -I. -I$(TOP)/src -I$(TOP)/test -DDOLTLITE_PROLLY=1 -D_HAVE_SQLITE_CONFIG_H \
		-o $@ $(TOP)/test/remote_partial_push_test.c \
		libdoltlite$(T.lib) -lz -lpthread -lm

dump_test$(T.exe): $(TOP)/test/dump_test.c libdoltlite$(T.lib)
	$(T.link) -I. -I$(TOP)/src -DDOLTLITE_PROLLY=1 -D_HAVE_SQLITE_CONFIG_H \
		-o $@ $(TOP)/test/dump_test.c \
		libdoltlite$(T.lib) -lz -lpthread -lm

chunk_source_test$(T.exe): $(TOP)/test/chunk_source_test.c libdoltlite$(T.lib)
	$(T.link) -I. -I$(TOP)/src -DDOLTLITE_PROLLY=1 -D_HAVE_SQLITE_CONFIG_H \
		-o $@ $(TOP)/test/chunk_source_test.c \
		libdoltlite$(T.lib) -lz -lpthread -lm

# oom_dolt_fault_test installs a wrapper allocator that fails the Nth
# malloc, then sweeps N across a series of dolt_* operations. Forks
# per-iteration so crashes in dolt_* OOM paths show up as child signals
# rather than killing the whole run.
oom_dolt_fault_test$(T.exe): $(TOP)/test/oom_dolt_fault_test.c libdoltlite$(T.lib)
	$(T.link) -I. -I$(TOP)/src -o $@ $(TOP)/test/oom_dolt_fault_test.c \
		libdoltlite$(T.lib) -lz -lpthread -lm

crash_recovery_test$(T.exe): $(TOP)/test/crash_recovery_test.c libdoltlite$(T.lib)
	$(T.link) -I. -I$(TOP)/src -o $@ $(TOP)/test/crash_recovery_test.c \
		libdoltlite$(T.lib) -lz -lpthread -lm

concurrent_branch_test$(T.exe): $(TOP)/test/concurrent_branch_test.c libdoltlite$(T.lib)
	$(T.link) -I. -I$(TOP)/src -o $@ $(TOP)/test/concurrent_branch_test.c \
		libdoltlite$(T.lib) -lz -lpthread -lm

concurrent_refs_merge_test$(T.exe): $(TOP)/test/concurrent_refs_merge_test.c libdoltlite$(T.lib)
	$(T.link) -I. -I$(TOP)/src -o $@ $(TOP)/test/concurrent_refs_merge_test.c \
		libdoltlite$(T.lib) -lz -lpthread -lm

doltlite-c-tests-build: $(DOLTLITE_C_TESTS)

doltlite_regression_test_c$(T.exe): $(TOP)/test/doltlite_regression_test_c.c libdoltlite$(T.lib)
	$(T.link) -I. -I$(TOP)/src -o $@ \
		$(TOP)/test/doltlite_regression_test_c.c \
		libdoltlite$(T.lib) -lz -lpthread -lm

doltlite-regression-test-c-build: doltlite_regression_test_c$(T.exe)

# Run all orphan C tests via the suite-aware runner script. CI invokes the
# deterministic coverage and specialized stress sets separately; this target
# remains the convenient local entry point for both sets.
c-tests: doltlite-c-tests-build
	bash $(TOP)/test/run_c_tests.sh .

#
# libdoltlite: static and shared libraries with prolly tree engine.
# These use the non-amalgamation objects (LIBOBJS0) which include the
# Dolt version control functions, unlike libsqlite3 which uses the
# amalgamation.
#
# The shared library is named libdoltlite0 in the Debian package to
# signal ABI version 0. To make that meaningful (and to let future
# libdoltlite1 co-install with libdoltlite0), we set a SONAME of
# libdoltlite.so.0 at link time on Linux. On Darwin we set the
# install_name to libdoltlite.dylib via the inherited (substituted)
# os-specific LDFLAGS from libsqlite3; we keep that as-is rather than
# baking in a versioned dylib name because Homebrew (the only macOS
# distribution channel) re-links anyway and an unversioned dylib is
# what the formula expects.
#
# ar adds members without dropping old ones, so an archive left by the other
# value of DOLTLITE_SINGLE_FILE would end up holding the engine twice.
libdoltlite$(T.lib):	$(LIBOBJS0)
	rm -f $@
	$(AR) $(AR.flags) $@ $(LIBOBJS0)

LDFLAGS.libdoltlite.os-specific = $(subst $(libsqlite3.DLL),libdoltlite$(T.dll),$(LDFLAGS.libsqlite3.os-specific))
# On Linux (T.dll==.so), force a SONAME of libdoltlite.so.0 regardless
# of how --soname=... was passed to libsqlite3, so that dlopen of
# "libdoltlite.so.0" and ld of "-ldoltlite" both find the same file.
# Empty on Darwin (T.dll==.dylib) and on Windows-side builds.
libdoltlite.comma := ,
LDFLAGS.libdoltlite.soname = $(if $(filter .so,$(T.dll)),-Wl$(libdoltlite.comma)-soname$(libdoltlite.comma)libdoltlite.so.0,)

# Restrict the shared library's export table to sqlite3_* plus DoltLite's
# documented embedding entry points. Unfiltered, the link also exports every
# cross-file prolly/chunk/doltlite helper and all of vendored mbedtls, BLAKE3
# and ed25519, which collides with a host that links any of those itself.
# The static archive is deliberately unfiltered: the C unit tests link it and
# call internals directly.
libdoltlite.exports.file = $(if $(filter .so,$(T.dll)),$(TOP)/src/libdoltlite.map,$(if $(filter .dylib,$(T.dll)),$(TOP)/src/libdoltlite.sym,))
libdoltlite.exports.flag = $(if $(filter .so,$(T.dll)),--version-script,$(if $(filter .dylib,$(T.dll)),-exported_symbols_list,))
LDFLAGS.libdoltlite.exports = $(if $(libdoltlite.exports.file),-Wl$(libdoltlite.comma)$(libdoltlite.exports.flag)$(libdoltlite.comma)$(libdoltlite.exports.file),)

# PE has no version-script equivalent, and the export lists above are globs
# that a .def cannot express, so the same export set is resolved against the
# objects here -- upstream generates sqlite3.def the same way. Naming an
# export table also settles what an unfiltered MinGW link only guesses at:
# its auto-export heuristic is disabled by any one dllexport anywhere in the
# link, which silently produced a DLL that dlopen'd but resolved no symbols.
# Data exports (sqlite3_version, sqlite3_temp_directory) carry the DATA
# keyword: without it the import library hands a consumer the address of the
# indirection slot instead of the variable.
libdoltlite.def: $(LIBOBJS0)
	echo EXPORTS > $@
	nm -g --defined-only $(LIBOBJS0) \
		| sed -n 's/^.*[[:space:]]T[[:space:]]_\{0,1\}\(sqlite3_[A-Za-z0-9_]*\)$$/\1/p' \
		| sort -u >> $@
	nm -g --defined-only $(LIBOBJS0) \
		| sed -n 's/^.*[[:space:]][RDB][[:space:]]_\{0,1\}\(sqlite3_[A-Za-z0-9_]*\)$$/\1 DATA/p' \
		| sort -u >> $@
	nm -g --defined-only $(LIBOBJS0) \
		| sed -n 's/^.*[[:space:]]T[[:space:]]_\{0,1\}\(doltliteServe[A-Za-z0-9_]*\)$$/\1/p' \
		| sort -u >> $@
	nm -g --defined-only $(LIBOBJS0) \
		| sed -n 's/^.*[[:space:]]T[[:space:]]_\{0,1\}\(doltlite_\(init_lazy\|set_chunk_source\)\)$$/\1/p' \
		| sort -u >> $@

libdoltlite.deffile = $(if $(filter .dll,$(T.dll)),libdoltlite.def,)
LDFLAGS.libdoltlite.runtime = $(if $(filter .dll,$(T.dll)),-static,)

libdoltlite$(T.dll):	$(LIBOBJS0) $(libdoltlite.exports.file) $(libdoltlite.deffile)
	$(T.link.shared) $(LDFLAGS.libdoltlite.runtime) -o $@ $(libdoltlite.deffile) $(LIBOBJS0) $(LDFLAGS.libsqlite3) \
		$(LDFLAGS.libdoltlite.os-specific) $(LDFLAGS.libdoltlite.soname) \
		$(LDFLAGS.libdoltlite.exports)
	$(if $(filter .so,$(T.dll)),ln -sf libdoltlite$(T.dll) libdoltlite$(T.dll).0)

doltlite-lib: libdoltlite$(T.lib) libdoltlite$(T.dll) doltlite.h
all: doltlite-lib

doltlite-remotesrv$(T.exe):	$(TOP)/src/remotesrv_main.c \
		$(TOP)/src/doltlite_parse.h $(LIBOBJS0)
	$(T.link) -o $@ $(TOP)/src/remotesrv_main.c $(LIBOBJS0) \
		$(LDFLAGS.libsqlite3)
all: doltlite-remotesrv$(T.exe)

# The Linux shared library carries SONAME libdoltlite.so.0, so that is the name
# a consumer resolves at runtime, not libdoltlite.so. Install it under the
# SONAME with the unversioned developer link beside it -- the same split the deb
# makes between libdoltlite0 and libdoltlite-dev. Darwin's install_name is the
# unversioned dylib, so there the suffix is empty and no link is made.
#
# Installing straight to the SONAME, rather than installing libdoltlite.so and
# renaming it, keeps this idempotent and never unlinks a working library before
# its replacement exists: a rename over the previous install would leave nothing
# behind if it failed, and re-running the install would rename the dev symlink
# onto its own target.
libdoltlite.soname.suffix = $(if $(filter .so,$(T.dll)),.0,)

install-doltlite-lib: libdoltlite$(T.lib) libdoltlite$(T.dll) $(install-dir.lib)
	$(INSTALL.noexec) libdoltlite$(T.lib) "$(install-dir.lib)"
	$(INSTALL) libdoltlite$(T.dll) \
		"$(install-dir.lib)/libdoltlite$(T.dll)$(libdoltlite.soname.suffix)"
	$(if $(libdoltlite.soname.suffix),ln -sf libdoltlite$(T.dll)$(libdoltlite.soname.suffix) "$(install-dir.lib)/libdoltlite$(T.dll)")

# The headers README tells embedders to include: doltlite.h for the SQLite C
# API under our name, doltlite_remotesrv.h for doltliteServeAsync et al. The
# deb and Homebrew packages install exactly these two; a source install has to
# provide the same names or "#include <doltlite.h>" only works from a package.
install-doltlite-headers: doltlite.h $(install-dir.include)
	$(INSTALL.noexec) doltlite.h "$(TOP)/src/doltlite_remotesrv.h" \
		"$(install-dir.include)"
install: install-doltlite-headers

install-shell-0: doltlite$(T.exe) doltlite-remotesrv$(T.exe) $(install-dir.bin)
	$(INSTALL) doltlite$(T.exe) doltlite-remotesrv$(T.exe) "$(install-dir.bin)"
install-shell-1:
install: install-shell-$(HAVE_WASI_SDK) install-doltlite-lib

# How to build sqldiff$(T.exe) depends on $(LINK_TOOLS_DYNAMICALLY)
#
sqldiff.0.deps = $(TOP)/tool/sqldiff.c $(TOP)/ext/misc/sqlite3_stdio.h sqlite3.o sqlite3.h
sqldiff.0.rules = $(T.link) -o $@ $(TOP)/tool/sqldiff.c sqlite3.o $(LDFLAGS.libsqlite3)
sqldiff.1.deps = $(TOP)/tool/sqldiff.c $(TOP)/ext/misc/sqlite3_stdio.h $(libsqlite3.DLL)
sqldiff.1.rules = $(T.link) -o $@ $(TOP)/tool/sqldiff.c -L. -lsqlite3 $(LDFLAGS.configure)
sqldiff$(T.exe): $(sqldiff.$(LINK_TOOLS_DYNAMICALLY).deps)
	$(sqldiff.$(LINK_TOOLS_DYNAMICALLY).rules)

install-diff: sqldiff$(T.exe) $(install-dir.bin)
	$(INSTALL) sqldiff$(T.exe) "$(install-dir.bin)"
#install: install-diff

dbhash$(T.exe):	$(TOP)/tool/dbhash.c sqlite3.o sqlite3.h
	$(T.link) -o $@ $(TOP)/tool/dbhash.c sqlite3.o $(LDFLAGS.libsqlite3)
xbin: dbhash$(T.exe)

RSYNC_SRC = \
  $(TOP)/tool/sqlite3_rsync.c \
  sqlite3.c

RSYNC_OPT = \
  -DSQLITE_ENABLE_DBPAGE_VTAB \
  -USQLITE_THREADSAFE \
  -DSQLITE_THREADSAFE=0 \
  -DSQLITE_OMIT_LOAD_EXTENSION \
  -DSQLITE_OMIT_DEPRECATED

sqlite3_rsync$(T.exe):	$(RSYNC_SRC)
	$(T.cc.sqlite) -o $@ $(RSYNC_OPT) $(RSYNC_SRC) $(LDFLAGS.libsqlite3)
xbin: sqlite3_rsync$(T.exe)

install-rsync: sqlite3_rsync$(T.exe) $(install-dir.bin)
	$(INSTALL) sqlite3_rsync$(T.exe) "$(install-dir.bin)"
#install: install-rsync

install-man1: $(install-dir.man1)
	$(INSTALL.noexec) "$(TOP)/sqlite3.1" "$(install-dir.man1)"
install: install-man1

#
# sqlite3.pc is typically generated by the configure script but could
# conceivably be generated by hand.
install-pc: sqlite3.pc $(install-dir.pkgconfig)
	$(INSTALL.noexec) sqlite3.pc "$(install-dir.pkgconfig)"

srcck1$(B.exe):	$(TOP)/tool/srcck1.c
	$(B.cc) -o srcck1$(B.exe) $(TOP)/tool/srcck1.c
xbin: srcck1$(B.exe)

sourcetest:	srcck1$(B.exe) sqlite3.c
	./srcck1$(B.exe) sqlite3.c

src-verify$(B.exe):	$(TOP)/tool/src-verify.c
	$(B.cc) -o src-verify$(B.exe) $(TOP)/tool/src-verify.c
xbin: src-verify$(B.exe)

verify-source:	./src-verify$(B.exe)
	./src-verify$(B.exe) $(TOP)

fuzzershell$(T.exe):	$(TOP)/tool/fuzzershell.c sqlite3.c sqlite3.h
	$(T.link) -o $@ $(FUZZERSHELL_OPT) \
		$(TOP)/tool/fuzzershell.c sqlite3.c $(LDFLAGS.libsqlite3)
fuzzy: fuzzershell$(T.exe)
xbin: fuzzershell$(T.exe)

fuzzcheck$(T.exe):	$(FUZZCHECK_SRC) $(FUZZCHECK_DEP) $(TEST_COMPILE_DEP)
	$(call T.testlink,$(FUZZCHECK_OPT),$(FUZZCHECK_SRC),$(LDFLAGS.libsqlite3))
fuzzy: fuzzcheck$(T.exe)
xbin: fuzzcheck$(T.exe)

# -fsanitize=... flags for fuzzcheck-asan.
CFLAGS.fuzzcheck-asan.fsanitize ?= -fsanitize=address

fuzzcheck-asan$(T.exe):	$(FUZZCHECK_SRC) $(FUZZCHECK_DEP) $(TEST_COMPILE_DEP)
	$(call T.testlink,$(CFLAGS.fuzzcheck-asan.fsanitize) $(FUZZCHECK_OPT),\
		$(FUZZCHECK_SRC),$(LDFLAGS.libsqlite3))
fuzzy: fuzzcheck-asan$(T.exe)
xbin: fuzzcheck-asan$(T.exe)

fuzzcheck-ubsan$(T.exe):	$(FUZZCHECK_SRC) $(FUZZCHECK_DEP) $(TEST_COMPILE_DEP)
	$(call T.testlink,-fsanitize=undefined $(FUZZCHECK_OPT),\
		$(FUZZCHECK_SRC),$(LDFLAGS.libsqlite3))
fuzzy: fuzzcheck-ubsan$(T.exe)
xbin: fuzzcheck-ubsan$(T.exe)

ossshell$(T.exe):	$(TOP)/test/ossfuzz.c $(TOP)/test/ossshell.c sqlite3.c sqlite3.h
	$(T.link) -o $@ $(FUZZCHECK_OPT) $(TOP)/test/ossshell.c \
		$(TOP)/test/ossfuzz.c sqlite3.c $(LDFLAGS.libsqlite3)
fuzzy: ossshell$(T.exe)
xbin: ossshell$(T.exe)

sessionfuzz$(T.exe):	$(TOP)/test/sessionfuzz.c sqlite3.c sqlite3.h $(TEST_COMPILE_DEP)
	$(call T.testlink,,$(TOP)/test/sessionfuzz.c,$(LDFLAGS.libsqlite3))
fuzzy: sessionfuzz$(T.exe)

dbfuzz$(T.exe):	$(TOP)/test/dbfuzz.c sqlite3.c sqlite3.h
	$(T.link) -o $@ $(DBFUZZ_OPT) $(TOP)/test/dbfuzz.c sqlite3.c \
		$(LDFLAGS.libsqlite3)
fuzzy: dbfuzz$(T.exe)
xbin: dbfuzz$(T.exe)

DBFUZZ2_OPTS = \
  -USQLITE_THREADSAFE \
  -DSQLITE_THREADSAFE=0 \
  -DSQLITE_OMIT_LOAD_EXTENSION \
  -DSQLITE_DEBUG \
  -DSQLITE_ENABLE_DBSTAT_VTAB \
  -DSQLITE_ENABLE_BYTECODE_VTAB \
  -DSQLITE_ENABLE_RTREE \
  -DSQLITE_ENABLE_FTS4 \
  -DSQLITE_ENABLE_FTS5

dbfuzz2$(T.exe):	$(TOP)/test/dbfuzz2.c sqlite3.c sqlite3.h
	$(T.cc) -I. -g -O0 \
		-DSTANDALONE -o dbfuzz2 \
		$(DBFUZZ2_OPTS) $(TOP)/test/dbfuzz2.c sqlite3.c $(LDFLAGS.libsqlite3)
	mkdir -p dbfuzz2-dir
	cp $(TOP)/test/dbfuzz2-seed* dbfuzz2-dir
fuzzy: dbfuzz2$(T.exe)
xbin: dbfuzz2$(T.exe)

mptester$(T.exe):	$(libsqlite3.LIB) $(TOP)/mptest/mptest.c
	$(T.link) -o $@ -I. $(TOP)/mptest/mptest.c $(libsqlite3.LIB) \
		$(LDFLAGS.libsqlite3)
xbin: mptester$(T.exe)

MPTEST1=./mptester$(T.exe) mptest.db $(TOP)/mptest/crash01.test --repeat 20
MPTEST2=./mptester$(T.exe) mptest.db $(TOP)/mptest/multiwrite01.test --repeat 20
mptest:	mptester$(T.exe)
	rm -f mptest.db
	$(MPTEST1) --journalmode DELETE
	$(MPTEST2) --journalmode WAL
	$(MPTEST1) --journalmode WAL
	$(MPTEST2) --journalmode PERSIST
	$(MPTEST1) --journalmode PERSIST
	$(MPTEST2) --journalmode TRUNCATE
	$(MPTEST1) --journalmode TRUNCATE
	$(MPTEST2) --journalmode DELETE

# Source and header files that shell.c depends on
SHELL_DEP = \
    $(TOP)/src/shell.c.in \
    $(TOP)/ext/qrf/qrf.c \
    $(TOP)/ext/qrf/qrf.h \
    $(TOP)/ext/expert/sqlite3expert.c \
    $(TOP)/ext/expert/sqlite3expert.h \
    $(TOP)/ext/intck/sqlite3intck.c \
    $(TOP)/ext/intck/sqlite3intck.h \
    $(TOP)/ext/misc/appendvfs.c \
    $(TOP)/ext/misc/base64.c \
    $(TOP)/ext/misc/base85.c \
    $(TOP)/ext/misc/completion.c \
    $(TOP)/ext/misc/decimal.c \
    $(TOP)/ext/misc/diskused.c \
    $(TOP)/ext/misc/fileio.c \
    $(TOP)/ext/misc/ieee754.c \
    $(TOP)/ext/misc/memtrace.c \
    $(TOP)/ext/misc/optname.c \
    $(TOP)/ext/misc/pcachetrace.c \
    $(TOP)/ext/misc/regexp.c \
    $(TOP)/ext/misc/series.c \
    $(TOP)/ext/misc/sha1.c \
    $(TOP)/ext/misc/shathree.c \
    $(TOP)/ext/misc/sqlar.c \
    $(TOP)/ext/misc/strdup.c \
    $(TOP)/ext/misc/tryeval.c \
    $(TOP)/ext/misc/uint.c \
    $(TOP)/ext/misc/vfstrace.c \
    $(TOP)/ext/misc/windirent.h \
    $(TOP)/ext/misc/zipfile.c \
    $(TOP)/ext/recover/dbdata.c \
    $(TOP)/ext/recover/sqlite3recover.c \
    $(TOP)/ext/recover/sqlite3recover.h

shell.c:	$(SHELL_DEP) $(TOP)/tool/mkshellc.tcl $(B.tclsh)
	$(B.tclsh) $(TOP)/tool/mkshellc.tcl shell.c

#
# Rules to build the extension objects.
#
DEPS_EXT_COMMON = $(DEPS_OBJ_COMMON) $(EXTHDR)
icu.o:	$(TOP)/ext/icu/icu.c $(DEPS_EXT_COMMON)
	$(T.cc.extension) -c $(TOP)/ext/icu/icu.c $(CFLAGS.icu)

fts3.o:	$(TOP)/ext/fts3/fts3.c $(DEPS_EXT_COMMON)
	$(T.cc.extension) -c $(TOP)/ext/fts3/fts3.c

fts3_aux.o:	$(TOP)/ext/fts3/fts3_aux.c $(DEPS_EXT_COMMON)
	$(T.cc.extension) -c $(TOP)/ext/fts3/fts3_aux.c

fts3_expr.o:	$(TOP)/ext/fts3/fts3_expr.c $(DEPS_EXT_COMMON)
	$(T.cc.extension) -c $(TOP)/ext/fts3/fts3_expr.c

fts3_hash.o:	$(TOP)/ext/fts3/fts3_hash.c $(DEPS_EXT_COMMON)
	$(T.cc.extension) -c $(TOP)/ext/fts3/fts3_hash.c

fts3_icu.o:	$(TOP)/ext/fts3/fts3_icu.c $(DEPS_EXT_COMMON)
	$(T.cc.extension) -c $(TOP)/ext/fts3/fts3_icu.c $(CFLAGS.icu)

fts3_porter.o:	$(TOP)/ext/fts3/fts3_porter.c $(DEPS_EXT_COMMON)
	$(T.cc.extension) -c $(TOP)/ext/fts3/fts3_porter.c

fts3_snippet.o:	$(TOP)/ext/fts3/fts3_snippet.c $(DEPS_EXT_COMMON)
	$(T.cc.extension) -c $(TOP)/ext/fts3/fts3_snippet.c

fts3_tokenizer.o:	$(TOP)/ext/fts3/fts3_tokenizer.c $(DEPS_EXT_COMMON)
	$(T.cc.extension) -c $(TOP)/ext/fts3/fts3_tokenizer.c

fts3_tokenizer1.o:	$(TOP)/ext/fts3/fts3_tokenizer1.c $(DEPS_EXT_COMMON)
	$(T.cc.extension) -c $(TOP)/ext/fts3/fts3_tokenizer1.c

fts3_tokenize_vtab.o:	$(TOP)/ext/fts3/fts3_tokenize_vtab.c $(DEPS_EXT_COMMON)
	$(T.cc.extension) -c $(TOP)/ext/fts3/fts3_tokenize_vtab.c

fts3_unicode.o:	$(TOP)/ext/fts3/fts3_unicode.c $(DEPS_EXT_COMMON)
	$(T.cc.extension) -c $(TOP)/ext/fts3/fts3_unicode.c

fts3_unicode2.o:	$(TOP)/ext/fts3/fts3_unicode2.c $(DEPS_EXT_COMMON)
	$(T.cc.extension) -c $(TOP)/ext/fts3/fts3_unicode2.c

fts3_write.o:	$(TOP)/ext/fts3/fts3_write.c $(DEPS_EXT_COMMON)
	$(T.cc.extension) -c $(TOP)/ext/fts3/fts3_write.c

rtree.o:	$(TOP)/ext/rtree/rtree.c $(DEPS_EXT_COMMON)
	$(T.cc.extension) -c $(TOP)/ext/rtree/rtree.c

vec1.o:	$(TOP)/ext/vec1/vec1.c $(DEPS_EXT_COMMON)
	$(T.cc.extension) -c $(TOP)/ext/vec1/vec1.c

sqlite3session.o:	$(TOP)/ext/session/sqlite3session.c $(DEPS_EXT_COMMON)
	$(T.cc.extension) -c $(TOP)/ext/session/sqlite3session.c

stmt.o:	$(TOP)/ext/misc/stmt.c $(DEPS_EXT_COMMON)
	$(T.cc.extension) -c $(TOP)/ext/misc/stmt.c

$(AUXTEST): $(TOP)/test/c/$(AUXTEST).c
	$(T.cc.sqlite) -o $@ $(TOP)/test/c/$(AUXTEST).c sqlite3.o $(LDFLAGS.libsqlite3)

#
# Windows section
#
# 2025-03-03: sqlite3.def and sqlite3.dll might no longer be relevant
# in this particular build, but that's difficult to verify.
#
dll: sqlite3.dll
sqlite3.def: $(LIBOBJ)
	echo 'EXPORTS' >sqlite3.def
	nm $(LIBOBJ) | grep ' T ' | grep ' _sqlite3_' \
		| sed 's/^.* _//' >>sqlite3.def

sqlite3.dll: $(LIBOBJ) sqlite3.def
	$(T.cc.sqlite) $(LDFLAGS.shlib) -o $@ sqlite3.def \
		-Wl,"--strip-all" $(LIBOBJ) $(LDFLAGS.configure)

#
# Emit a list of commonly-used targets
#
help:
	@echo; echo "Frequently-used high-level make targets:"; echo; \
	echo " - all [default] = builds most components"; \
	echo " - clean         = cleans up most build products"; \
	echo " - distclean     = cleans up all build products"; \
	echo " - install       = installs activated components"; \
	echo; echo "Testing-related targets:"; echo; \
	echo " - test          = a number of sanity checks"; \
	echo " - quicktest     = minimal tests"; \
	echo " - releasetest   = pre-release tests"; \
	echo " - devtest       = Minimum tests required before code check-ins"; \
	echo " - mdevtest      = A variant of devtest"; \
	echo " - sdevtest      = A variant of devtest"; \
	echo " - tcltest       = Runs test/veryquick.test"; \
	echo " - testrunner    = Like tcltest but spread across multiple cores"; \
	echo " - fuzztest      = The core fuzz tester (see target docs for important info)"; \
	echo " - valgrindfuzz  = Runs fuzztest under valgrind"; \
	echo " - soaktest      = Really, really long tests"; \
	echo " - alltest       = Runs most or all TCL tests"; \
	echo

#
# Remove build products sufficient so that subsequent makes will recompile
# everything from scratch.  Do not remove:
#
#   *   test results and test logs
#   *   output from ./configure
#
#
tidy:
	rm -f *.o *.obj *.c *.da *.bb *.bbg gmon.* *.rws sqlite3$(T.exe) doltlite$(T.exe)
	rm -f fts5.h keywordhash.h opcodes.h sqlite3.h sqlite3ext.h sqlite3session.h
	rm -f vec1$(T.dll)
	rm -rf .libs .deps tsrc .target_source
	rm -rf .test-objects
	rm -f lemon$(B.exe) sqlite*.tar.gz
	rm -f mkkeywordhash$(B.exe) mksourceid$(B.exe)
	rm -f parse.* fts5parse.*
	rm -f $(libsqlite3.DLL) $(libsqlite3.LIB) $(libtclsqlite3.DLL) libsqlite3$(T.dll).a
	rm -f tclsqlite3$(T.exe) $(TESTPROGS)
	rm -f LogEst$(T.exe) fts3view$(T.exe) rollback-test$(T.exe) showdb$(T.exe)
	rm -f showjournal$(T.exe) showstat4$(T.exe) showwal$(T.exe) speedtest1$(T.exe)
	rm -f fp-speed-1$(T.exe) fp-speed-2$(T.exe)
	rm -f wordcount$(T.exe) changeset$(T.exe) version-info$(T.exe)
	rm -f *.exp *.vsix pkgIndex.tcl
	rm -f sqlite3_analyzer$(T.exe) sqlite3_rsync$(T.exe) sqlite3_expert$(T.exe)
	rm -f mptester$(T.exe) rbu$(T.exe)	srcck1$(T.exe)
	rm -f fuzzershell$(T.exe) fuzzcheck$(T.exe) sqldiff$(T.exe) dbhash$(T.exe)
	rm -f dbfuzz$(T.exe) dbfuzz2$(T.exe)
	rm -fr dbfuzz2-dir
	rm -f fuzzcheck-asan$(T.exe) fuzzcheck-ubsan$(T.exe) ossshell$(T.exe)
	rm -f scrub$(T.exe) showshm$(T.exe) sqlite3_checker$(T.exe) loadfts$(T.exe)
	rm -f index_usage$(T.exe) kvtest$(T.exe) startup$(T.exe) threadtest3$(T.exe)
	rm -f sessionfuzz$(T.exe) changesetfuzz$(T.exe)
	rm -f dbtotxt$(T.exe) atrc$(T.exe)
	rm -f threadtest5$(T.exe)
	rm -f src-verify$(B.exe)
	rm -f tclsqlite3.c has_tclsh* $(T.tcl.env.sh)
	rm -f sqlite3rc.h sqlite3.def
	rm -f ctime.c pragma.h

#
# Removes build products and test logs.  Retains ./configure outputs.
#
clean:	tidy
	rm -rf omittest* testrunner* testrun_* testdir*

#
# Clean up everything.  No exceptions. From an out-of-tree build which
# starts in an empty directory, this should result in an empty
# directory (assuming the user does not create new files in this
# directory).
#
# The main distclean rules are in Makefile.in.
#
distclean:	clean

#
# Show important variable settings.
#
show-variables:
	@echo "CC          = $(CC)"
	@echo "B.cc        = $(B.cc)"
	@echo "T.cc        = $(T.cc)"
	@echo "T.cc.sqlite = $(T.cc.sqlite)"
