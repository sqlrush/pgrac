#-------------------------------------------------------------------------
#
# Makefile--
#    Makefile for access/transam
#
# IDENTIFICATION
#    src/backend/access/transam/Makefile
#
#-------------------------------------------------------------------------

subdir = src/backend/access/transam
top_builddir = ../../../..
include $(top_builddir)/src/Makefile.global

OBJS = \
	clog.o \
	clog_replay.o \
	clog_storage.o \
	clog_sync.o \
	clog_write.o \
	commit_ts.o \
	generic_xlog.o \
	multixact.o \
	parallel.o \
	rmgr.o \
	slru.o \
	subtrans.o \
	timeline.o \
	transam.o \
	twophase.o \
	twophase_rmgr.o \
	varsup.o \
	xact.o \
	xlog.o \
	xlogarchive.o \
	xlogbackup.o \
	xlogfuncs.o \
	xloginsert.o \
	xlogprefetcher.o \
	xlogreader.o \
	xlogrecovery.o \
	xlogstats.o \
	xlogutils.o

include $(top_srcdir)/src/backend/common.mk

# ensure that version checks in xlog.c get recompiled when catversion.h changes
xlog.o: xlog.c $(top_srcdir)/src/include/catalog/catversion.h

# PGRAC: native cold recovery owns value-sized IR guards. Rebuild on carrier
# changes even when autodepend is disabled. Author: SqlRush <sqlrush@gmail.com>
xlog.o: $(top_srcdir)/src/include/cluster/cluster_ir.h

# Original BOOT dispatch consumes the complete creator and file receipts.
xlog.o: $(top_srcdir)/src/include/common/pgrac_initdb_recovery.h \
	$(top_srcdir)/src/include/common/pgrac_initdb_wal.h \
	$(top_srcdir)/src/include/common/cluster_recovery_bootstrap.h \
	$(top_srcdir)/src/include/cluster/cluster_recovery_file_identity.h \
	$(top_srcdir)/src/include/cluster/cluster_recovery_format.h

# Native recovery and checkpoint retain value-owned recovery stamp handles.
xlog.o xlogrecovery.o: $(top_srcdir)/src/include/cluster/cluster_recovery_stamp.h \
	$(top_srcdir)/src/include/cluster/cluster_recovery_plan.h

# PGRAC: keep native predicates and physical origin inspection identical.
# Author: SqlRush <sqlrush@gmail.com>
clog.o subtrans.o multixact.o commit_ts.o: \
	$(top_srcdir)/src/include/cluster/cluster_native_startup.h

# Keep every native SLRU owner on the same control/cache layout even when
# automatic header dependencies are disabled. Author: SqlRush <sqlrush@gmail.com>
clog.o commit_ts.o multixact.o slru.o subtrans.o: \
	$(top_srcdir)/src/include/access/slru.h

# Borrowed-FD helpers retain the original complete file/page ABI.
clog_replay.o clog_storage.o clog_write.o: \
	$(top_srcdir)/src/include/access/clog_storage.h \
	$(top_srcdir)/src/include/access/clog_wal.h \
	$(top_srcdir)/src/include/access/clog_file.h \
	$(top_srcdir)/src/include/cluster/cluster_recovery_file_identity.h \
	$(top_srcdir)/src/include/cluster/cluster_recovery_format.h
xlogrecovery.o: $(top_srcdir)/src/include/cluster/cluster_recovery_debt_internal.h


xlogrecovery.o: $(top_srcdir)/src/include/cluster/cluster_recovery_debt_internal.h

# The original Startup replay allocates ClusterColdDecodedV1 by value.
xlogrecovery.o: $(top_srcdir)/src/include/cluster/cluster_cold_recovery.h
