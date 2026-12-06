#-------------------------------------------------------------------------
#
# Makefile--
#    Makefile for storage/buffer
#
# IDENTIFICATION
#    src/backend/storage/buffer/Makefile
#
#-------------------------------------------------------------------------

# PGRAC MODIFICATIONS
# Modified by: SqlRush <sqlrush@gmail.com>
# Rebuild the buffer manager when trace, Resource-X or past-image
# layouts change.

subdir = src/backend/storage/buffer
top_builddir = ../../../..
include $(top_builddir)/src/Makefile.global

OBJS = \
	buf_init.o \
	bufmgr_barrier.o \
	buf_table.o \
	bufmgr.o \
	freelist.o \
	localbuf.o

include $(top_srcdir)/src/backend/common.mk

# Native diagnostic, Resource-X snapshot, and embedded PI layouts.
bufmgr.o: $(top_srcdir)/src/include/cluster/cluster_content_trace.h \
	$(top_srcdir)/src/include/cluster/cluster_pcm_lock.h \
	$(top_srcdir)/src/include/cluster/cluster_pi_write.h
