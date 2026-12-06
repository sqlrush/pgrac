/*-------------------------------------------------------------------------
 *
 * cluster_block_io_trace.h
 *	  Block I/O trace interface.
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/include/cluster/cluster_block_io_trace.h
 *
 * NOTES
 *	  Block IO diagnostics; observations never grant buffer authority.
 *
 *-------------------------------------------------------------------------
 */
#ifndef CLUSTER_BLOCK_IO_TRACE_H
#define CLUSTER_BLOCK_IO_TRACE_H
#include "cluster/cluster_pcm_read_source.h"
#include "cluster/cluster_resource_x_node_wire.h"
extern void cluster_block_io_trace_acquire_source(const ResourceXDecodedCommon *request,
												  const ResourceXDecodedAcquireIntent *episode,
												  int master, const char *phase,
												  ClusterPcmReadSourceKind kind, uint64 watermark,
												  bool installed);
extern void cluster_block_io_trace_acquire_ingress(const ResourceXDecodedFrame *frame);
extern void cluster_block_io_trace_acquire_park(const ResourceXDecodedFrame *frame,
												uint64 io_generation, bool content_busy);

extern void cluster_block_io_trace_write(BufferDesc *buf, const char *bytes);
extern void cluster_block_io_trace_source(const ClusterPcmReadSource *source, const char *phase);
extern void cluster_block_io_trace_receipt(const ClusterPcmReadSource *source, const char *event,
										   int backend, int buffer, int owner_pid,
										   uint64 incarnation, unsigned count);
extern void cluster_block_io_trace_master(const ClusterPcmReadGrantKey *key, const char *event,
										  int result);
extern void cluster_block_io_trace_pending_s(const ClusterPcmReadGrantKey *key, const char *event,
											 int phase, int holder, uint64 binding, int result);
extern void cluster_block_io_trace_pi_retired(BufferTag tag, int buffer_id, uint64 generation,
											  uint64 token, uint64 version);
extern void cluster_block_io_trace_note(BufferTag tag, const char *event, uint64 version,
										uint64 sequence, uint32 holders);
extern void cluster_block_io_trace_failed(BufferTag tag, const char *bytes, const char *source,
										  uint32 expected, uint32 calculated);
#endif
