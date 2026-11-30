#-------------------------------------------------------------------------
#
# Makefile--
#    Makefile for the pgrac cluster subsystem (stage 0.2 skeleton)
#
# IDENTIFICATION
#    src/backend/cluster/Makefile
#
# Author: SqlRush <sqlrush@gmail.com>
#
# Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
# Portions Copyright (c) 1994, Regents of the University of California
# Portions Copyright (c) 2026, pgrac contributors
#
# NOTES
#    This is a pgrac-original Makefile (no derivation from PostgreSQL).
#    Stage 0.2 kept OBJS minimal; stage 1.1 adds the first subsystem
#    subdirectory storage/ (cluster_shared_fs vtable + 2 built-in
#    backends).  Future subdirectories (grd/, gcs/, ges/, scn/, ...)
#    will be added in later feature points the same way.  Each
#    subdirectory's .o files are listed individually under OBJS rather
#    than via SUBDIRS so the disable-cluster mode can omit them as a
#    block (spec-0.3 binary-symbol contract).
#
#-------------------------------------------------------------------------

subdir = src/backend/cluster
top_builddir = ../../..
include $(top_builddir)/src/Makefile.global

# In --enable-cluster builds we compile every cluster source file.  In
# --disable-cluster builds we still need cluster_views.o so that
# pg_proc.dat's reference to cluster_get_wait_events resolves at link
# time (the SRF body itself is gated by #ifdef USE_PGRAC_CLUSTER and
# returns an empty result set in disable mode).  All other cluster_*.o
# objects are skipped so that the disable-mode postgres binary remains
# symbol-equivalent to vanilla PG -- the spec-0.3 contract verified by
# the CI "Verify postgres binary has NO cluster symbols" step.
ifeq ($(enable_pgrac_cluster), yes)
OBJS = \
	cluster.o \
	cluster_catalog_trace.o \
	cluster_initdb_base.o \
	cluster_initdb_config.o \
	cluster_initdb_cohort.o \
	cluster_initdb_tree.o \
	cluster_initdb_common.o \
	cluster_initdb_catalog.o \
	cluster_initdb_origin.o \
	cluster_initdb_side.o \
	cluster_initdb_wal.o \
	cluster_adg.o \
	cluster_adg_xlog.o \
	cluster_apply_master_election.o \
	cluster_advisory.o \
	cluster_pcm_own.o \
	cluster_pcm_direct_init.o \
	cluster_cancel_token.o \
	cluster_backup.o \
	cluster_backup_manifest.o \
	cluster_cf_authority.o \
	cluster_shared_config.o \
	cluster_shared_config_guc.o \
	cluster_shared_config_delivery.o \
	cluster_shared_config_lmon.o \
	cluster_config_members.o \
	cluster_service_observe.o \
	cluster_control_root.o \
	cluster_control_native_files.o \
	cluster_control_root_registry.o \
	cluster_control_observe.o \
	cluster_wal_history.o \
	cluster_wal_tail.o \
	cluster_control_bootstrap.o \
	cluster_control_bootstrap_read.o \
	cluster_control_bootstrap_native.o \
	cluster_control_catalog_read.o \
	cluster_formation_marker.o \
	cluster_page_version.o \
	cluster_page_cold_redo.o \
	cluster_page_rmgr.o \
	cluster_page_producer.o \
	cluster_page_wal.o \
	cluster_space_storage.o \
	cluster_space_recovery.o \
	cluster_page_anchor_cache.o \
	cluster_page_detached.o \
	cluster_page_guard.o \
	cluster_page_authority.o \
	cluster_page_authority_ctrc.o \
	cluster_page_install.o \
	cluster_page_install_ctrc.o \
	cluster_page_online_plan.o \
	cluster_page_replay_batch.o \
	cluster_page_recovery.o \
	cluster_page_stable_base.o \
	cluster_page_stable_base_ctrc.o \
	cluster_page_source.o \
	cluster_page_set.o \
	cluster_page_apply.o \
	cluster_page_handoff.o \
	cluster_page_stats.o \
	cluster_side_recovery.o \
	cluster_side_route.o \
	cluster_side_xact.o \
	cluster_side_online_plan.o \
	cluster_side_online_owner.o \
	cluster_side_undo.o \
	cluster_side_prepared.o \
	cluster_side_projection.o \
	cluster_side_space.o \
	cluster_side_stats.o \
	cluster_cold_recovery_plan.o \
	cluster_cold_recovery_relmap.o \
	cluster_cold_recovery_plan_store.o \
	cluster_cold_recovery_plan_seal.o \
	cluster_cold_recovery_plan_space.o \
	cluster_cold_recovery_plan_schedule.o \
	cluster_cold_recovery_decode.o \
	cluster_cold_recovery_xid.o \
	cluster_cold_recovery_io.o \
	cluster_recovery_namespace.o \
	cluster_recovery_root_set.o \
	cluster_recovery_native_scan.o \
	cluster_recovery_native_inventory.o \
	cluster_recovery_multixact_scan.o \
	cluster_recovery_slru_scan.o \
	cluster_recovery_relmap_scan.o \
	cluster_recovery_multixact_join.o \
	cluster_recovery_xact_join.o \
	cluster_recovery_wal_targets.o \
	cluster_recovery_record_hash.o \
	cluster_recovery_ctrc_record.o \
	cluster_recovery_undo_store.o \
	cluster_recovery_relation_scan.o \
	cluster_recovery_heap_scan.o \
	cluster_recovery_undo_scan.o \
	cluster_recovery_reference_graph.o \
	cluster_recovery_page_history.o \
	cluster_recovery_page_census.o \
	cluster_recovery_page_roots.o \
	cluster_recovery_census.o \
	cluster_recovery_relation_census.o \
	cluster_cold_recovery_space.o \
	cluster_cold_recovery_startup.o \
	cluster_cold_recovery_tt.o \
	cluster_cold_recovery_tt_redo.o \
	cluster_cold_recovery_replay.o \
	cluster_recovery_duty.o \
	cluster_cf_enqueue.o \
	cluster_lock_owner.o \
	cluster_control_request.o \
	cluster_control_retire.o \
	cluster_startup_exit.o \
	cluster_cf_phase2.o \
	cluster_cf_stats.o \
	cluster_cf_storage.o \
	cluster_clean_leave.o \
	cluster_clean_leave_policy.o \
	cluster_clean_leave_views.o \
	cluster_conf.o \
	cluster_cssd.o \
	cluster_debug.o \
	cluster_diag.o \
	cluster_elog.o \
	cluster_epoch_ballot.o \
	cluster_epoch.o \
	cluster_extend_gate.o \
	cluster_external_fence.o \
	cluster_same_host_fence.o \
	cluster_fence.o \
	cluster_fence_authority.o \
	cluster_write_fence.o \
	cluster_ges.o \
	cluster_ges_holder.o \
	cluster_ges_dedup.o \
	cluster_ges_handoff.o \
	cluster_ges_handoff_policy.o \
	cluster_ges_mode.o \
	cluster_ges_mode_backend.o \
	cluster_ges_reply_wait.o \
	cluster_grd.o \
	cluster_grd_outbound.o \
	cluster_grd_pending.o \
	cluster_grd_srf.o \
	cluster_grd_work_queue.o \
	cluster_gcs.o \
	cluster_gcs_block.o \
	cluster_gcs_block_dedup.o \
	cluster_gcs_block_shard.o \
	cluster_reconfig.o \
	cluster_replacement_episode.o \
	cluster_replacement_request.o \
	cluster_replacement_wire.o \
	cluster_undo_root_descriptor.o \
	cluster_recovery_plan.o \
	cluster_rf_route.o \
	cluster_recovery_worker.o \
	cluster_recovery_merge.o \
	cluster_recovery_anchor.o \
	cluster_block_apply.o \
	cluster_block_apply_heap.o \
	cluster_block_apply_btree.o \
	cluster_block_apply_srf.o \
	cluster_block_recovery.o \
	cluster_block_recovery_srf.o \
	cluster_thread_recovery_apply.o \
	cluster_thread_recovery_apply_srf.o \
	cluster_thread_recovery_replay.o \
	cluster_thread_recovery_fabric_plan.o \
	cluster_thread_recovery_fabric_scan.o \
	cluster_thread_recovery_fabric_apply.o \
	cluster_thread_recovery_fabric_execute.o \
	cluster_thread_recovery_driver.o \
	cluster_thread_recovery_driver_srf.o \
	cluster_thread_recovery_orchestrator.o \
	cluster_thread_recovery_authority.o \
	cluster_thread_recovery_finalize.o \
	cluster_thread_recovery_orchestrator_srf.o \
	cluster_thread_recovery_worker.o \
	cluster_remote_xact_identity.o \
	cluster_remote_xact.o \
	cluster_rfs.o \
	cluster_reverse_key.o \
	cluster_hw_lease.o \
	cluster_dl.o \
	cluster_dl_lock.o \
	cluster_ir.o \
	cluster_ir_lock.o \
	cluster_ts.o \
	cluster_ts_lock.o \
	cluster_ts_srf.o \
	cluster_ko.o \
	cluster_ko_lock.o \
	cluster_ko_srf.o \
	cluster_guc.o \
	cluster_hang.o \
	cluster_hang_policy.o \
	cluster_hang_resolve.o \
	cluster_hang_resolve_policy.o \
	cluster_touched_peers.o \
	cluster_hw.o \
	cluster_hw_shmem.o \
	cluster_hw_ic.o \
	cluster_hw_remaster.o \
	cluster_hw_snapshot.o \
	cluster_ic.o \
	cluster_ic_chunk.o \
	cluster_ic_envelope.o \
	cluster_ic_mux.o \
	cluster_ic_msg_types_srf.o \
	cluster_ic_rdma.o \
	cluster_ic_router.o \
	cluster_ic_tier1.o \
	cluster_inject.o \
	cluster_lck.o \
	cluster_lock_acquire.o \
	cluster_native_lock_probe.o \
	cluster_lmd.o \
	cluster_lmd_graph.o \
	cluster_lmd_probe_collector.o \
	cluster_lmd_srf.o \
	cluster_lmd_tarjan.o \
	cluster_lmd_wait_state.o \
	cluster_lmon.o \
	cluster_lms.o \
	cluster_lms_lifecycle.o \
	cluster_lms_data_plane.o \
	cluster_lms_outbound.o \
	cluster_lms_shard.o \
	cluster_lns.o \
	cluster_membership.o \
	cluster_mrp.o \
	cluster_mrp_apply.o \
	cluster_node_remove.o \
	cluster_node_remove_policy.o \
	cluster_node_remove_views.o \
	cluster_pcm_lock.o \
	cluster_resource_x_identity.o \
	cluster_resource_x_node_wire.o \
	cluster_resource_x_retry.o \
	cluster_pgstat.o \
	cluster_pi_recovery_srf.o \
	cluster_pi_shadow.o \
	cluster_quorum_decision.o \
	cluster_qvotec.o \
	cluster_storage_quorum.o \
	cluster_storage_quorum_backend.o \
	cluster_storage_quorum_corosync.o \
	cluster_scn.o \
	cluster_semantic_activation.o \
	cluster_semantic_survivor.o \
	cluster_semantic_survivor_candidate.o \
	cluster_semantic_survivor_producer.o \
	cluster_semantic_survivor_local.o \
	cluster_semantic_survivor_targets.o \
	cluster_semantic_survivor_close.o \
	cluster_catalog_bootstrap.o \
	cluster_catalog_startup_input.o \
	cluster_catalog_migrate.o \
	cluster_catalog_stats.o \
	cluster_oid_lease.o \
	cluster_oid_lease_shmem.o \
	cluster_relmap_arb.o \
	cluster_relmap_authority.o \
	cluster_relmap_control.o \
	cluster_relmap_lock.o \
	cluster_relmap_owner.o \
	cluster_relmap_recovery.o \
	cluster_relmap_terminal_scan.o \
	cluster_relmap_checkpoint.o \
	cluster_relmap_checkpoint_native.o \
	cluster_relmap_retention.o \
	cluster_relmap_retention_runtime.o \
	cluster_relmap_retention_restore.o \
	cluster_relmap_retention_census.o \
	cluster_relmap_pending.o \
	cluster_relmap_pending_side.o \
	cluster_sequence.o \
	cluster_sequence_shmem.o \
	cluster_shared_catalog.o \
	cluster_voting_disk_io.o \
	cluster_shmem.o \
	cluster_signal.o \
	cluster_sinval.o \
	cluster_sinval_bcast.o \
	cluster_startup_phase.o \
	cluster_standby_scn.o \
	cluster_itl.o \
	cluster_itl_cleanout.o \
	cluster_itl_touch.o \
	cluster_uba.o \
	cluster_undo_capacity.o cluster_undo_cleaner.o \
	cluster_visibility_resolve.o \
	cluster_visibility_verdict.o \
	cluster_writer_chain.o \
	cluster_wal_retention.o \
	cluster_wal_retained_cut.o \
	cluster_wal_retained_side.o \
	cluster_wal_retained_generation.o \
	cluster_undo_record.o \
	cluster_undo_resid.o \
	cluster_undo_authority.o \
	cluster_undo_authority_snapshot.o \
	cluster_undo_gcs.o \
	cluster_undo_recovery.o \
	cluster_undo_gcs_grant.o \
	cluster_undo_gcs_stat.o \
	cluster_undo_horizon.o \
	cluster_undo_horizon_ic.o \
	cluster_undo_retention.o \
	cluster_undo_srf.o \
	cluster_cr.o \
	cluster_cr_apply.o \
	cluster_cr_cache.o \
	cluster_cr_pool.o \
	cluster_cr_admit.o \
	cluster_cr_admit_stat.o \
	cluster_cr_tuple.o \
	cluster_cr_tuple_stat.o \
	cluster_cr_coordinator_stat.o \
	cluster_cr_server.o \
	cluster_cr_server_policy.o \
	cluster_cr_srf.o \
	cluster_runtime_visibility.o \
	cluster_runtime_visibility_policy.o \
	cluster_resolver_cache.o \
	cluster_tt_slot.o \
	cluster_tt_2pc.o \
	cluster_tt_2pc_record.o \
	cluster_tt_durable.o \
	cluster_tt_durable_stat.o \
	cluster_terminal_authority.o \
	cluster_sf_dep.o \
	cluster_tt_recovery.o \
	cluster_tt_local.o \
	cluster_tt_status.o \
	cluster_tt_status_hint.o \
	cluster_tx_enqueue.o \
	cluster_tx_resolve.o \
	cluster_r4_observe.o \
	cluster_subtrans.o \
	cluster_multixact.o \
	cluster_multixact_composition.o \
	cluster_multixact_current.o \
	cluster_multixact_current_stats.o \
	cluster_multixact_current_wire.o \
	cluster_multixact_range_wire.o \
	cluster_multixact_range.o \
	cluster_terminal_ref_census.o \
	cluster_multixact_served.o \
	cluster_mxid_stripe.o \
	cluster_visibility_inject.o \
	cluster_stats.o \
	cluster_version.o \
	cluster_views.o \
	cluster_wal_claim.o \
	cluster_wal_inputs.o \
	cluster_wal_inputs_job.o \
	cluster_pi_contribution_stream.o \
	cluster_wal_cut.o \
	cluster_pi_data.o \
	cluster_pi_writeback.o \
	cluster_heap_horizon.o \
	cluster_heap_freeze.o \
	cluster_block_redeclare.o \
	cluster_pi_rebuild.o \
	cluster_wal_restart_read.o \
	cluster_wal_writer.o \
	cluster_wal_state.o \
	cluster_wal_thread.o \
	cluster_xid_authority.o \
	cluster_xid_prehistory.o \
	cluster_xid_stripe.o \
	cluster_xid_stripe_boot.o \
	cluster_xid_stripe_xlog.o \
	cluster_xid_wrap_barrier.o \
	cluster_xnode_lever.o \
	cluster_xnode_profile.o \
	cluster_update_trace.o \
	cluster_tx_identity_trace.o \
	cluster_block_io_trace.o \
	cluster_content_trace.o \
	cluster_native_itl_trace.o \
	storage/cluster_shared_fs.o \
	storage/cluster_shared_fs_stub.o \
	storage/cluster_shared_fs_local.o \
	storage/cluster_shared_fs_sharedfs.o \
	storage/cluster_drop_witness.o \
	storage/cluster_shared_fs_page.o \
	storage/cluster_shared_fs_block_device.o \
	storage/cluster_pr_scsi.o \
	storage/cluster_smgr.o \
	storage/cluster_undo_alloc.o \
	storage/cluster_undo_block0.o \
	storage/cluster_undo_block0_current.o \
	storage/cluster_undo_block0_resident.o \
	storage/cluster_undo_buf.o \
	storage/cluster_undo_smgr.o \
	storage/cluster_undo_xlog.o \
	storage/cluster_raw_xlog.o
else
# cluster_conf.o, cluster_debug.o, cluster_views.o, cluster_ic.o,
# cluster_inject.o, cluster_pgstat.o, cluster_scn.o are always linked
# because pg_proc.dat references their SRF entry points
# unconditionally.  In disable-cluster builds the SRF bodies #ifdef out
# and raise ERRCODE_FEATURE_NOT_SUPPORTED, but the function symbols
# must still resolve at link time.  storage/ subdirectory is omitted
# entirely in disable mode because nothing in pg_proc.dat references
# it (spec-1.1 does not introduce a SRF; pg_cluster_state extension
# lives in cluster_debug.c which is always linked).
OBJS = cluster_conf.o cluster_debug.o cluster_ic.o cluster_inject.o cluster_undo_srf.o \
	cluster_cr_srf.o cluster_block_apply_srf.o cluster_block_recovery_srf.o cluster_thread_recovery_apply_srf.o cluster_thread_recovery_driver_srf.o cluster_thread_recovery_orchestrator_srf.o cluster_pgstat.o cluster_scn.o cluster_views.o cluster_ges_mode_backend.o \
	cluster_ts_srf.o cluster_ko_srf.o cluster_pi_recovery_srf.o \
	cluster_hang_resolve.o cluster_clean_leave_views.o cluster_node_remove_views.o \
	cluster_backup.o cluster_backup_manifest.o
# spec-5.12: cluster_hang_resolve.o provides the pg_cluster_hang_victims /
# pg_cluster_hang_resolve SQL symbols (real bodies #ifdef USE_PGRAC_CLUSTER,
# --disable-cluster stubs raise ERRCODE_FEATURE_NOT_SUPPORTED); the symbols
# must resolve at link time in both build modes.
# spec-5.13: cluster_clean_leave_views.o provides the cluster_get_clean_leave_state
# SRF + pg_cluster_clean_leave_request UDF symbols, same unconditional-link reason.
# spec-5.18: cluster_node_remove_views.o provides cluster_get_node_removal_state +
# pg_cluster_remove_node, same unconditional-link reason.
# spec-6.5: cluster_backup.o provides the cluster-aware backup/restore/PITR
# SQL symbols; --disable-cluster bodies raise ERRCODE_FEATURE_NOT_SUPPORTED.
endif

# PGRAC: private recovery carriers are shared across actual consumers. Keep
# incremental builds coherent even without compiler-generated dependencies.
# Author: SqlRush <sqlrush@gmail.com>
cluster_control_root.o cluster_control_bootstrap_read.o cluster_wal_history.o \
cluster_clean_leave.o cluster_cf_authority.o cluster_recovery_duty.o \
cluster_thread_recovery_finalize.o cluster_thread_recovery_worker.o \
cluster_wal_thread.o cluster_wal_writer.o cluster_wal_retention.o: \
	$(srcdir)/cluster_control_root_private.h

cluster_control_bootstrap.o cluster_control_bootstrap_read.o cluster_control_root.o \
cluster_wal_tail.o: $(top_srcdir)/src/include/cluster/cluster_wal_tail.h
cluster_wal_inputs.o: $(top_srcdir)/src/include/cluster/cluster_wal_inputs.h \
	$(top_srcdir)/src/include/cluster/cluster_semantic_activation.h \
	$(srcdir)/cluster_control_root_private.h $(srcdir)/cluster_recovery_anchor_private.h
cluster_wal_inputs_job.o cluster_semantic_activation.o: \
	$(srcdir)/cluster_wal_inputs_job_private.h \
	$(top_srcdir)/src/include/cluster/cluster_wal_inputs.h \
	$(top_srcdir)/src/include/cluster/cluster_cf_enqueue.h
cluster_wal_inputs_job.o: $(top_srcdir)/src/include/cluster/cluster_wal_retention.h
# These actual-type payload assertions must run after a budget/header edit,
# including builds without compiler-generated dependency files.
cluster_wal_inputs.o cluster_wal_retention.o cluster_wal_cut.o \
cluster_pi_writeback.o cluster_pi_rebuild.o: \
	$(srcdir)/cluster_wal_inputs_job_payload_private.h \
	$(srcdir)/cluster_wal_inputs_job_private.h \
	$(top_srcdir)/src/include/cluster/cluster_wal_inputs.h \
	$(top_srcdir)/src/include/cluster/cluster_wal_retention.h \
	$(top_srcdir)/src/include/cluster/cluster_cf_enqueue.h
cluster_wal_writer.o: $(top_srcdir)/src/include/cluster/cluster_semantic_activation.h
cluster_stats.o: $(top_srcdir)/src/include/cluster/cluster_semantic_activation.h
cluster_recovery_namespace.o: $(top_srcdir)/src/include/cluster/cluster_recovery_namespace.h
cluster_wal_cut.o: $(top_srcdir)/src/include/cluster/cluster_wal_cut.h \
	$(top_srcdir)/src/include/cluster/cluster_semantic_activation.h \
	$(top_srcdir)/src/include/cluster/cluster_wal_writer.h
cluster_pi_data.o cluster_pi_writeback.o: $(srcdir)/cluster_pi_data_wire.h \
	$(top_srcdir)/src/include/cluster/cluster_pi_writeback.h \
	$(top_srcdir)/src/include/cluster/cluster_semantic_activation.h
cluster_pi_rebuild.o: $(top_srcdir)/src/include/cluster/cluster_semantic_activation.h

cluster_reconfig.o cluster_thread_recovery_worker.o: \
	$(top_srcdir)/src/include/cluster/cluster_thread_recovery.h

# The stamp operation and worker binding share the original replay-slot layout.
cluster_recovery_plan.o cluster_recovery_worker.o cluster_thread_recovery_worker.o \
cluster_thread_recovery_orchestrator.o cluster_shmem.o cluster_debug.o \
cluster_semantic_activation.o cluster_recovery_merge.o cluster_control_root.o: \
	$(top_srcdir)/src/include/cluster/cluster_recovery_plan.h \
	$(top_srcdir)/src/include/cluster/cluster_recovery_stamp.h
cluster_recovery_plan.o: $(top_srcdir)/src/include/cluster/cluster_recovery_ctrc_record.h

storage/cluster_undo_smgr.o storage/cluster_undo_block0_resident.o storage/cluster_undo_block0_current.o \
storage/cluster_undo_xlog.o cluster_tt_slot.o: \
	$(top_srcdir)/src/include/cluster/cluster_tt_inventory.h

storage/cluster_undo_smgr.o: $(top_srcdir)/src/include/cluster/cluster_undo_smgr.h \
	$(top_srcdir)/src/include/cluster/cluster_recovery_tt_record.h \
	$(top_srcdir)/src/include/cluster/cluster_recovery_ctrc_record.h

cluster_page_authority.o cluster_ir_lock.o cluster_recovery_merge.o \
cluster_wal_retention.o cluster_thread_recovery_worker.o cluster_control_root.o \
cluster_thread_recovery_authority.o cluster_thread_recovery_finalize.o: \
	$(top_srcdir)/src/include/cluster/cluster_ir.h

cluster_wal_retention.o cluster_thread_recovery_authority.o \
cluster_thread_recovery_worker.o cluster_thread_recovery_finalize.o: \
	$(top_srcdir)/src/include/cluster/cluster_wal_retention.h

include $(top_srcdir)/src/backend/common.mk

# Match native SLRU control/cache layouts without autodepend.
# Author: SqlRush <sqlrush@gmail.com>
cluster_control_bootstrap_read.o cluster_control_catalog_read.o \
cluster_initdb_catalog.o cluster_recovery_multixact_join.o \
cluster_recovery_multixact_scan.o cluster_recovery_namespace.o \
cluster_recovery_root_set.o cluster_recovery_slru_scan.o \
cluster_recovery_xact_join.o cluster_remote_xact.o cluster_side_online_plan.o: \
	$(top_srcdir)/src/include/access/slru.h

# PGRAC: physical origin inspection shares native startup byte predicates.
# Author: SqlRush <sqlrush@gmail.com>
cluster_control_bootstrap_read.o: $(top_srcdir)/src/include/cluster/cluster_native_startup.h \
	$(top_srcdir)/src/include/cluster/cluster_xid_authority.h
cluster_control_root.o cluster_control_bootstrap.o cluster_control_bootstrap_read.o \
cluster_wal_history.o cluster_thread_recovery_worker.o cluster_control_observe.o \
cluster_control_bootstrap_native.o cluster_control_catalog_read.o cluster_cf_storage.o cluster_wal_thread.o: \
	$(srcdir)/cluster_control_bootstrap_private.h
cluster_control_root.o cluster_recovery_anchor.o cluster_control_bootstrap.o \
	cluster_control_bootstrap_read.o cluster_wal_inputs.o cluster_initdb_origin.o: \
	$(srcdir)/cluster_recovery_anchor_private.h

# Both original creation processes use the same exact native record reader.
cluster_initdb_wal.o: $(top_srcdir)/src/bin/initdb/pgrac_wal.c $(top_srcdir)/src/bin/initdb/pgrac_wal.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -c $< -o $@

cluster_initdb_side.o: $(top_srcdir)/src/bin/initdb/pgrac_side.c $(top_srcdir)/src/bin/initdb/pgrac_side.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -c $< -o $@

# Native owned diagnostic copy layouts.
# The DROP trace producer and its SQL reader share the same record layout.
cluster_ko_lock.o cluster_debug.o: $(top_srcdir)/src/include/cluster/cluster_ko.h
cluster_pcm_lock.o cluster_ko_lock.o: $(top_srcdir)/src/include/cluster/cluster_wait_graph.h
cluster_grd.o cluster_ko_lock.o: $(top_srcdir)/src/include/storage/spin.h

# Native opt-in diagnostic publisher layout.
cluster_content_trace.o cluster_lock_acquire.o cluster_ges.o cluster_pcm_lock.o cluster_gcs_block.o cluster_tx_enqueue.o cluster_shmem.o: $(top_srcdir)/src/include/cluster/cluster_content_trace.h
cluster_grd.o: $(top_srcdir)/src/include/cluster/cluster_grd.h

# Rebuild the sole route table when its opcode manifest changes.
cluster_rf_route.o: $(top_srcdir)/src/include/cluster/cluster_rf_route_manifest.def

cluster_semantic_activation.o: $(srcdir)/cluster_control_rebind.inc

cluster_control_root_registry.o: $(srcdir)/cluster_control_root_registry_private.h \
	$(srcdir)/cluster_control_root_private.h \
	$(top_srcdir)/src/include/common/cluster_recovery_registry.h

cluster_control_bootstrap.o cluster_control_bootstrap_read.o: \
	$(srcdir)/cluster_control_root_registry_private.h \
	$(top_srcdir)/src/include/common/cluster_recovery_registry.h

# Rebuild the original debt owner when its included codec/transition changes.
cluster_control_root.o: $(srcdir)/cluster_control_debt_v2.inc \
	$(srcdir)/cluster_control_debt_transition_v2.inc \
	$(srcdir)/cluster_control_debt_publish_v2.inc \
	$(top_srcdir)/src/include/cluster/cluster_control_debt_transition.h

# Keep the PCM snapshot producer and stack consumers on one native layout.
# Author: SqlRush <sqlrush@gmail.com>
# The PI cuts embed the master snapshot, including in writeback and retained WAL headers.
cluster_clean_leave.o cluster_debug.o cluster_gcs_block.o cluster_ko_lock.o cluster_lmon.o \
cluster_pcm_lock.o cluster_pi_data.o cluster_pi_writeback.o cluster_service_observe.o \
cluster_wal_cut.o cluster_wal_retained_cut.o cluster_wal_retained_generation.o cluster_wal_retained_side.o: \
	$(top_srcdir)/src/include/cluster/cluster_pcm_lock.h \
	$(top_srcdir)/src/include/cluster/cluster_pi_write.h
cluster_control_root.o cluster_control_native_files.o cluster_recovery_census.o \
cluster_recovery_merge.o cluster_wal_inputs.o cluster_wal_retention.o: \
	$(top_srcdir)/src/include/cluster/cluster_recovery_debt_internal.h


cluster_control_root.o cluster_control_native_files.o cluster_recovery_census.o \
cluster_recovery_merge.o cluster_wal_inputs.o cluster_wal_retention.o: \
	$(top_srcdir)/src/include/cluster/cluster_recovery_debt_internal.h

# These consumers size decoded WAL records or retained relmap entries by value.
cluster_cold_recovery_decode.o cluster_cold_recovery_io.o cluster_cold_recovery_plan.o \
cluster_cold_recovery_replay.o cluster_cold_recovery_xid.o cluster_recovery_native_inventory.o \
cluster_cold_recovery_plan_store.o cluster_cold_recovery_plan_seal.o cluster_cold_recovery_plan_space.o \
cluster_cold_recovery_plan_schedule.o cluster_cold_recovery_relmap.o cluster_cold_recovery_startup.o \
cluster_control_root.o cluster_relmap_control.o cluster_side_online_plan.o: \
	$(top_srcdir)/src/include/cluster/cluster_cold_recovery.h \
	$(top_srcdir)/src/include/cluster/cluster_cold_relmap.h

cluster_cold_recovery_plan.o cluster_cold_recovery_relmap.o cluster_side_online_plan.o cluster_relmap_terminal_scan.o: \
	$(top_srcdir)/src/include/cluster/cluster_cold_relmap_managed_internal.h \
	$(top_srcdir)/src/include/common/cluster_relmap_file.h

cluster_relmap_terminal_scan.o cluster_cold_recovery_relmap.o: \
	$(top_srcdir)/src/include/cluster/cluster_relmap_terminal_internal.h

cluster_relmap_authority.o: $(top_srcdir)/src/include/cluster/cluster_relmap_recovery_internal.h
