#-------------------------------------------------------------------------
#
# Makefile--
#    Makefile for pgrac cluster unit tests
#
# IDENTIFICATION
#    src/test/cluster_unit/Makefile
#
# Author: SqlRush <sqlrush@gmail.com>
#
# Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
# Portions Copyright (c) 1994, Regents of the University of California
# Portions Copyright (c) 2026, pgrac contributors
#
# NOTES
#    This is a pgrac-original Makefile.  Each test_*.c compiles to a
#    standalone executable that links cluster_version.o (the only
#    cluster object with no PG-internal dependencies).  See
#    spec-0.4-unit-test-framework.md §9.2 for design rationale.
#
#-------------------------------------------------------------------------

subdir = src/test/cluster_unit
top_builddir = ../../..
include $(top_builddir)/src/Makefile.global

ifeq ($(PORTNAME), darwin)
R4_RUNTIME_VIS_TEST_DEAD_STRIP = -Wl,-dead_strip
else
R4_RUNTIME_VIS_TEST_DEAD_STRIP = -Wl,--gc-sections
override CFLAGS += -ffunction-sections -fdata-sections
endif

# Standalone gc-sections unit-test objects so Linux builds without global
# -ffunction-sections/-fdata-sections can dead-strip unused backend helpers
# under -Wl,--gc-sections without altering production backend objects.
# Define these object variables before any target rules so immediate
# prerequisite expansion always sees them.
test_cluster_unit_gc_%.o: $(top_srcdir)/src/backend/cluster/%.c
	$(CC) $(CFLAGS) $(CPPFLAGS) -I$(top_srcdir)/src/backend/cluster -ffunction-sections -fdata-sections -c $< -o $@

CLUSTER_SCN_O = test_cluster_unit_gc_cluster_scn.o
CLUSTER_PCM_OWN_O = test_cluster_unit_gc_cluster_pcm_own.o
CLUSTER_BLOCK_APPLY_O = test_cluster_unit_gc_cluster_block_apply.o \
		test_cluster_block_apply_btree_product.o
CLUSTER_KO_O = test_cluster_unit_gc_cluster_ko.o
CLUSTER_PAGE_DETACHED_O = test_cluster_unit_gc_cluster_page_detached.o
CLUSTER_SIDE_ROUTE_O = test_cluster_unit_gc_cluster_side_route.o
CLUSTER_HW_LEASE_O = test_cluster_unit_gc_cluster_hw_lease.o
CLUSTER_WAL_CLAIM_O = test_cluster_unit_gc_cluster_wal_claim.o

clean distclean maintainer-clean: clean-unit-gc-objs
.PHONY: clean-unit-gc-objs
clean-unit-gc-objs:
	rm -f test_cluster_unit_gc_*.o

# The backend CRC dispatcher logs its hardware selection on some platforms.
# Retain that real dispatcher; supply a fail-stop standalone logging boundary.
CLUSTER_UNIT_PORT_LIBS = $(top_builddir)/src/port/libpgport_srv.a cluster_unit_port_stubs.o cluster_catalog_trace_test.o
CLUSTER_UNIT_CLANG ?= $(if $(strip $(CLANG)),$(CLANG),clang)

# Analyze the same extracted product bodies that the standalone tests compile.
# Derive the list from their recipes, so adding a test cannot silently leave its
# include empty in CI. This target generates inputs only, never test results.
CLUSTER_ANALYSIS_INPUTS = $(shell sed -n 's/^\([A-Za-z0-9_]*\.inc\):.*/\1/p' $(srcdir)/Makefile)

# Standalone fixtures have no ResourceOwner. Use PostgreSQL's actual frontend
# hash provider with the same configured algorithm, not a fake digest or the
# full frontend archive (which would override the fixture's memory allocator).
ifeq ($(with_ssl),openssl)
CLUSTER_UNIT_CRYPTOHASH_O = $(top_builddir)/src/common/cryptohash_openssl.o
else
# The fallback provider dispatches to PostgreSQL's own digest objects.
CLUSTER_UNIT_CRYPTOHASH_O = $(top_builddir)/src/common/cryptohash.o \
	$(top_builddir)/src/common/md5.o $(top_builddir)/src/common/sha1.o \
	$(top_builddir)/src/common/sha2.o
endif

# Test source files (each becomes a standalone executable)
TESTS = test_cluster_relation_size test_cluster_vm_read_visibility test_cluster_heap_maintenance test_cluster_vacuum_shared_mx test_cluster_heap_cr_reuse test_cluster_buffer_cr test_cluster_buffer_mapping test_cluster_pi_contribution_stream test_cluster_drop_work test_cluster_smgr_drop test_cluster_shared_fs_drop test_cluster_formation_restart test_cluster_basic test_cluster_version test_cluster_backend_types test_cluster_port_runtime \
        test_cluster_initdb_wal test_cluster_initdb_base test_cluster_initdb_side test_cluster_initdb_relmap test_cluster_initdb_config test_cluster_initdb_origin test_cluster_initdb_common test_cluster_catalog_manifest test_cluster_catalog_init test_cluster_catalog_startup test_cluster_initdb_tree test_cluster_initdb_cohort \
        test_pgrac_control_binding test_pgrac_protected_set test_pgrac_fenced_drain test_pgrac_fenced_pacemaker test_pgrac_fenced_cib \
        test_pgrac_fenced_map_filter test_pgrac_fenced_drain_sign_filter \
        test_pgrac_fenced_target_command test_pgrac_fenced_target_reply test_pgrac_fenced_target_client \
        test_pgrac_fenced_target_request \
        test_pgrac_fenced_pacemaker_owned \
        test_cluster_native_itl_trace test_cluster_tt_terminal_trace test_cluster_update_trace test_cluster_wait_resources test_cluster_content_trace test_cluster_content_trace_exec test_cluster_pcm_service_trace test_cluster_tx_identity_trace test_cluster_cr_dependency test_cluster_startup_exit test_cluster_config_members test_cluster_config_mount \
        test_cluster_heap_prepare_diagnostic test_cluster_generic_version test_cluster_generic_redo \
        test_cluster_r4_production_reachability test_cluster_heap_update_temp_lock test_cluster_heap_dml_lifetime \
        test_cluster_gcs_reqid test_cluster_ctrc_cleaner test_cluster_ctrc_successor_fence test_cluster_ctrc_dispatch test_cluster_heap_receipt \
        test_cluster_ctrc_capacity test_cluster_undo_cleaner_capacity test_cluster_ctrc_itl_reuse test_cluster_normal_stop test_cluster_ic_chunk_stop test_cluster_gcs_stop test_cluster_sinval_stop test_cluster_catalog_inval test_cluster_ges_holder test_cluster_ko_relation_scan test_cluster_ko_current_admission test_cluster_storage_quorum test_cluster_storage_corosync test_cluster_storage_sql_route test_cluster_storage_backend test_cluster_ko_stop test_cluster_ko_wait_trace test_cluster_ko_extend_range test_cluster_ko_extend_recovery test_cluster_rdma_stop test_cluster_rdma_stop_disabled test_cluster_ic_stop \
        test_cluster_bufmgr_stop test_cluster_allocation_stop test_cluster_hw_cold test_cluster_hw_initdb test_cluster_shared_parameters test_cluster_shared_config_alter test_cluster_checkpoint_pi_tick test_cluster_native_wal_stop test_cluster_checkpointer_stop test_cluster_postmaster_stop test_cluster_xnode_profile test_cluster_adg \
        test_cluster_xnode_lever test_cluster_ges_handoff \
        test_cluster_reverse_key test_cluster_hw_lease test_cluster_pi_shadow \
        test_cluster_wait_events test_cluster_postmaster_lwlock test_cluster_phase_publication test_cluster_checkpoint_cleanup test_cluster_checkpoint_wait_budget test_cluster_checkpoint_error test_cluster_errcodes test_cluster_guc \
        test_cluster_shmem test_cluster_signal test_cluster_views \
        test_cluster_gviews test_cluster_ic test_cluster_ic_envelope \
        test_cluster_ic_router test_cluster_ic_rdma \
        test_cluster_ic_tier1_partial test_cluster_control_transport \
        test_cluster_lms_outbound \
        test_cluster_conf \
        test_cluster_ic_mock test_cluster_inject test_cluster_pgstat \
        test_cluster_debug test_cluster_shared_fs test_cluster_shared_fs_sharedfs test_cluster_shared_fs_block_device test_cluster_raw_device_capacity test_cluster_smgr \
        test_cluster_scn test_cluster_scn_frontier test_cluster_block_format test_cluster_itl_slot \
        test_cluster_space_fork test_cluster_space_identity test_cluster_space_page_verify test_cluster_space_table_size test_cluster_space_wal test_cluster_space_storage test_cluster_space_token_clock test_cluster_space_recovery test_cluster_space_cache test_cluster_space_recovery_route test_cluster_space_copy test_cluster_space_copy_version test_cluster_heap_insert_version test_cluster_heap_handoff_wal test_cluster_vm_version test_cluster_vm_redo \
        test_cluster_buffer_desc test_cluster_pcm_lock test_cluster_pcm_own test_cluster_pcm_direct_init test_cluster_resource_x_identity test_cluster_resource_x_node_wire test_cluster_resource_x_retry test_cluster_resource_x_handoff test_cluster_share_barrier test_cluster_heap_barrier test_cluster_bufmgr_pcm_hook test_cluster_gcs_dispatch test_cluster_gcs_block test_cluster_gcs_block_retransmit test_cluster_gcs_block_2way test_cluster_gcs_block_3way test_cluster_gcs_block_lost_write test_cluster_gcs_block_dedup_reclaim test_cluster_gcs_block_dedup_htab test_cluster_sinval test_cluster_sinval_ack test_cluster_stage2_acceptance test_cluster_tt_status test_cluster_tt_status_hint test_cluster_visibility_fork test_cluster_visibility_decide_scn test_cluster_snapshot_source test_cluster_itl_touch test_cluster_active_itl_transfer test_cluster_itl_wal test_cluster_uba \
        test_cluster_startup_phase test_cluster_authority_storage test_cluster_serving_sample test_cluster_lmon test_cluster_lck test_cluster_diag test_cluster_stats test_cluster_cssd test_cluster_qvotec test_cluster_voting_disk_io test_cluster_quorum_decision \
        test_cluster_xlog test_cluster_xlog_insert_end test_cluster_subtrans_startup test_cluster_subtrans_durability test_cluster_subtrans_order test_cluster_clog_startup test_cluster_multixact_startup test_cluster_multixact_limits test_cluster_multixact_limits_io test_cluster_commit_ts_startup test_cluster_tt_slot test_cluster_undo_segment \
        test_cluster_epoch test_cluster_epoch_ballot_codec test_cluster_fence test_cluster_reconfig test_cluster_replacement_episode test_cluster_replacement_request test_cluster_replacement_wire test_cluster_undo_root_descriptor test_cluster_marker_async \
        test_cluster_ges test_cluster_ges_reply_wait test_cluster_grd_outbound test_cluster_grd test_cluster_grd_capacity test_cluster_grd_dsa test_cluster_grd_starvation test_cluster_lmd test_cluster_lmd_groups test_cluster_lmd_graph test_cluster_lmd_wait_state test_cluster_cancel_token test_cluster_lmd_probe_collector test_cluster_lock_acquire test_cluster_advisory \
        test_cluster_tt_slot_allocator test_cluster_itl_reader_real_triple \
        test_cluster_hw_handoff test_cluster_lms_native_probe \
        test_cluster_itl_cleanout test_cluster_visibility_inject test_cluster_itl_cleanout_perf \
        test_cluster_heap_lock_tuple test_cluster_heap_epq_wait test_cluster_heap_inplace test_cluster_heap_inplace_version test_cluster_heap_maintenance_version test_cluster_vm_visible_version test_cluster_btree_build_version test_cluster_btree_leaf_version test_cluster_btree_handoff_wal test_cluster_perf_gates \
	        test_cluster_subtrans test_cluster_multixact test_cluster_multixact_current test_cluster_multixact_current_stats test_cluster_multixact_served test_cluster_mxid_stripe \
		test_cluster_r4_d10_hint_source test_cluster_r4_d10_tt_source test_cluster_r4_d10_multi_source \
        test_cluster_undo_format \
		test_cluster_undo_record test_cluster_undo_lifecycle test_cluster_undo_block0 test_cluster_undo_block0_current test_cluster_undo_smgr_publication test_cluster_terminal_ref_census test_cluster_cr test_cluster_cr_cache test_cluster_cr_shared_route test_cluster_cr_key test_cluster_cr_pool test_cluster_cr_lifecycle test_cluster_cr_admit test_cluster_cr_admit_stat test_cluster_cr_tuple test_cluster_cr_tuple_stat test_cluster_resolver_cache test_cluster_cr_coordinator test_cluster_r4_static_model test_cluster_r4_tx_locator test_cluster_r4_tx_outcome test_cluster_r4_tx_enqueue test_cluster_r4_wire_codec test_cluster_r4_route_policy test_cluster_r4_slot_machine test_cluster_r4_lms_controls test_cluster_r4_slot_reservation test_cluster_r4_observe test_cluster_r4_cr_walk test_cluster_r4_multi_subx_2pc test_cluster_r4_activation_record test_cluster_r4_activation_fsm test_cluster_r4_lock_order test_cluster_r4_scratch_resolver test_cluster_tt_durable test_cluster_terminal_authority test_cluster_sf_dep \
        test_cluster_r4_itl_capacity \
        test_cluster_retention test_cluster_undo_cleaner test_cluster_visibility_variants test_cluster_writer_chain test_cluster_tt_2pc \
        test_cluster_stage3_acceptance test_cluster_undo_buf test_cluster_undo_extent test_cluster_undo_extent_claim \
        test_cluster_wal_thread test_cluster_wal_checkpoint_sample test_cluster_wal_retained_cut test_cluster_wal_retained_cut_records test_cluster_wal_restart_read test_cluster_wal_writer test_cluster_wal_cut test_cluster_pi_data test_cluster_thread_tail test_cluster_wal_state test_cluster_wal_state_rmw test_cluster_recovery_plan \
        test_cluster_backup test_cluster_retained_remote \
        test_cluster_recovery_worker test_cluster_recovery_merge test_cluster_remote_xact test_cluster_remote_xact_writer \
        test_cluster_block_apply test_cluster_thread_apply test_cluster_thread_replay \
        test_cluster_thread_driver test_cluster_thread_orchestrator \
        test_cluster_write_fence test_cluster_stage4_acceptance \
        test_cluster_stage5_5_cr_acceptance \
        test_cluster_stage5_integrated_acceptance \
        test_cluster_stage5_beta_acceptance \
        test_cluster_ges_mode \
        test_cluster_sequence \
        test_cluster_shared_catalog \
        test_cluster_oid_lease \
        test_cluster_xid_authority \
        test_cluster_relmap_authority test_cluster_relmap_init \
        test_cluster_hw \
        test_cluster_hw_remaster_retry \
        test_cluster_dl \
        test_cluster_extend_gate \
        test_cluster_recovery_serial \
		test_cluster_external_fence test_pgrac_external_fence_protocol \
		test_pgrac_fenced_config test_pgrac_fenced_core \
		test_pgrac_fenced_journal test_pgrac_fenced_provider \
		test_pgrac_fenced_operation test_pgrac_fenced_rejoin \
		test_pgrac_fenced_rejoin_async \
		test_pgrac_fenced_rejoin_coordinator \
		test_pgrac_fenced_session \
		test_pgrac_fenced_schedule test_pgrac_fenced_async test_pgrac_fenced_process_group \
		test_pgrac_fenced_coordinator \
		test_pgrac_fenced_ipmi test_pgrac_fenced_ipmi_exec \
		test_pgrac_fenced_ctl \
        test_cluster_ts \
        test_cluster_ko \
        test_cluster_hw_snapshot \
        test_cluster_cf_authority test_cluster_startup_relcache_owner \
		test_cluster_control_request \
		test_cluster_control_retire \
		test_cluster_control_retire_master \
		test_cluster_control_cf_poll \
		test_cluster_control_walr \
		test_cluster_control_ir \
		test_cluster_recovery_cold_cut test_cluster_typed_redo \
		test_cluster_cold_recovery_plan test_cluster_cold_recovery_validate \
		test_cluster_cold_recovery_io test_cluster_cold_recovery_complete \
		test_cluster_recovery_merge_seal test_cluster_recovery_merge_complete \
		test_cluster_cold_recovery_space test_cluster_cold_recovery_space_refail \
		test_cluster_cold_recovery_decode \
		test_cluster_cold_recovery_startup \
		test_cluster_cold_recovery_refail \
		test_cluster_cold_recovery_replay \
		test_cluster_thread_replay_pi \
		test_cluster_shared_config \
		test_cluster_config_delivery_driver \
		test_cluster_config_delivery_route \
		test_cluster_service_observe \
		test_cluster_control_root \
		test_cluster_checkpoint_native test_cluster_startup_cf_entry \
		test_cluster_startup_sync \
		test_cluster_checkpoint_buffers \
		test_cluster_page_data test_cluster_pi_writeback test_cluster_block_redeclare \
		test_cluster_page_wal \
		test_cluster_wal_retention \
		test_cluster_recovery_duty \
		test_cluster_formation_witness \
		test_cluster_write_fence_durable \
		test_cluster_write_fence_cache \
		test_cluster_recovery_anchor \
		test_cluster_page_edge \
		test_cluster_page_edge_reader \
		test_cluster_rf_route \
		test_cluster_page_detached \
		test_cluster_page_guard \
		test_cluster_page_authority \
		test_cluster_thread_recovery_authority \
		test_cluster_thread_recovery_fabric_plan \
		test_cluster_thread_recovery_fabric_apply \
		test_cluster_thread_recovery_fabric_scan \
		test_cluster_thread_recovery_fabric_execute \
		test_cluster_page_online_plan \
		test_cluster_page_replay_batch \
		test_cluster_page_install \
		test_cluster_page_producer \
		test_cluster_page_anchor_cache \
		test_cluster_page_stable_base \
		test_cluster_side_xact \
		test_cluster_pi_contribution \
		test_cluster_side_online_owner \
        test_cluster_cf_storage \
        test_cluster_cf_enqueue \
        test_cluster_cf_phase2 \
        test_cluster_cf_stats \
        test_cluster_hang \
        test_cluster_hang_resolve \
        test_cluster_cr_server_policy \
        test_cluster_runtime_visibility \
		test_cluster_tt_terminal_route \
        test_cluster_touched_peers \
        test_cluster_clean_leave \
        test_cluster_membership \
        test_cluster_node_remove test_cluster_node_remove_stop test_cluster_recovery_stop test_cluster_backup_stop test_cluster_mrp_stop \
        test_cluster_hang_acceptance \
        test_cluster_xid_stripe test_cluster_heap_horizon test_cluster_xid_stripe_evidence test_cluster_xid_stripe_boot test_cluster_xid_allocation \
        test_cluster_undo_resid \
        test_cluster_undo_authority \
        test_cluster_undo_gcs \
        test_cluster_undo_verdict \
		test_cluster_vis_undo_verdict_map \
		test_cluster_undo_horizon test_cluster_snapshot_admission \
		test_cluster_lms_shard \
		test_cluster_gcs_block_dedup test_cluster_gcs_block_dedup_r4_route \
        test_cluster_gcs_block_shard

# Path to the cluster_version object (no PG deps, safe to link standalone).
TESTS += test_cluster_tt_abort_owner test_cluster_tt_active_owner
TESTS += test_cluster_abort_writer test_cluster_storage_abort_writeback
TESTS += test_cluster_undo_header_durability
TESTS += test_cluster_tt_2pc_finish
TESTS += test_cluster_tt_rollback_entry
TESTS += test_cluster_cr_native_origin test_cluster_cr_mvcc_origin
# Keep registration before all expands its prerequisite list.
TESTS += test_cluster_pcm_aux_consumer test_cluster_pcm_aux_reobserve test_cluster_resource_x_terminal_ingress
TESTS += test_cluster_pcm_aux_mutation test_cluster_heap_extend_current test_cluster_heap_pair_scope
TESTS += test_cluster_cr_inline_stop
TESTS += test_cluster_pcm_stop_cv test_cluster_pcm_wait_exit
TESTS += test_cluster_catalog_trace
TESTS += test_cluster_sync_error

CLUSTER_VERSION_O = $(top_builddir)/src/backend/cluster/cluster_version.o

# Path to cluster_guc.o + cluster_elog.o (needed by test_cluster_guc only).
# These reference PG backend symbols (DefineCustomIntVariable, etc.) that
# the test stubs out locally.
CLUSTER_GUC_O = $(top_builddir)/src/backend/cluster/cluster_guc.o
CLUSTER_ELOG_O = $(top_builddir)/src/backend/cluster/cluster_elog.o

# Include path for unit_test.h (this dir) and cluster headers.
override CPPFLAGS := -I. -I$(top_srcdir)/src/include $(CPPFLAGS)


# ----------
# Default target: build all tests
# ----------
TESTS += test_cluster_space_lazy_fork
TESTS += test_cluster_current_mx_publication_cassert test_cluster_current_mx_publication_nocassert

all: $(TESTS) check_resource_x_send_c1

cluster_unit_port_stubs.o: cluster_unit_port_stubs.c


CLUSTER_SHMEM_O = $(top_builddir)/src/backend/cluster/cluster_shmem.o
CLUSTER_SIGNAL_O = $(top_builddir)/src/backend/cluster/cluster_signal.o
CLUSTER_VIEWS_O = $(top_builddir)/src/backend/cluster/cluster_views.o
CLUSTER_IC_O = $(top_builddir)/src/backend/cluster/cluster_ic.o
CLUSTER_IC_ENVELOPE_O = $(top_builddir)/src/backend/cluster/cluster_ic_envelope.o
CLUSTER_IC_ROUTER_O = $(top_builddir)/src/backend/cluster/cluster_ic_router.o
CLUSTER_CONF_O = $(top_builddir)/src/backend/cluster/cluster_conf.o
CLUSTER_PGSTAT_O = $(top_builddir)/src/backend/cluster/cluster_pgstat.o
CLUSTER_DEBUG_O = $(top_builddir)/src/backend/cluster/cluster_debug.o
CLUSTER_SHARED_FS_O = $(top_builddir)/src/backend/cluster/storage/cluster_shared_fs.o
CLUSTER_SHARED_FS_STUB_O = $(top_builddir)/src/backend/cluster/storage/cluster_shared_fs_stub.o
CLUSTER_SHARED_FS_LOCAL_O = $(top_builddir)/src/backend/cluster/storage/cluster_shared_fs_local.o
CLUSTER_SHARED_FS_SHAREDFS_O = $(top_builddir)/src/backend/cluster/storage/cluster_shared_fs_sharedfs.o
CLUSTER_SHARED_FS_BLOCK_DEVICE_O = $(top_builddir)/src/backend/cluster/storage/cluster_shared_fs_block_device.o
CLUSTER_PR_SCSI_O = $(top_builddir)/src/backend/cluster/storage/cluster_pr_scsi.o
CLUSTER_SMGR_O = $(top_builddir)/src/backend/cluster/storage/cluster_smgr.o
CLUSTER_STARTUP_PHASE_O = $(top_builddir)/src/backend/cluster/cluster_startup_phase.o
CLUSTER_LMON_O = $(top_builddir)/src/backend/cluster/cluster_lmon.o
CLUSTER_LCK_O = $(top_builddir)/src/backend/cluster/cluster_lck.o
CLUSTER_DIAG_O = $(top_builddir)/src/backend/cluster/cluster_diag.o
CLUSTER_STATS_O = $(top_builddir)/src/backend/cluster/cluster_stats.o
CLUSTER_CSSD_O = $(top_builddir)/src/backend/cluster/cluster_cssd.o
CLUSTER_QVOTEC_O = $(top_builddir)/src/backend/cluster/cluster_qvotec.o
CLUSTER_QVOTEC_PGSA_TEST_O = cluster_qvotec_pgsa_test.o
CLUSTER_FENCE_O = $(top_builddir)/src/backend/cluster/cluster_fence.o
CLUSTER_RECONFIG_O = $(top_builddir)/src/backend/cluster/cluster_reconfig.o
CLUSTER_EPOCH_BALLOT_O = $(top_builddir)/src/backend/cluster/cluster_epoch_ballot.o
CLUSTER_REPLACEMENT_EPISODE_O = $(top_builddir)/src/backend/cluster/cluster_replacement_episode.o
CLUSTER_REPLACEMENT_REQUEST_O = $(top_builddir)/src/backend/cluster/cluster_replacement_request.o
CLUSTER_REPLACEMENT_WIRE_O = $(top_builddir)/src/backend/cluster/cluster_replacement_wire.o
CLUSTER_UNDO_ROOT_DESCRIPTOR_O = $(top_builddir)/src/backend/cluster/cluster_undo_root_descriptor.o
CLUSTER_VOTING_DISK_IO_O = $(top_builddir)/src/backend/cluster/cluster_voting_disk_io.o
CLUSTER_QUORUM_DECISION_O = $(top_builddir)/src/backend/cluster/cluster_quorum_decision.o
CLUSTER_SCN_O = test_cluster_unit_gc_cluster_scn.o
CLUSTER_ADG_O = $(top_builddir)/src/backend/cluster/cluster_adg.o
CLUSTER_LNS_O = $(top_builddir)/src/backend/cluster/cluster_lns.o
CLUSTER_GES_O = $(top_builddir)/src/backend/cluster/cluster_ges.o
CLUSTER_GES_REPLY_WAIT_O = $(top_builddir)/src/backend/cluster/cluster_ges_reply_wait.o
CLUSTER_GRD_OUTBOUND_O = $(top_builddir)/src/backend/cluster/cluster_grd_outbound.o
CLUSTER_GRD_O = $(top_builddir)/src/backend/cluster/cluster_grd.o
CLUSTER_LMD_O = $(top_builddir)/src/backend/cluster/cluster_lmd.o
CLUSTER_LMD_GRAPH_O = $(top_builddir)/src/backend/cluster/cluster_lmd_graph.o
CLUSTER_LMD_WAIT_STATE_O = $(top_builddir)/src/backend/cluster/cluster_lmd_wait_state.o
CLUSTER_CANCEL_TOKEN_O = $(top_builddir)/src/backend/cluster/cluster_cancel_token.o
CLUSTER_LMD_PROBE_COLLECTOR_O = $(top_builddir)/src/backend/cluster/cluster_lmd_probe_collector.o
CLUSTER_LOCK_ACQUIRE_O = $(top_builddir)/src/backend/cluster/cluster_lock_acquire.o
# spec-2.30 D9: test_cluster_pcm_lock links cluster_pcm_lock.o to exercise
# the transition validator + counter accessors standalone (20 PG-runtime
# deps stubbed in the test binary).
CLUSTER_PCM_LOCK_O = $(top_builddir)/src/backend/cluster/cluster_pcm_lock.o
CLUSTER_PCM_OWN_O = test_cluster_unit_gc_cluster_pcm_own.o
CLUSTER_PCM_DIRECT_INIT_O = $(top_builddir)/src/backend/cluster/cluster_pcm_direct_init.o
CLUSTER_RESOURCE_X_IDENTITY_O = \
	$(top_builddir)/src/backend/cluster/cluster_resource_x_identity.o
CLUSTER_RESOURCE_X_NODE_WIRE_O = \
	$(top_builddir)/src/backend/cluster/cluster_resource_x_node_wire.o
# Decoded frames embed identity and PAGE/WAL proofs by value. Both sides of
# the codec call must rebuild when those layouts change.
CLUSTER_RESOURCE_X_WIRE_LAYOUT_HEADERS = \
	$(top_srcdir)/src/include/cluster/cluster_resource_x_node_wire.h \
	$(top_srcdir)/src/include/cluster/cluster_resource_x_identity.h \
	$(top_srcdir)/src/include/cluster/cluster_buffer_desc.h \
	$(top_srcdir)/src/include/storage/buf_internals.h \
	$(top_srcdir)/src/include/cluster/cluster_page_wal.h \
	$(top_srcdir)/src/include/cluster/cluster_page_stable_base.h \
	$(top_srcdir)/src/include/cluster/cluster_wal_source.h \
	$(top_srcdir)/src/include/cluster/cluster_wal_claim.h \
	$(top_srcdir)/src/include/cluster/cluster_control_root.h \
	$(top_srcdir)/src/include/storage/relfilelocator.h
$(CLUSTER_RESOURCE_X_NODE_WIRE_O) test_cluster_pcm_lock_clock_product.o: \
		$(CLUSTER_RESOURCE_X_WIRE_LAYOUT_HEADERS)
CLUSTER_RESOURCE_X_RETRY_O = \
	$(top_builddir)/src/backend/cluster/cluster_resource_x_retry.o
CLUSTER_IC_TIER1_O = $(top_builddir)/src/backend/cluster/cluster_ic_tier1.o
CLUSTER_GCS_O = $(top_builddir)/src/backend/cluster/cluster_gcs.o

test_cluster_resource_x_identity: test_cluster_resource_x_identity.c \
		cluster_resource_x_wire_f076.h unit_test.h \
		$(CLUSTER_RESOURCE_X_IDENTITY_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_RESOURCE_X_IDENTITY_O) \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

test_cluster_resource_x_node_wire: test_cluster_resource_x_node_wire.c unit_test.h \
		$(CLUSTER_RESOURCE_X_IDENTITY_O) $(CLUSTER_RESOURCE_X_NODE_WIRE_O) \
		$(top_srcdir)/src/include/cluster/cluster_resource_x_node_wire.h \
		$(top_srcdir)/src/include/cluster/cluster_ic.h
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_RESOURCE_X_IDENTITY_O) $(CLUSTER_RESOURCE_X_NODE_WIRE_O) \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

test_cluster_resource_x_retry: test_cluster_resource_x_retry.c unit_test.h \
		$(CLUSTER_RESOURCE_X_IDENTITY_O) $(CLUSTER_RESOURCE_X_RETRY_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_RESOURCE_X_IDENTITY_O) $(CLUSTER_RESOURCE_X_RETRY_O) \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

test_cluster_resource_x_handoff: test_cluster_resource_x_handoff.c unit_test.h \
		$(CLUSTER_RESOURCE_X_IDENTITY_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_RESOURCE_X_IDENTITY_O) \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-5.15 D9: test_cluster_membership links cluster_membership.o (pure layer:
# monotonic-incarnation vet + membership-state decision table).  The pure layer
# has no PG-backend dependencies, so nothing is stubbed beyond the Assert
# ExceptionalCondition hook.
CLUSTER_MEMBERSHIP_O = $(top_builddir)/src/backend/cluster/cluster_membership.o
test_cluster_membership: test_cluster_membership.c unit_test.h $(CLUSTER_VERSION_O) \
		$(CLUSTER_MEMBERSHIP_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) $(CLUSTER_MEMBERSHIP_O) \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-7.3 D1: test_cluster_lms_shard links cluster_lms_shard.o (pure layer:
# BufferTag -> worker shard map).  Links libpgcommon_srv.a for
# hash_bytes_extended, mirroring test_cluster_grd.
CLUSTER_LMS_SHARD_O = $(top_builddir)/src/backend/cluster/cluster_lms_shard.o
CLUSTER_LMS_LIFECYCLE_O = $(top_builddir)/src/backend/cluster/cluster_lms_lifecycle.o
test_cluster_lms_shard: test_cluster_lms_shard.c unit_test.h $(CLUSTER_VERSION_O) \
		$(CLUSTER_LMS_SHARD_O) $(CLUSTER_LMS_LIFECYCLE_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) $(CLUSTER_LMS_SHARD_O) $(CLUSTER_LMS_LIFECYCLE_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-7.3 D5: test_cluster_gcs_block_dedup links cluster_gcs_block_dedup.o
# (real per-worker sharded lookup/install/GC/counter paths) + cluster_lms_shard.o,
# with the fake-shmem stub family in the test file.  libpgcommon_srv.a is pulled
# for hash_bytes_extended (cluster_lms_shard), mirroring test_cluster_lms_shard.
CLUSTER_GCS_BLOCK_DEDUP_O = $(top_builddir)/src/backend/cluster/cluster_gcs_block_dedup.o
test_cluster_gcs_block_dedup: test_cluster_gcs_block_dedup.c unit_test.h $(CLUSTER_VERSION_O) \
		$(CLUSTER_GCS_BLOCK_DEDUP_O) $(CLUSTER_LMS_SHARD_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) $(CLUSTER_GCS_BLOCK_DEDUP_O) $(CLUSTER_LMS_SHARD_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-7.3 D9: test_cluster_gcs_block_shard links cluster_gcs_block_shard.o
# (the REAL staging-path payload -> worker router, extracted as a pure file)
# + cluster_lms_shard.o so the route == shard_for_tag agreement is asserted
# against both real objects.  libpgcommon_srv.a for hash_bytes_extended.
CLUSTER_GCS_BLOCK_SHARD_O = $(top_builddir)/src/backend/cluster/cluster_gcs_block_shard.o
# Keep the real decoder caller in step with its payload layouts even when
# compiler-generated header dependencies are disabled.
$(CLUSTER_GCS_BLOCK_SHARD_O): \
		$(CLUSTER_RESOURCE_X_WIRE_LAYOUT_HEADERS) \
		$(top_srcdir)/src/include/cluster/cluster_gcs_block.h \
		$(top_srcdir)/src/include/cluster/cluster_ic_envelope.h \
		$(top_srcdir)/src/include/cluster/cluster_lms_shard.h \
		$(top_srcdir)/src/include/cluster/cluster_multixact_current_wire.h \
		$(top_srcdir)/src/include/cluster/cluster_terminal_ref_census.h \
		$(top_srcdir)/src/include/cluster/cluster_multixact_current.h
test_cluster_gcs_block_shard: test_cluster_gcs_block_shard.c unit_test.h $(CLUSTER_VERSION_O) \
		$(CLUSTER_GCS_BLOCK_SHARD_O) $(CLUSTER_LMS_SHARD_O) \
		$(CLUSTER_RESOURCE_X_IDENTITY_O) $(CLUSTER_RESOURCE_X_NODE_WIRE_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) $(CLUSTER_GCS_BLOCK_SHARD_O) $(CLUSTER_LMS_SHARD_O) \
		$(CLUSTER_RESOURCE_X_IDENTITY_O) $(CLUSTER_RESOURCE_X_NODE_WIRE_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-6.5 D0/D1: test_cluster_backup links only the dependency-light
# manifest/PITR helper object.  Runtime SQL/shmem code stays in
# cluster_backup.o and is intentionally not pulled into this pure test.
CLUSTER_BACKUP_MANIFEST_O = $(top_builddir)/src/backend/cluster/cluster_backup_manifest.o
test_cluster_backup: test_cluster_backup.c unit_test.h $(CLUSTER_VERSION_O) \
		$(CLUSTER_BACKUP_MANIFEST_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) $(CLUSTER_BACKUP_MANIFEST_O) \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@


# Most tests link only cluster_version.o.  test_cluster_guc /
# test_cluster_shmem / test_cluster_signal / test_cluster_views /
# test_cluster_gviews / test_cluster_ic / test_cluster_conf have
# separate rules because they also link additional cluster_*.o
# objects (the test files stub the PG backend symbols those
# objects reference).
SIMPLE_TESTS = $(filter-out test_cluster_current_mx_publication_cassert test_cluster_current_mx_publication_nocassert test_cluster_native_itl_trace test_cluster_catalog_trace test_cluster_grd_capacity test_cluster_grd_dsa test_cluster_cr_shared_route test_cluster_tt_rollback_entry test_cluster_drop_work test_cluster_smgr_drop test_cluster_shared_fs_drop test_cluster_formation_restart test_cluster_cold_recovery_validate test_cluster_cold_recovery_io test_cluster_cold_recovery_complete test_cluster_recovery_merge_seal test_cluster_recovery_merge_complete test_cluster_typed_redo test_cluster_cold_recovery_space test_cluster_cold_recovery_space_refail test_cluster_cold_recovery_refail test_cluster_cold_recovery_replay test_cluster_cold_recovery_plan test_cluster_cold_recovery_decode test_cluster_cold_recovery_startup test_cluster_update_trace test_cluster_wait_resources test_cluster_content_trace test_cluster_content_trace_exec test_cluster_pcm_service_trace test_cluster_tx_identity_trace test_cluster_ic_tier1_partial test_cluster_lms_outbound test_cluster_guc test_cluster_shmem test_cluster_signal test_cluster_views test_cluster_gviews test_cluster_ic test_cluster_conf test_cluster_ic_mock test_cluster_inject test_cluster_pgstat test_cluster_debug test_cluster_shared_fs test_cluster_shared_fs_sharedfs test_cluster_shared_fs_block_device test_cluster_smgr test_cluster_startup_phase test_cluster_authority_storage test_cluster_serving_sample test_cluster_lmon test_cluster_lck test_cluster_diag test_cluster_stats test_cluster_cssd test_cluster_qvotec test_cluster_voting_disk_io test_cluster_quorum_decision test_cluster_scn test_cluster_scn_frontier test_cluster_adg test_cluster_epoch test_cluster_epoch_ballot_codec test_cluster_fence test_cluster_reconfig test_cluster_ges test_cluster_grd_outbound test_cluster_grd test_cluster_grd_starvation test_cluster_lmd test_cluster_lmd_graph test_cluster_lmd_groups test_cluster_lmd_wait_state test_cluster_cancel_token test_cluster_lmd_probe_collector test_cluster_lock_acquire test_cluster_advisory test_cluster_terminal_authority test_cluster_retention test_cluster_visibility_variants test_cluster_writer_chain test_cluster_tt_2pc test_cluster_stage3_acceptance test_cluster_undo_buf test_cluster_block_apply test_cluster_thread_apply test_cluster_thread_replay test_cluster_thread_driver test_cluster_thread_orchestrator test_cluster_write_fence test_cluster_write_fence_durable test_cluster_write_fence_cache test_cluster_stage4_acceptance test_cluster_stage5_integrated_acceptance test_cluster_stage5_beta_acceptance test_cluster_ges_mode test_cluster_sequence test_cluster_shared_catalog test_cluster_hw test_cluster_dl test_cluster_extend_gate test_cluster_recovery_serial test_cluster_ts test_cluster_ko test_cluster_hw_snapshot test_cluster_cf_authority test_cluster_control_root test_cluster_recovery_duty test_cluster_formation_witness test_cluster_cf_storage test_cluster_cf_enqueue test_cluster_cf_phase2 test_cluster_cf_stats test_cluster_hang test_cluster_hang_resolve test_cluster_cr_server_policy test_cluster_touched_peers test_cluster_clean_leave test_cluster_membership test_cluster_node_remove test_cluster_resolver_cache test_cluster_backup test_cluster_hang_acceptance test_cluster_gcs_reqid test_cluster_runtime_visibility test_cluster_xid_stripe test_cluster_mxid_stripe test_cluster_share_barrier test_cluster_heap_barrier test_cluster_bufmgr_pcm_hook test_cluster_cr test_cluster_cr_admit test_cluster_cr_admit_stat test_cluster_cr_cache test_cluster_cr_coordinator test_cluster_cr_key test_cluster_cr_lifecycle test_cluster_cr_pool test_cluster_cr_tuple test_cluster_cr_tuple_stat test_cluster_gcs_block test_cluster_gcs_block_2way test_cluster_gcs_block_3way test_cluster_gcs_block_lost_write test_cluster_gcs_block_retransmit test_cluster_gcs_block_dedup_reclaim test_cluster_gcs_block_dedup_htab test_cluster_gcs_dispatch test_cluster_ges_handoff test_cluster_heap_lock_tuple test_cluster_hw_lease test_cluster_ic_envelope test_cluster_ic_router test_cluster_itl_cleanout test_cluster_itl_cleanout_perf test_cluster_itl_reader_real_triple test_cluster_itl_touch test_cluster_active_itl_transfer test_cluster_itl_wal test_cluster_multixact test_cluster_multixact_current test_cluster_multixact_served test_cluster_pcm_lock test_cluster_pcm_own test_cluster_pcm_direct_init test_cluster_perf_gates test_cluster_recovery_merge test_cluster_recovery_plan test_cluster_recovery_worker test_cluster_reverse_key test_cluster_sinval test_cluster_sinval_ack test_cluster_snapshot_source test_cluster_stage2_acceptance test_cluster_stage5_5_cr_acceptance test_cluster_subtrans test_cluster_tt_durable test_cluster_tt_slot_allocator test_cluster_tt_status test_cluster_tt_status_hint test_cluster_uba test_cluster_undo_format test_cluster_undo_lifecycle test_cluster_undo_record test_cluster_undo_block0 test_cluster_undo_smgr_publication test_cluster_visibility_decide_scn test_cluster_visibility_fork test_cluster_visibility_inject test_cluster_wal_state test_cluster_wal_thread test_cluster_xnode_lever test_cluster_xnode_profile test_cluster_pi_shadow test_cluster_oid_lease test_cluster_xid_authority test_cluster_recovery_anchor test_cluster_relmap_authority test_cluster_lms_shard test_cluster_gcs_block_dedup test_cluster_gcs_block_shard test_cluster_undo_resid test_cluster_undo_authority test_cluster_undo_gcs test_cluster_undo_verdict test_cluster_vis_undo_verdict_map test_cluster_undo_horizon test_cluster_r4_static_model test_cluster_r4_tx_locator test_cluster_r4_tx_outcome test_cluster_r4_cr_walk test_cluster_r4_activation_record test_cluster_r4_activation_fsm test_cluster_r4_lock_order,$(TESTS))
SIMPLE_TESTS := $(filter-out test_cluster_startup_relcache_owner,$(SIMPLE_TESTS))
SIMPLE_TESTS := $(filter-out test_cluster_tt_terminal_trace,$(SIMPLE_TESTS))
SIMPLE_TESTS := $(filter-out test_cluster_relation_size,$(SIMPLE_TESTS))
SIMPLE_TESTS := $(filter-out test_cluster_heap_cr_reuse test_cluster_snapshot_admission test_cluster_undo_header_durability test_cluster_tt_2pc_finish test_cluster_control_transport test_cluster_cr_native_origin test_cluster_cr_mvcc_origin test_cluster_tt_abort_owner test_cluster_tt_active_owner test_cluster_pcm_aux_consumer test_cluster_pcm_aux_reobserve test_cluster_multixact_current_stats \
		test_cluster_r4_production_reachability test_cluster_heap_update_temp_lock test_cluster_heap_dml_lifetime \
		test_cluster_pcm_aux_mutation test_cluster_heap_extend_current test_cluster_heap_pair_scope \
		test_cluster_heap_inplace \
		test_cluster_resource_x_identity test_cluster_resource_x_node_wire \
		test_cluster_resource_x_terminal_ingress \
		test_cluster_resource_x_retry \
		test_cluster_resource_x_handoff test_cluster_retained_remote \
		test_cluster_r4_d10_hint_source test_cluster_r4_d10_tt_source \
		test_cluster_r4_d10_multi_source test_cluster_sf_dep test_cluster_wal_state_rmw \
		test_cluster_ges_reply_wait test_cluster_xid_stripe_evidence test_cluster_xid_stripe_boot test_cluster_xid_allocation \
		test_cluster_replacement_episode \
		test_cluster_replacement_request \
		test_cluster_undo_root_descriptor \
		test_cluster_xlog_insert_end test_cluster_subtrans_startup test_cluster_subtrans_durability test_cluster_subtrans_order test_cluster_clog_startup test_cluster_multixact_startup test_cluster_multixact_limits test_cluster_multixact_limits_io test_cluster_commit_ts_startup \
		test_cluster_undo_block0_current \
		test_cluster_gcs_block_dedup_r4_route test_cluster_r4_route_policy \
		test_cluster_r4_lms_controls test_cluster_r4_slot_reservation \
		test_cluster_r4_observe test_cluster_r4_multi_subx_2pc \
		test_cluster_r4_scratch_resolver,$(SIMPLE_TESTS))
SIMPLE_TESTS := $(filter-out test_cluster_native_wal_stop test_cluster_hw_initdb test_cluster_hw_cold test_cluster_cr_inline_stop test_cluster_mrp_stop test_cluster_backup_stop test_cluster_recovery_stop test_cluster_node_remove_stop test_cluster_postmaster_stop test_cluster_checkpointer_stop test_cluster_allocation_stop test_cluster_raw_device_capacity test_cluster_replacement_wire \
		test_cluster_external_fence test_pgrac_external_fence_protocol \
		test_cluster_wal_retention test_cluster_terminal_ref_census test_cluster_ctrc_cleaner test_cluster_ctrc_successor_fence test_cluster_ctrc_dispatch test_cluster_heap_receipt \
		test_cluster_ctrc_capacity test_cluster_undo_cleaner_capacity test_cluster_normal_stop test_cluster_ic_chunk_stop test_cluster_gcs_stop test_cluster_sinval_stop test_cluster_catalog_inval test_cluster_ges_holder test_cluster_ko_relation_scan test_cluster_ko_current_admission test_cluster_storage_quorum test_cluster_storage_corosync test_cluster_storage_sql_route test_cluster_storage_backend test_cluster_ko_stop test_cluster_ko_wait_trace test_cluster_ko_extend_range test_cluster_ko_extend_recovery test_cluster_rdma_stop test_cluster_rdma_stop_disabled test_cluster_ic_stop,$(SIMPLE_TESTS))

SIMPLE_TESTS := $(filter-out test_pgrac_fenced_config test_pgrac_fenced_core \
		test_pgrac_fenced_journal test_pgrac_fenced_provider \
		test_pgrac_fenced_operation test_pgrac_fenced_rejoin \
		test_pgrac_fenced_rejoin_async \
		test_pgrac_fenced_rejoin_coordinator \
		test_pgrac_fenced_session \
		test_pgrac_fenced_schedule test_pgrac_fenced_async test_pgrac_fenced_process_group \
		test_pgrac_fenced_coordinator \
		test_pgrac_fenced_ipmi test_pgrac_fenced_ipmi_exec \
		test_pgrac_fenced_ctl,$(SIMPLE_TESTS))
SIMPLE_TESTS := $(filter-out test_cluster_buffer_cr test_cluster_buffer_mapping test_cluster_page_edge test_cluster_port_runtime,$(SIMPLE_TESTS))
SIMPLE_TESTS := $(filter-out test_cluster_pi_contribution_stream,$(SIMPLE_TESTS))
SIMPLE_TESTS := $(filter-out test_cluster_heap_prepare_diagnostic,$(SIMPLE_TESTS))
SIMPLE_TESTS := $(filter-out test_cluster_heap_horizon,$(SIMPLE_TESTS))
SIMPLE_TESTS := $(filter-out test_cluster_tt_terminal_route,$(SIMPLE_TESTS))
SIMPLE_TESTS := $(filter-out test_pgrac_protected_set test_pgrac_fenced_drain test_pgrac_fenced_map_filter test_pgrac_fenced_drain_sign_filter,$(SIMPLE_TESTS))
SIMPLE_TESTS := $(filter-out test_pgrac_fenced_pacemaker test_pgrac_fenced_cib,$(SIMPLE_TESTS))
# PGRAC: production journal validation is linked into target command tests.
SIMPLE_TESTS := $(filter-out test_pgrac_fenced_target_command test_pgrac_fenced_target_reply,$(SIMPLE_TESTS))
SIMPLE_TESTS := $(filter-out test_pgrac_fenced_target_request,$(SIMPLE_TESTS))
SIMPLE_TESTS := $(filter-out test_pgrac_fenced_pacemaker_owned,$(SIMPLE_TESTS))
SIMPLE_TESTS := $(filter-out test_pgrac_fenced_target_client,$(SIMPLE_TESTS))
SIMPLE_TESTS := $(filter-out test_cluster_hw_handoff,$(SIMPLE_TESTS))
SIMPLE_TESTS := $(filter-out test_cluster_page_edge_reader,$(SIMPLE_TESTS))
SIMPLE_TESTS := $(filter-out test_cluster_heap_epq_wait,$(SIMPLE_TESTS))
SIMPLE_TESTS := $(filter-out test_cluster_undo_extent_claim,$(SIMPLE_TESTS))
SIMPLE_TESTS := $(filter-out test_cluster_rf_route,$(SIMPLE_TESTS))
SIMPLE_TESTS := $(filter-out test_cluster_page_detached,$(SIMPLE_TESTS))
SIMPLE_TESTS := $(filter-out test_cluster_page_guard,$(SIMPLE_TESTS))
SIMPLE_TESTS := $(filter-out test_cluster_page_authority,$(SIMPLE_TESTS))
SIMPLE_TESTS := $(filter-out test_cluster_thread_recovery_fabric_plan,$(SIMPLE_TESTS))
SIMPLE_TESTS := $(filter-out test_cluster_thread_recovery_fabric_apply,$(SIMPLE_TESTS))
SIMPLE_TESTS := $(filter-out test_cluster_thread_recovery_fabric_scan,$(SIMPLE_TESTS))
SIMPLE_TESTS := $(filter-out test_cluster_thread_recovery_fabric_execute,$(SIMPLE_TESTS))
SIMPLE_TESTS := $(filter-out test_cluster_thread_recovery_authority,$(SIMPLE_TESTS))
SIMPLE_TESTS := $(filter-out test_cluster_page_online_plan,$(SIMPLE_TESTS))
SIMPLE_TESTS := $(filter-out test_cluster_page_replay_batch,$(SIMPLE_TESTS))
SIMPLE_TESTS := $(filter-out test_cluster_page_install,$(SIMPLE_TESTS))
SIMPLE_TESTS := $(filter-out test_cluster_page_producer test_cluster_space_fork test_cluster_space_identity test_cluster_space_page_verify test_cluster_space_table_size test_cluster_space_wal test_cluster_space_storage test_cluster_space_token_clock test_cluster_space_recovery test_cluster_space_cache test_cluster_space_recovery_route test_cluster_space_copy test_cluster_space_copy_version test_cluster_heap_insert_version test_cluster_heap_handoff_wal test_cluster_vm_version test_cluster_vm_redo,$(SIMPLE_TESTS))
SIMPLE_TESTS := $(filter-out test_cluster_space_lazy_fork,$(SIMPLE_TESTS))
SIMPLE_TESTS := $(filter-out test_cluster_pcm_stop_cv test_cluster_pcm_wait_exit,$(SIMPLE_TESTS))
SIMPLE_TESTS := $(filter-out test_cluster_generic_version test_cluster_generic_redo,$(SIMPLE_TESTS))
SIMPLE_TESTS := $(filter-out test_cluster_wal_checkpoint_sample,$(SIMPLE_TESTS))
SIMPLE_TESTS := $(filter-out test_cluster_wal_retained_cut test_cluster_wal_retained_cut_records,$(SIMPLE_TESTS))
SIMPLE_TESTS := $(filter-out test_cluster_heap_inplace_version test_cluster_heap_maintenance_version,$(SIMPLE_TESTS))
SIMPLE_TESTS := $(filter-out test_cluster_vm_visible_version,$(SIMPLE_TESTS))
SIMPLE_TESTS := $(filter-out test_cluster_btree_build_version,$(SIMPLE_TESTS))
TESTS += test_cluster_space_extend
SIMPLE_TESTS := $(filter-out test_cluster_btree_leaf_version test_cluster_btree_handoff_wal,$(SIMPLE_TESTS))
TESTS += test_cluster_btree_structure_version test_cluster_btree_split_handoff_wal
TESTS += test_cluster_btree_hw_restart
TESTS += test_cluster_btree_hw_paths
TESTS += test_cluster_sequence_version test_cluster_sequence_ddl
TESTS += test_cluster_relation_wal_policy
TESTS += test_cluster_heap_small_redo
TESTS += test_cluster_btree_redo test_cluster_cold_init_redo
TESTS += test_cluster_page_dependency
TESTS += test_cluster_undo_producer
TESTS += test_cluster_undo_native_lifecycle
TESTS += test_cluster_undo_recovery
TESTS += test_cluster_remote_xact_directory
TESTS += test_cluster_multixact_recovery
TESTS += test_cluster_space_reservation
CLUSTER_BLOCK_APPLY_O = test_cluster_unit_gc_cluster_block_apply.o \
		test_cluster_block_apply_btree_product.o
SIMPLE_TESTS := $(filter-out test_cluster_page_anchor_cache,$(SIMPLE_TESTS))
SIMPLE_TESTS := $(filter-out test_cluster_page_stable_base,$(SIMPLE_TESTS))
SIMPLE_TESTS := $(filter-out test_cluster_side_xact test_cluster_pi_contribution,$(SIMPLE_TESTS))
SIMPLE_TESTS := $(filter-out test_cluster_side_online_owner test_cluster_remote_xact_writer,$(SIMPLE_TESTS))
SIMPLE_TESTS := $(filter-out test_cluster_r4_tx_enqueue,$(SIMPLE_TESTS))
# PGRAC: real configuration object tests have their own link rule.
# Author: SqlRush <sqlrush@gmail.com>
SIMPLE_TESTS := $(filter-out test_cluster_shared_config,$(SIMPLE_TESTS))
SIMPLE_TESTS := $(filter-out test_cluster_shared_parameters test_cluster_shared_config_alter test_cluster_checkpoint_pi_tick,$(SIMPLE_TESTS))
SIMPLE_TESTS := $(filter-out test_cluster_config_delivery_driver,$(SIMPLE_TESTS))
SIMPLE_TESTS := $(filter-out test_cluster_config_delivery_route,$(SIMPLE_TESTS))
SIMPLE_TESTS := $(filter-out test_cluster_service_observe,$(SIMPLE_TESTS))
# PGRAC: shared frontend/backend binding codec uses its real common library.
SIMPLE_TESTS := $(filter-out test_pgrac_control_binding,$(SIMPLE_TESTS))
SIMPLE_TESTS := $(filter-out test_cluster_catalog_manifest test_cluster_catalog_init test_cluster_catalog_startup,$(SIMPLE_TESTS))
SIMPLE_TESTS := $(filter-out test_cluster_relmap_init,$(SIMPLE_TESTS))

# Fresh image constructor must link as a frontend, without backend services.
test_cluster_relmap_init: test_cluster_relmap_init.c unit_test.h \
		$(top_srcdir)/src/include/common/relmap.h \
		$(top_srcdir)/src/include/cluster/cluster_relmap_authority.h \
		$(top_builddir)/src/common/libpgcommon.a $(top_builddir)/src/port/libpgport.a
	$(CC) $(CFLAGS) $(CPPFLAGS) -DFRONTEND $< \
		$(top_builddir)/src/common/libpgcommon.a $(top_builddir)/src/port/libpgport.a -o $@

# PGRAC: execute original entry-point prologues before any native mutation.
TESTS += test_cluster_storage_subtransaction
TESTS += test_cluster_fresh_scope

# Include tests registered after the initial all prerequisite expansion.
all: $(TESTS)
test_cluster_fresh_control.inc: $(top_srcdir)/src/backend/access/transam/xlog.c Makefile
	awk '/^XLogValidateControlFile\(/ { print "void"; emit=1; count++ } \
	     emit { print } /^}/ { emit=0 } END { if (count != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
test_cluster_fresh_startup.inc: $(top_srcdir)/src/backend/access/transam/xlog.c Makefile
	awk '/^LocalProcessControlFile\(/ { print "void"; emit=1; count++ } \
	     emit { print } /^}/ { emit=0 } END { if (count != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
test_cluster_fresh_read.inc: $(top_srcdir)/src/common/controldata_utils.c Makefile
	awk '/^get_controlfile\(/ { print "ControlFileData *"; emit=1; count++ } \
	     emit { print } /^}/ { emit=0 } END { if (count != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
test_cluster_fresh_boolean.inc: $(top_srcdir)/src/backend/commands/define.c Makefile
	awk '/^defGetBoolean\(/ { print "bool"; emit=1; count++ } \
	     emit { print } /^}/ { emit=0 } END { if (count != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
test_cluster_fresh_index.inc: $(top_srcdir)/src/backend/commands/indexcmds.c Makefile
	awk '/^CheckClusterIndexAccessMethodName\(/ { print "static void"; emit=1 } \
	     /^CheckClusterIndex(AccessMethod|Support)\(/ { print "void"; emit=1 } \
	     /^DefineIndex\(/ { print "ObjectAddress"; emit=1; create=1; count++ } \
	     /^ExecReindex\(/ { print "void"; emit=1; reindex=1; count++ } \
	     create && /root_save_nestlevel = NewGUCNestLevel/ { print "return InvalidObjectAddress; }"; emit=0; create=0 } \
	     reindex && /params.options =/ { print "return; }"; emit=0; reindex=0 } \
	     emit { print } /^}/ { emit=0 } END { if (count != 2) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
test_cluster_fresh_utility.inc: $(top_srcdir)/src/backend/tcop/utility.c Makefile
	awk '/^standard_ProcessUtility\(/ { inside=1 } \
	     inside && /parsetree = pstmt->utilityStmt;/ { emit=1; count++ } \
	     /readonly_flags = ClassifyUtilityCommandAsReadOnly/ { emit=0 } \
	     emit { print } /^}/ { inside=0 } END { if (count != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
test_cluster_shared_utility.inc: $(top_srcdir)/src/backend/tcop/utility.c Makefile
	awk '/^CheckClusterSharedUtilitySupport\(/ { print "static void"; emit=1; count++ } \
	     emit { print } /^}/ { emit=0 } END { if (count != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
test_cluster_fresh_catalog_index.inc: $(top_srcdir)/src/backend/catalog/index.c Makefile
	awk '/^index_create\(/ { print "Oid"; emit=1; count++ } \
	     emit && /\/\* constraint flags can only be set/ { print "return InvalidOid; }"; emit=0 } \
	     emit { print } END { if (count != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
test_cluster_fresh_scope: test_cluster_fresh_scope.c unit_test.h \
		test_cluster_fresh_control.inc test_cluster_fresh_startup.inc test_cluster_fresh_read.inc \
		test_cluster_fresh_boolean.inc test_cluster_fresh_index.inc test_cluster_fresh_utility.inc \
		test_cluster_fresh_catalog_index.inc test_cluster_shared_utility.inc
	$(CC) $(CFLAGS) -Wno-unused-variable -Wno-unused-but-set-variable $(CPPFLAGS) $< \
		$(CLUSTER_UNIT_PORT_LIBS) $(LDFLAGS) -o $@
# PGRAC: link the real durable-prefix codec/reader, not a test copy.
SIMPLE_TESTS := $(filter-out test_cluster_wal_restart_read test_cluster_wal_writer test_cluster_wal_cut test_cluster_pi_data test_cluster_thread_tail,$(SIMPLE_TESTS))
SIMPLE_TESTS := $(filter-out test_cluster_checkpoint_native test_cluster_startup_cf_entry test_cluster_startup_sync test_cluster_checkpoint_buffers test_cluster_page_data test_cluster_pi_writeback test_cluster_block_redeclare test_cluster_page_wal,$(SIMPLE_TESTS))
SIMPLE_TESTS := $(filter-out test_cluster_control_request,$(SIMPLE_TESTS))
SIMPLE_TESTS := $(filter-out test_cluster_control_retire,$(SIMPLE_TESTS))
SIMPLE_TESTS := $(filter-out test_cluster_control_retire_master,$(SIMPLE_TESTS))
SIMPLE_TESTS := $(filter-out test_cluster_control_cf_poll,$(SIMPLE_TESTS))
SIMPLE_TESTS := $(filter-out test_cluster_control_walr,$(SIMPLE_TESTS))
SIMPLE_TESTS := $(filter-out test_cluster_control_ir,$(SIMPLE_TESTS))
SIMPLE_TESTS := $(filter-out test_cluster_recovery_cold_cut,$(SIMPLE_TESTS))
SIMPLE_TESTS := $(filter-out test_cluster_thread_replay_pi,$(SIMPLE_TESTS))
SIMPLE_TESTS := $(filter-out test_cluster_startup_exit,$(SIMPLE_TESTS))
SIMPLE_TESTS := $(filter-out test_cluster_config_members,$(SIMPLE_TESTS))
SIMPLE_TESTS := $(filter-out test_cluster_config_mount,$(SIMPLE_TESTS))
SIMPLE_TESTS := $(filter-out test_cluster_vacuum_shared_mx,$(SIMPLE_TESTS))
SIMPLE_TESTS := $(filter-out test_cluster_heap_maintenance test_cluster_vm_read_visibility,$(SIMPLE_TESTS))

# PGRAC: real native-family mount carrier, with process lifecycle boundaries.
# Author: SqlRush <sqlrush@gmail.com>
test_cluster_config_mount: test_cluster_config_mount.c unit_test.h \
		$(top_srcdir)/src/backend/cluster/cluster_shared_config_delivery.c cluster_unit_port_stubs.o
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections $< \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(CLUSTER_UNIT_PORT_LIBS) -o $@

# PGRAC: actual member observation codec/collector; native census tested separately.
# Author: SqlRush <sqlrush@gmail.com>
test_cluster_config_members: test_cluster_config_members.c unit_test.h \
		$(top_builddir)/src/backend/cluster/cluster_config_members.o \
		$(top_srcdir)/src/include/cluster/cluster_ic_tier1.h \
		$(top_srcdir)/src/include/cluster/cluster_config_members.h cluster_unit_port_stubs.o
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(top_builddir)/src/backend/cluster/cluster_config_members.o \
		$(top_builddir)/src/common/sha2_srv.o $(CLUSTER_UNIT_PORT_LIBS) -o $@

# PGRAC: actual native-owner adapter with explicit process/transport fixtures.
# Author: SqlRush <sqlrush@gmail.com>
test_cluster_service_observe: test_cluster_service_observe.c unit_test.h \
		$(top_builddir)/src/backend/cluster/cluster_service_observe.o
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(top_builddir)/src/backend/cluster/cluster_service_observe.o $(CLUSTER_UNIT_PORT_LIBS) -o $@

# PGRAC: role-specific original-loop tests abort on unprovided module boundaries.
# Author: SqlRush <sqlrush@gmail.com>
cluster_unit_service_stubs.o: cluster_unit_service_stubs.c
	$(CC) $(CFLAGS) $(CPPFLAGS) -c $< -o $@

# PGRAC: actual evidence codec/collector with transport/producer boundary fixtures.
# Author: SqlRush <sqlrush@gmail.com>
CLUSTER_STARTUP_EXIT_O = $(top_builddir)/src/backend/cluster/cluster_startup_exit.o
test_cluster_startup_exit: test_cluster_startup_exit.c unit_test.h $(CLUSTER_STARTUP_EXIT_O) \
		$(CLUSTER_UNIT_CRYPTOHASH_O) cluster_unit_port_stubs.o
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_STARTUP_EXIT_O) \
		$(CLUSTER_UNIT_CRYPTOHASH_O) $(CLUSTER_UNIT_PORT_LIBS) $(LDFLAGS) $(LIBS) -o $@

# PGRAC: real cleanup registry/codec, with only allocation and LWLock fixtures.
# Author: SqlRush <sqlrush@gmail.com>
CLUSTER_CONTROL_REQUEST_O = $(top_builddir)/src/backend/cluster/cluster_control_request.o
test_cluster_control_request: test_cluster_control_request.c unit_test.h $(CLUSTER_CONTROL_REQUEST_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_CONTROL_REQUEST_O) $(CLUSTER_UNIT_PORT_LIBS) -o $@

CLUSTER_CONTROL_RETIRE_O = $(top_builddir)/src/backend/cluster/cluster_control_retire.o
test_cluster_control_retire: test_cluster_control_retire.c test_cluster_control_request.c unit_test.h \
		$(CLUSTER_CONTROL_REQUEST_O) $(CLUSTER_CONTROL_RETIRE_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_CONTROL_REQUEST_O) $(CLUSTER_CONTROL_RETIRE_O) $(CLUSTER_UNIT_PORT_LIBS) -o $@

# The included production wait loop has disabled diagnostic probes.
test_cluster_r4_tx_enqueue: test_cluster_r4_tx_enqueue.c unit_test.h $(CLUSTER_VERSION_O) cluster_unit_port_stubs.o \
		$(top_srcdir)/src/backend/cluster/cluster_tx_enqueue.c \
		$(top_srcdir)/src/include/cluster/cluster_tx_enqueue.h
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_VERSION_O) cluster_unit_port_stubs.o -o $@

# spec-2.4 D16: test_cluster_epoch links cluster_epoch.o standalone.
# cluster_epoch.c references ShmemInitStruct + cluster_shmem_register_region
# + pg_atomic_*; the test stubs all of these and exercises only the
# get_current accessor + initial-state contract.
CLUSTER_EPOCH_O = $(top_builddir)/src/backend/cluster/cluster_epoch.o
test_cluster_epoch: test_cluster_epoch.c unit_test.h $(CLUSTER_VERSION_O) \
		$(CLUSTER_EPOCH_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) $(CLUSTER_EPOCH_O) \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-5.1a D6: test_cluster_ges_mode links cluster_ges_mode.o (pure layer:
# const matrix + compat / convert-class / DLM-alias / PG-name helpers).
# The pure layer has no PG-backend dependencies, so nothing is stubbed.
CLUSTER_GES_MODE_O = $(top_builddir)/src/backend/cluster/cluster_ges_mode.o
test_cluster_ges_mode: test_cluster_ges_mode.c unit_test.h $(CLUSTER_VERSION_O) \
		$(CLUSTER_GES_MODE_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) $(CLUSTER_GES_MODE_O) \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-5.4 D11: test_cluster_sequence links cluster_sequence.o (pure layer:
# SQ resid encoding + direction-aware batch allocator + instance-cache
# slicing predicate).  The pure layer has no PG-backend dependencies, so
# nothing is stubbed beyond the Assert ExceptionalCondition hook.
CLUSTER_SEQUENCE_O = $(top_builddir)/src/backend/cluster/cluster_sequence.o
test_cluster_sequence: test_cluster_sequence.c unit_test.h $(CLUSTER_VERSION_O) \
		$(CLUSTER_SEQUENCE_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) $(CLUSTER_SEQUENCE_O) \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-5.7a D1: test_cluster_hw links cluster_hw.o (pure layer: HW resid
# encoding + three-state extend classifier + master-side batch allocator
# math).  The pure layer has no PG-backend dependencies, so nothing is
# stubbed beyond the Assert ExceptionalCondition hook.
CLUSTER_HW_O = $(top_builddir)/src/backend/cluster/cluster_hw.o
test_cluster_hw: test_cluster_hw.c unit_test.h $(CLUSTER_VERSION_O) \
		$(CLUSTER_HW_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) $(CLUSTER_HW_O) \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-5.7 D4: test_cluster_dl links cluster_dl.o (pure DL resid encoder) +
# cluster_hw.o (cluster_hw_resid_encode, for the DL-vs-HW distinctness test).
CLUSTER_DL_O = $(top_builddir)/src/backend/cluster/cluster_dl.o
test_cluster_dl: test_cluster_dl.c unit_test.h $(CLUSTER_VERSION_O) \
		$(CLUSTER_DL_O) $(CLUSTER_HW_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) $(CLUSTER_DL_O) $(CLUSTER_HW_O) \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-5.7 §3.1d (v1.5 amend): test_cluster_extend_gate links cluster_extend_gate.o
# (pure liveness engage classifier + wrapper).  The wrapper's six runtime
# accessors (cluster_cf_assess_liveness / cluster_lms_is_ready /
# cluster_lms_wait_for_ready / cluster_qvotec_get_disks_total_count /
# cluster_cssd_get_status / cluster_cssd_get_alive_peer_count) and the
# cluster_ges_request_timeout_ms GUC are mocked in the test, so nothing else is
# linked.
CLUSTER_EXTEND_GATE_O = $(top_builddir)/src/backend/cluster/cluster_extend_gate.o
test_cluster_extend_gate: test_cluster_extend_gate.c unit_test.h $(CLUSTER_VERSION_O) \
		$(CLUSTER_EXTEND_GATE_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) $(CLUSTER_EXTEND_GATE_O) \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-5.7 D8 / RF-ROOT P3: test_cluster_recovery_serial links the pure IR
# encoder plus the typed acquire/release backend.  The test supplies bounded
# backend/GES stubs so
# confirmed versus unconfirmed holder release is exercised without shmem/IPC.
CLUSTER_IR_O = $(top_builddir)/src/backend/cluster/cluster_ir.o
CLUSTER_IR_LOCK_O = $(top_builddir)/src/backend/cluster/cluster_ir_lock.o
test_cluster_recovery_serial: test_cluster_recovery_serial.c unit_test.h $(CLUSTER_VERSION_O) \
		$(CLUSTER_IR_O) $(CLUSTER_IR_LOCK_O) $(CLUSTER_DL_O) $(CLUSTER_HW_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) $(CLUSTER_IR_O) $(CLUSTER_IR_LOCK_O) \
		$(CLUSTER_DL_O) $(CLUSTER_HW_O) \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

CLUSTER_EXTERNAL_FENCE_O = test_cluster_external_fence_product.o
PGRAC_EXTERNAL_FENCE_PROTOCOL_O = \
	$(top_builddir)/src/common/pgrac_external_fence_protocol_srv.o
$(PGRAC_EXTERNAL_FENCE_PROTOCOL_O): \
		$(top_srcdir)/src/common/pgrac_external_fence_protocol.c
	$(MAKE) -C $(top_builddir)/src/common pgrac_external_fence_protocol_srv.o
$(CLUSTER_EXTERNAL_FENCE_O): \
		$(top_srcdir)/src/backend/cluster/cluster_external_fence.c \
		$(top_srcdir)/src/include/cluster/cluster_external_fence.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -DUSE_CLUSTER_UNIT \
		-c $(top_srcdir)/src/backend/cluster/cluster_external_fence.c -o $@
test_cluster_external_fence: test_cluster_external_fence.c unit_test.h \
		$(CLUSTER_EXTERNAL_FENCE_O) $(PGRAC_EXTERNAL_FENCE_PROTOCOL_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_EXTERNAL_FENCE_O) \
		$(PGRAC_EXTERNAL_FENCE_PROTOCOL_O) \
		$(top_builddir)/src/common/libpgcommon.a \
		$(CLUSTER_UNIT_PORT_LIBS) $(LDFLAGS) -lssl -lcrypto -o $@

# spec-5.7 D5: test_cluster_ts links cluster_ts.o (pure TT resid encoders) +
# cluster_ir.o/cluster_dl.o/cluster_hw.o (resid encoders, for the TT-vs-others
# namespace-distinctness test).  Pure layer, no PG-backend deps beyond the Assert
# hook.
CLUSTER_TS_O = $(top_builddir)/src/backend/cluster/cluster_ts.o
test_cluster_ts: test_cluster_ts.c unit_test.h $(CLUSTER_VERSION_O) \
		$(CLUSTER_TS_O) $(CLUSTER_IR_O) $(CLUSTER_DL_O) $(CLUSTER_HW_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) $(CLUSTER_TS_O) $(CLUSTER_IR_O) $(CLUSTER_DL_O) $(CLUSTER_HW_O) \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-5.7 D6: test_cluster_ko links cluster_ko.o (pure KO resid encoder) +
# cluster_dl.o/cluster_ir.o/cluster_hw.o (resid encoders, for the KO-vs-others
# namespace-distinctness test).  Pure layer, no PG-backend deps beyond the Assert
# hook.
CLUSTER_KO_O = test_cluster_unit_gc_cluster_ko.o
test_cluster_ko: test_cluster_ko.c unit_test.h $(CLUSTER_VERSION_O) \
		$(CLUSTER_KO_O) $(CLUSTER_DL_O) $(CLUSTER_IR_O) $(CLUSTER_HW_O) \
		$(top_srcdir)/src/include/cluster/cluster_ko.h
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) $(CLUSTER_KO_O) $(CLUSTER_DL_O) $(CLUSTER_IR_O) $(CLUSTER_HW_O) \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-5.11 D9: test_cluster_hang links cluster_hang_policy.o (the pure Hang
# Manager decision/policy layer: threshold / wait-source tag / exclusion /
# duration kind / quality / top-N store / consistent-snapshot protocol).  No
# PG-backend deps beyond the Assert hook + the two DIAG LWLock stubs; the
# runtime gathering (cluster_hang.o) is exercised by cluster_tap t/30x.
CLUSTER_HANG_POLICY_O = $(top_builddir)/src/backend/cluster/cluster_hang_policy.o
test_cluster_hang: test_cluster_hang.c unit_test.h $(CLUSTER_VERSION_O) \
		$(CLUSTER_HANG_POLICY_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) $(CLUSTER_HANG_POLICY_O) \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-5.12 D9: test_cluster_hang_resolve links cluster_hang_resolve_policy.o
# (the pure Hang Manager disposition decision layer: victim score + comparator,
# HARD-skip / lock-holder classification, fail-CLOSED gate, tier->signal map,
# mode predicates, root-blocker ascent, confirmation/hysteresis machine,
# gate->counter mapping) plus cluster_hang_policy.o (cluster_hang_sample_actionable
# + the store ops the root-ascent / actionable tests reuse).  No PG-backend deps
# beyond the Assert hook + the two DIAG LWLock stubs; -lm for log() in the score.
CLUSTER_HANG_RESOLVE_POLICY_O = $(top_builddir)/src/backend/cluster/cluster_hang_resolve_policy.o
test_cluster_hang_resolve: test_cluster_hang_resolve.c unit_test.h $(CLUSTER_VERSION_O) \
		$(CLUSTER_HANG_RESOLVE_POLICY_O) $(CLUSTER_HANG_POLICY_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) $(CLUSTER_HANG_RESOLVE_POLICY_O) $(CLUSTER_HANG_POLICY_O) \
		$(CLUSTER_UNIT_PORT_LIBS) -lm -o $@

# spec-5.20 D8: test_cluster_hang_acceptance links the same two pure Hang
# Manager policy objects as the 5.11/5.12 unit tests — cluster_hang_resolve_policy.o
# (tier->signal no-SIGKILL map, L5) + cluster_hang_policy.o (cluster_hang_sample_
# actionable safe-direction gate, L6).  The other four tests (L1-L4) are pure
# compile-time enum / macro / oid / roster snapshots.  -lm for log() pulled in
# by the resolve-policy score.
test_cluster_hang_acceptance: test_cluster_hang_acceptance.c unit_test.h $(CLUSTER_VERSION_O) \
		$(CLUSTER_HANG_RESOLVE_POLICY_O) $(CLUSTER_HANG_POLICY_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) $(CLUSTER_HANG_RESOLVE_POLICY_O) $(CLUSTER_HANG_POLICY_O) \
		$(CLUSTER_UNIT_PORT_LIBS) -lm -o $@

# spec-6.12b: test_cluster_cr_server_policy links cluster_cr_server_policy.o
# (the pure FULL/PARTIAL/DENY split over write_scn-DESC chain origins).  No
# PG-backend deps: the policy is branch-only integer logic.
CLUSTER_CR_SERVER_POLICY_O = $(top_builddir)/src/backend/cluster/cluster_cr_server_policy.o
CLUSTER_CR_SERVER_C0_TEST_O = test_cluster_cr_server_c0_product.o
$(CLUSTER_CR_SERVER_C0_TEST_O): $(top_srcdir)/src/backend/cluster/cluster_cr_server.c \
		$(top_srcdir)/src/include/cluster/cluster_cr_server.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -DUSE_CLUSTER_UNIT -ffunction-sections -fdata-sections \
		-c $< -o $@

test_cluster_cr_server_policy: test_cluster_cr_server_policy.c unit_test.h $(CLUSTER_VERSION_O) \
		$(CLUSTER_CR_SERVER_POLICY_O) $(CLUSTER_CR_SERVER_C0_TEST_O) \
		$(top_builddir)/src/backend/cluster/cluster_undo_retention.o
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) $(CLUSTER_CR_SERVER_POLICY_O) $(CLUSTER_CR_SERVER_C0_TEST_O) \
		$(top_builddir)/src/backend/cluster/cluster_undo_retention.o \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-6.12i: test_cluster_runtime_visibility links cluster_runtime_visibility_policy.o
# (the pure D-i2 live-authority window gate: epoch match + hwm >= anchor_lsn,
# fail-closed on every doubt).  No PG-backend deps: branch-only integer logic.
CLUSTER_RUNTIME_VIS_POLICY_O = $(top_builddir)/src/backend/cluster/cluster_runtime_visibility_policy.o
test_cluster_runtime_visibility: test_cluster_runtime_visibility.c unit_test.h $(CLUSTER_VERSION_O) \
		$(CLUSTER_RUNTIME_VIS_POLICY_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) $(CLUSTER_RUNTIME_VIS_POLICY_O) \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# Execute owned visibility callers and their actual shared/local debt release.
TESTS += test_cluster_visibility_admission
all: test_cluster_visibility_admission

test_cluster_visibility_admission_types.inc: $(top_srcdir)/src/backend/cluster/cluster_runtime_visibility.c \
		$(top_srcdir)/src/backend/cluster/cluster_semantic_activation.c Makefile
	awk '/^#define CLUSTER_SEMANTIC_ADMISSION_COUNTER_TRIES / { print; found++ } \
	     /^typedef struct (ClusterRuntimeCandidateCleanup|ClusterSemanticActivationShmem) / { emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } END { if (found != 3 || emit) exit 1 }' \
		$(top_srcdir)/src/backend/cluster/cluster_runtime_visibility.c \
		$(top_srcdir)/src/backend/cluster/cluster_semantic_activation.c > $@.tmp
	mv $@.tmp $@

test_cluster_visibility_admission_debt.inc: $(top_srcdir)/src/backend/cluster/cluster_semantic_activation.c Makefile
	awk '/^(semantic_activation_feature_bit_index|semantic_activation_feature_index|semantic_activation_counter_increment|semantic_activation_counter_subtract|semantic_activation_release_debt|cluster_semantic_activation_leave)\(/ \
	     { print previous; emit=1; found++ } emit { print } /^}/ { emit=0 } \
	     { previous=$$0 } END { if (found != 6 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_visibility_admission_callers.inc: $(top_srcdir)/src/backend/cluster/cluster_runtime_visibility.c Makefile
	awk '/^(cluster_runtime_visibility_candidate_cleanup|cluster_runtime_visibility_current_owner_lookup_internal|cluster_runtime_visibility_local_terminal_lookup_exact|cluster_runtime_visibility_current_mx_updater_provenance_exact)\(/ \
	     { print previous; emit=1; found++ } emit { print } /^}/ { emit=0 } \
	     { previous=$$0 } END { if (found != 4 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_visibility_admission: test_cluster_visibility_admission.c unit_test.h \
		test_cluster_visibility_admission_types.inc test_cluster_visibility_admission_debt.inc \
		test_cluster_visibility_admission_callers.inc $(CLUSTER_UNIT_PORT_LIBS)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_UNIT_PORT_LIBS) -o $@

.PHONY: clean-visibility-admission
clean-visibility-admission:
	rm -f test_cluster_visibility_admission_*.inc test_cluster_visibility_admission_*.inc.tmp
clean distclean maintainer-clean: clean-visibility-admission

# Exercise the original requester branch and live membership wrapper, with
# proof/transport boundaries supplied by the fixture rather than copied logic.
test_cluster_tt_terminal_route.inc: $(top_srcdir)/src/backend/cluster/cluster_runtime_visibility.c \
		$(top_srcdir)/src/backend/cluster/cluster_undo_authority_snapshot.c \
		$(top_srcdir)/src/backend/cluster/cluster_undo_gcs.c Makefile
	awk '/^(rtvis_try_origin_verdict|cluster_undo_serve_allowed|rtvis_local_freshref_c1b_pair_eligible|cluster_undo_verdict_resolve_internal|cluster_undo_serve_authority_lookup_internal|cluster_undo_serve_authority_lookup|cluster_undo_serve_authority)\(/ \
	     { print previous; emit=1; found++ } emit { print } /^}/ { emit=0 } \
	     { previous=$$0 } END { if (found != 7 || emit) exit 1 }' \
		$(top_srcdir)/src/backend/cluster/cluster_undo_gcs.c \
		$(top_srcdir)/src/backend/cluster/cluster_undo_authority_snapshot.c \
		$(top_srcdir)/src/backend/cluster/cluster_runtime_visibility.c > $@.tmp
	mv $@.tmp $@

test_cluster_tt_terminal_route: test_cluster_tt_terminal_route.c unit_test.h \
		test_cluster_tt_terminal_route.inc $(top_builddir)/src/backend/cluster/cluster_undo_authority.o \
		$(CLUSTER_RUNTIME_VIS_POLICY_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_UNDO_AUTHORITY_O) \
		$(CLUSTER_RUNTIME_VIS_POLICY_O) $(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-5.14 D1: test_cluster_touched_peers links cluster_touched_peers.o (the
# pure per-tx touched bitmap: stamp / poison / intersect / reset / DSM merge).
# The shmem counter hook (cluster_reconfig_note_touched_stamp) and cluster_node_id
# are stubbed locally in the test, so only the bitmap object + libpgport are
# needed; the runtime stamping callsites + D4 dispatch are covered by cluster_tap.
CLUSTER_TOUCHED_PEERS_O = $(top_builddir)/src/backend/cluster/cluster_touched_peers.o
test_cluster_touched_peers: test_cluster_touched_peers.c unit_test.h $(CLUSTER_VERSION_O) \
		$(CLUSTER_TOUCHED_PEERS_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) $(CLUSTER_TOUCHED_PEERS_O) \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-5.13 D15: test_cluster_clean_leave links cluster_clean_leave_policy.o (the
# pure clean-leave decision layer: phase-FSM transition validity, writable-only
# quiesce gate, version-coherent leave check, leave-intent marker validation).
# No PG-backend deps beyond the Assert hook; libpgport for the marker CRC32C.
# The runtime driver (shmem / voting-disk marker I/O / ProcSignal / GES-GCS
# drain / LMON orchestration) is covered by cluster_tap t/NNN (2-node).
CLUSTER_CLEAN_LEAVE_POLICY_O = $(top_builddir)/src/backend/cluster/cluster_clean_leave_policy.o
# PGRAC: execute the real remote-outcome mutation bodies without Assert guards.
# Author: SqlRush <sqlrush@gmail.com>
test_cluster_remote_xact_writer.inc: $(top_srcdir)/src/backend/cluster/cluster_remote_xact.c Makefile
	awk '/^#define CLUSTER_REMOTE_XACT_DIR_V2/ { print } \
	     /^typedef struct (RemoteXactTruncateContextV2|RemoteXactAccessV1)/ { emit=1; types++ } \
	     /^(remote_xact_ctl|remote_xact_cache_discard|remote_xact_access_begin|remote_xact_access_end|remote_xact_open_page|remote_xact_force_durable|remote_xact_mutation_from_transition|remote_xact_truncate_origin_callback|remote_xact_writer_permitted|remote_xact_origin_writer_permitted|cluster_remote_xact_online_writer_push|cluster_remote_xact_online_writer_pop|cluster_remote_xact_online_writer_depth|cluster_remote_xact_store_prepared_v2|cluster_remote_xact_store_prepared_v2_active|cluster_remote_xact_store_terminal_v2|cluster_remote_xact_store_terminal_v2_active|cluster_remote_xact_pending_matches_v2|cluster_remote_xact_pending_matches_v2_active|cluster_remote_xact_range_empty_v2|cluster_remote_xact_range_empty_v2_active|cluster_remote_xact_reset_range_v2|cluster_remote_xact_reset_range_v2_active|cluster_remote_xact_truncate_before_v2|cluster_remote_xact_truncate_before_v2_active|cluster_remote_commit_outcome_ex|cluster_remote_commit_outcome_ex_active|cluster_remote_commit_timestamp|cluster_remote_commit_timestamp_active|cluster_remote_xact_flush)\(/ { print prev; emit=1; count++ } \
	     emit { print } /^}/ { emit=0 } { prev=$$0 } \
	     END { if (count != 30 || types != 2) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_remote_xact_writer: test_cluster_remote_xact_writer.c test_cluster_remote_xact_writer.inc test_cluster_remote_xact_directory.inc unit_test.h \
		$(top_srcdir)/src/include/cluster/cluster_remote_xact.h
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_UNIT_PORT_LIBS) -o $@

test_cluster_remote_xact_directory.inc: $(top_srcdir)/src/backend/cluster/cluster_remote_xact.c Makefile
	awk '/^#define CLUSTER_REMOTE_XACT_DIR_V2/ { print } \
	     /^remote_xact_directory_ready\(/ { print prev; emit=1; count++ } \
	     emit { print } /^}/ { emit=0 } { prev=$$0 } \
	     END { if (count != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_remote_xact_directory: test_cluster_remote_xact_directory.c test_cluster_remote_xact_directory.inc unit_test.h
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_UNIT_PORT_LIBS) -o $@

test_cluster_postmaster_stop.inc: $(top_srcdir)/src/backend/postmaster/postmaster.c Makefile
	awk '/^\/\* NORMAL_STOP_POSTMASTER_BEGIN/ { emit=1; count++ } \
	     emit { print } /^\/\* NORMAL_STOP_POSTMASTER_END/ { emit=0; ended++ } \
	     END { if (count != 1 || ended != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_postmaster_terminate.inc: $(top_srcdir)/src/backend/postmaster/postmaster.c Makefile
	awk '/^TerminateChildren\(/ { print "static void"; emit=1; count++ } \
	     emit { print } /^}/ { emit=0 } END { if (count != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_postmaster_fsm.inc: $(top_srcdir)/src/backend/postmaster/postmaster.c Makefile
	awk '/^PostmasterStateMachine\(/ { print "static void"; emit=1; count++ } \
	     emit { print } /^}/ { emit=0 } END { if (count != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

# PGRAC: exercise the actual shutdown request before any postmaster mutation.
test_cluster_postmaster_request.inc: $(top_srcdir)/src/backend/postmaster/postmaster.c Makefile
	awk '/^process_pm_shutdown_request\(/ { print "static void"; emit=1; count++ } \
	     emit { print } /^}/ { emit=0 } END { if (count != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_postmaster_respawn.inc: $(top_srcdir)/src/backend/postmaster/postmaster.c Makefile
	awk '/^[ \t]*if \(cluster_enabled.*LmonPID == 0/ { emit=1; count++ } \
	     emit { print } /^[ \t]*SinvalBcastPID = StartSinvalBcast\(\);/ { emit=0; ended++ } \
	     END { if (count != 1 || ended != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_postmaster_reap.inc: $(top_srcdir)/src/backend/postmaster/postmaster.c Makefile
	awk '/^process_pm_child_exit\(/ { owner=1 } \
	     owner && /NormalStopPostmasterReap\(pid, exitstatus\);/ { print; hook++ } \
	     owner && /^[ \t]*if \(pid == CheckpointerPID\)/ { emit=1; count++ } \
	     owner && /^[ \t]*if \(pid == WalWriterPID\)/ { emit=0 } \
	     emit { print } /^}/ { owner=0 } \
	     END { if (count != 1 || hook != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_postmaster_stop: test_cluster_postmaster_stop.c test_cluster_postmaster_stop.inc test_cluster_postmaster_terminate.inc test_cluster_postmaster_fsm.inc test_cluster_postmaster_request.inc test_cluster_postmaster_respawn.inc test_cluster_postmaster_reap.inc unit_test.h \
		$(top_srcdir)/src/include/cluster/cluster_clean_leave.h
	$(CC) $(CFLAGS) $(CPPFLAGS) $< -o $@

test_cluster_checkpointer_stop.inc: $(top_srcdir)/src/backend/postmaster/checkpointer.c Makefile
	awk '/^WaitForRetainedBgWriter\(/ { print "static bool"; emit=1; waiter++ } \
	     /^HandleCheckpointerInterrupts\(/ { print "static void"; emit=1; count++ } \
	     emit { print } /^}/ { emit=0 } END { if (count != 1 || waiter != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

# PGRAC: execute the actual top-level error block and its two cluster hooks.
test_cluster_checkpoint_error_state.inc: $(top_srcdir)/src/backend/postmaster/checkpointer.c $(top_srcdir)/src/backend/cluster/cluster_cf_enqueue.c Makefile
	awk '/^typedef enum StartupSyncState/ || /^typedef struct CheckpointerShmemStruct/ || /^typedef struct CheckpointerRequest/ { emit=1; types++ } \
	     /^CheckpointerStartupSyncFinish\(/ { print "static void"; emit=1; functions++ } \
	     /^static CheckpointerShmemStruct \*CheckpointerShmem;/ || /^static uint64 startup_sync_active_request;/ || /^static bool ckpt_active/ { print } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (types != 3 || functions != 1 || emit) exit 1 }' $< > $@.tmp
	awk '/^cluster_cf_owner_eor_abort\(/ { print "void"; emit=1; functions++ } \
	     emit { print } /^}/ { emit=0 } END { if (functions != 1 || emit) exit 1 }' \
	     $(top_srcdir)/src/backend/cluster/cluster_cf_enqueue.c >> $@.tmp
	mv $@.tmp $@

test_cluster_checkpoint_error.inc: $(top_srcdir)/src/backend/postmaster/checkpointer.c Makefile
	awk '/^\tif \(sigsetjmp\(local_sigjmp_buf, 1\) != 0\)/ { print "static void\nCheckpointerErrorFixture(MemoryContext checkpointer_context)"; emit=1; blocks++; next } \
	     emit { print } emit && /^\t}/ { emit=0 } \
	     END { if (blocks != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_checkpoint_request.inc: $(top_srcdir)/src/backend/postmaster/checkpointer.c Makefile
	awk '/^RequestCheckpoint\(/ { print "void"; emit=1; functions++ } \
	     emit { print } /^}/ { emit=0 } END { if (functions != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_checkpoint_error: test_cluster_checkpoint_error.c test_cluster_checkpointer_stop.c test_cluster_checkpointer_stop.inc test_cluster_cf_observation.inc test_cluster_checkpoint_error_state.inc test_cluster_checkpoint_error.inc test_cluster_checkpoint_request.inc unit_test.h
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_UNIT_PORT_LIBS) $(LDFLAGS) -o $@

# PGRAC: execute the native adapter, not source-string assertions.
# Author: SqlRush <sqlrush@gmail.com>
test_cluster_checkpoint_native.inc: $(top_srcdir)/src/backend/access/transam/xlog.c Makefile
	awk '/^Cluster(CheckpointV3|StartupCheckpoint)(Prepare|Publish)\(/ { print "static void"; emit=1; count++ } \
	     /^ClusterCheckpointYieldForShutdown\(/ { print "static void"; emit=1 } \
	     /^ClusterStartupFileSync\(/ { print "static bool"; emit=1; count++ } \
	     emit { print } /^}/ { emit=0 } END { if (count != 5) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_startup_writer_native.inc: $(top_srcdir)/src/backend/access/transam/xlog.c Makefile
	awk '/^ClusterStartupConfigurationRequire\(/ || /^ClusterStartupWriterSelect\(/ || /^ClusterStartupCrashSeal\(/ { print "static void"; emit=1; count++ } \
	     /^ClusterCf(ConsumerWaitSlice|RetirementPending)\(/ { print "static bool"; emit=1 } \
	     /^ClusterStartupWriterBegin\(/ { print "static XLogRecPtr"; emit=1; count++ } \
	     /^cluster_wal_startup_clean_input_v1\(/ { print "ClusterControlRootResult"; emit=1; count++ } \
	     /^ClusterXLogNativeEmptyMultiXactInputMatches\(/ { print "static bool"; emit=1; count++ } \
	     /^ClusterXLogStartupNativeEmptyMultiXactInput\(/ { print "bool"; emit=1; count++ } \
	     emit { print } /^}/ { emit=0 } END { if (count != 7) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

# Join the actual CF timeout/retirement producer to the native caller boundary.
test_cluster_startup_cf_entry.inc: $(top_srcdir)/src/backend/access/transam/xlog.c Makefile
	awk '/^ClusterCf(ConsumerWaitSlice|RetirementPending)\(/ { print "static bool"; emit=1; consumers++ } \
	     /^ClusterStartupWriterMayWaitForCf\(/ { print "static bool"; emit=1; guards++ } \
	     /^ClusterStartupWriterAwaitCfRetirement\(/ { print "static void"; emit=1; waiters++ } \
	     /^ClusterStartupWriterBegin\(/ { print "static XLogRecPtr"; emit=1; begins++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (consumers != 2 || begins != 1 || guards != 1 || waiters != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_startup_cf_callsite.inc: $(top_srcdir)/src/backend/access/transam/xlog.c Makefile
	awk '/^StartupXLOG\(/ { owner=1 } \
	     owner && /FinishWalRecovery consumed the old stream/ { boundary=1 } \
	     boundary && /if \(cluster_shared_config\)/ { emit=1; boundary=0; calls++ } \
	     emit && /^\#endif/ { emit=0; complete++ } \
	     emit { print } /^}/ { owner=0 } \
	     END { if (calls != 1 || complete != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_startup_cf_entry: test_cluster_startup_cf_entry.c test_cluster_cf_enqueue.c \
		test_cluster_startup_cf_entry.inc test_cluster_startup_cf_callsite.inc \
		test_cluster_startup_interrupt_fixture.h test_cluster_startup_interrupt.inc unit_test.h \
		$(top_srcdir)/src/include/cluster/cluster_cf_enqueue.h \
		$(top_srcdir)/src/backend/cluster/cluster_cf_enqueue.c \
		$(top_srcdir)/src/backend/cluster/cluster_lock_owner.c \
		$(top_srcdir)/src/backend/cluster/cluster_control_request.c $(CLUSTER_LMD_WAIT_STATE_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_LMD_WAIT_STATE_O) $(CLUSTER_UNIT_PORT_LIBS) -o $@

.PHONY: clean-startup-cf-entry
clean distclean maintainer-clean: clean-startup-cf-entry
clean-startup-cf-entry:
	rm -f test_cluster_startup_cf_entry.inc test_cluster_startup_cf_callsite.inc \
		test_cluster_startup_cf_entry.inc.tmp test_cluster_startup_cf_callsite.inc.tmp

# PGRAC: execute the real earliest startup-directory mutation call site.
# Selecting initialization later than this boundary cannot close a killed
# initializer's side effects. Author: SqlRush <sqlrush@gmail.com>
test_cluster_startup_early_native.inc: $(top_srcdir)/src/backend/access/transam/xlog.c Makefile
	awk '/^StartupXLOG\(/ { owner=1 } \
	     owner && /^\#ifdef XLOG_REPLAY_DELAY/ { boundary=1 } \
	     boundary && /^\#endif/ { emit=1; boundary=0; count++; next } \
	     emit { print; if (/ValidateXLOGDirectoryStructure\(\);/) emit=0 } \
	     /^}/ { owner=0 } END { if (count != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

# Execute the control selection before native startup ownership is acquired.
test_cluster_startup_control_native.inc: $(top_srcdir)/src/backend/access/transam/xlog.c Makefile
	awk '/^StartupXLOG\(/ { owner=1 } \
	     owner && /CurrentResourceOwner = AuxProcessResourceOwner;/ { boundary=1; next } \
	     boundary && /^\#ifdef USE_PGRAC_CLUSTER/ { emit=1; boundary=0; count++ } \
	     emit && /Check that contents look valid/ { complete=1; exit } \
	     emit { if (have_line) print previous; previous=$$0; have_line=1 } \
	     END { if (count != 1 || !complete) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_startup_directory_native.inc: $(top_srcdir)/src/backend/access/transam/xlog.c Makefile
	awk '/^ValidateXLOGDirectoryStructure\(/ { print "static void"; emit=1; count++ } \
	     emit { print } /^}/ { emit=0 } END { if (count != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_startup_insert_native.inc: $(top_srcdir)/src/backend/access/transam/xlog.c Makefile
	awk '/^StartupXLOG\(/ { owner=1 } owner && /Insert = &XLogCtl->Insert;/ { emit=1; count++ } \
	     emit { print; if (/XLogCtl->LogwrtRqst.Flush = EndOfLog;/) emit=0 } /^}/ { owner=0 } \
	     END { if (count != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_startup_lsn_native.inc: $(top_srcdir)/src/backend/access/transam/xlog.c Makefile
	awk '/^XLogBytePosTo(End)?RecPtr\(/ { print "static XLogRecPtr"; emit=1; count++ } \
	     /^XLogRecPtrToBytePos\(/ { print "static uint64"; emit=1; count++ } \
	     emit { print } /^}/ { emit=0 } END { if (count != 3) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_startup_reserve_native.inc: $(top_srcdir)/src/backend/access/transam/xlog.c Makefile
	awk '/^ReserveXLogInsertLocation\(/ { print "static void"; emit=1; count++ } \
	     /^ClusterXLogStartupFlushCovers\(/ { print "bool"; emit=1; count++ } \
	     emit { print } /^}/ { emit=0 } END { if (count != 2) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_checkpoint_candidate.inc: $(top_srcdir)/src/backend/access/transam/xlog.c Makefile
	awk '/^CreateCheckPoint\(/ { owner=1 } owner && /Update the control file\./ { pending=1 } \
	     owner && pending && /LWLockAcquire\(ControlFileLock/ { emit=1; count++; pending=0 } \
	     emit { print; if (/LWLockRelease\(ControlFileLock/) emit=0 } /^}/ { owner=0 } \
	     END { if (count != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

# PGRAC: execute the early shutdown-control branch too, before WAL creation.
# Author: SqlRush <sqlrush@gmail.com>
test_cluster_checkpoint_shutdown_begin.inc: $(top_srcdir)/src/backend/access/transam/xlog.c Makefile
	awk '/^CreateCheckPoint\(/ { owner=1 } \
	     owner && /START_CRIT_SECTION\(\)/ && !seen { emit=1; seen=1; count++ } \
	     /Begin filling in the checkpoint WAL record/ { emit=0 } \
	     emit { print } /^}/ { owner=0 } \
	     END { if (count != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

# Execute the recovery-start control publication at its actual StartupXLOG site.
test_cluster_startup_recovery_control.inc: $(top_srcdir)/src/backend/access/transam/xlog.c Makefile
	awk '/^StartupXLOG\(/ { owner=1 } \
	     owner && /Update pg_control to show that we are recovering/ { comment=1; count++ } \
	     comment && /\*\// { comment=0; emit=1; next } \
	     emit && /^[ \t]*\/\*/ { emit=0; ended++ } \
	     emit { print } /^}/ { owner=0 } \
	     END { if (count != 1 || ended != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_cf_observation.inc: $(top_srcdir)/src/backend/cluster/cluster_cf_enqueue.c Makefile
	awk '/^cf_attempt_begin\(/ { print "static void"; emit=1; count++ } \
	     /^cluster_cf_attempt_sequence\(/ { print "uint64"; emit=1; count++ } \
	     /^cluster_cf_(last_attempt_since|attempt_wait_slice)\(/ { print "bool"; emit=1; count++ } \
	     emit { print } /^}/ { emit=0 } END { if (count != 4 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_checkpoint_native: test_cluster_checkpoint_native.c test_cluster_checkpoint_native.inc test_cluster_cf_observation.inc test_cluster_startup_writer_native.inc test_cluster_startup_early_native.inc test_cluster_startup_control_native.inc test_cluster_startup_directory_native.inc test_cluster_startup_recovery_control.inc test_cluster_startup_insert_native.inc test_cluster_startup_lsn_native.inc test_cluster_startup_reserve_native.inc test_cluster_checkpoint_candidate.inc test_cluster_checkpoint_shutdown_begin.inc unit_test.h
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_UNIT_PORT_LIBS) $(LDFLAGS) -o $@

# PGRAC: the same cleanup bodies used by return and ERROR unwind, without
# replacing their ordering or result propagation. Only release boundaries vary.
test_cluster_checkpoint_cleanup_types.inc: $(top_srcdir)/src/backend/cluster/cluster_control_root.c Makefile
	awk '/^typedef (enum CheckpointV2Purpose|struct (CheckpointV2Work|StartupCheckpointWork|StartupInstallWork)) / { emit=1; count++ } \
	     emit { print } /^} (CheckpointV2Purpose|CheckpointV2Work|StartupCheckpointWork|StartupInstallWork);/ { emit=0 } \
	     END { if (count != 4 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_checkpoint_cleanup.inc: $(top_srcdir)/src/backend/cluster/cluster_control_root.c Makefile
	awk '/^(release_cf|checkpoint_v2_cleanup|startup_checkpoint_cleanup|startup_install_cleanup)\(/ { print "static ClusterControlRootResult"; emit=1; count++ } \
	     /^checkpoint_cleanup_result_merge\(/ { print "static ClusterControlRootResult"; emit=1 } \
	     emit { print } /^}/ { emit=0 } END { if (count != 4 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_checkpoint_cleanup: test_cluster_checkpoint_cleanup.c test_cluster_checkpoint_cleanup_types.inc test_cluster_checkpoint_cleanup.inc unit_test.h
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(LDFLAGS) -o $@

# PGRAC: retain the production local budget type and accounting functions.
test_cluster_checkpoint_wait_budget.inc: $(top_srcdir)/src/backend/postmaster/checkpointer.c $(top_srcdir)/src/backend/cluster/cluster_clean_leave_policy.c Makefile
	awk '/^typedef struct ClusterCheckpointWaitBudget/ { emit=1; types++ } \
	     /^static ClusterCheckpointWaitBudget checkpoint_wait_budget/ { print } \
	     /^(cluster_checkpoint_wait_budget_(now|begin|charge|remaining_us|end)|CheckpointWaitBudgetFail)\(/ { print prev; emit=1; count++ } \
	     emit { print } /^}/ { emit=0 } { prev=$$0 } \
	     END { if (types != 1 || count != 6 || emit) exit 1 }' $< > $@.tmp
	awk '/^cluster_clean_leave_phase1_full_stop_plan_valid\(/ { print "bool"; emit=1; count++ } \
	     emit { print } /^}/ { emit=0 } END { if (count != 1 || emit) exit 1 }' \
	     $(top_srcdir)/src/backend/cluster/cluster_clean_leave_policy.c >> $@.tmp
	mv $@.tmp $@

test_cluster_checkpoint_wait_budget: test_cluster_checkpoint_wait_budget.c test_cluster_checkpoint_wait_budget.inc unit_test.h
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(LDFLAGS) -o $@

# PGRAC: actual checkpoint scan, pin/refusal consumer and IO-completion bodies.
# Sorting/native scheduler and I/O are fixture boundaries, not a second owner.
# Author: SqlRush <sqlrush@gmail.com>
test_cluster_checkpoint_buffers_types.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^typedef struct CkptTsStatus/ { emit=1; count++ } \
	     emit { print } /^} CkptTsStatus;/ { emit=0 } \
	     END { if (count != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_checkpoint_buffers.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^ts_ckpt_progress_comparator\(/ { print "static int"; emit=1; comparator++ } \
	     /^ClusterCheckpointBufferDrain\(/ { print "static int"; emit=1 } \
	     /^BufferSync\(/ { print "static void"; emit=1; scan++ } \
	     /^SyncOneBuffer\(/ { print "static int"; emit=1; one++ } \
	     /^TerminateBufferIO\(/ { print "static void"; emit=1; io++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (comparator != 1 || scan != 1 || one != 1 || io != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_checkpoint_buffers: test_cluster_checkpoint_buffers.c test_cluster_checkpoint_buffers.inc test_cluster_checkpoint_buffers_types.inc unit_test.h $(top_builddir)/src/backend/lib/binaryheap.o
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(top_builddir)/src/backend/lib/binaryheap.o $(CLUSTER_UNIT_PORT_LIBS) $(LDFLAGS) -o $@

test_cluster_native_wal_stop.inc: $(top_srcdir)/src/backend/access/transam/xlog.c Makefile
	awk '/^cluster_native_wal_shutdown_observe\(/ { print "bool"; emit=1; count++ } \
	     emit { print } /^}/ { emit=0 } END { if (count != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_native_postmaster_time.inc: $(top_srcdir)/src/backend/postmaster/postmaster.c Makefile
	awk '/^\tInitPostmasterDeathWatchHandle\(\);/ { print "static void actual_early_start(void) {"; early=1; ne++ } \
	     early { print; if (/^\tcluster_run_startup_sequence\(\);/) end_early=1; else if (end_early && /^#endif/) { print "}"; early=0 } ; next } \
	     /Remember postmaster startup time/ { late_comment=1; nl++; next } \
	     late_comment && /\*\// { late_comment=0; late=1; print "static void actual_late_start(void) {"; next } \
	     late && /AddToDataDirLockFile\(LOCK_FILE_LINE_PM_STATUS/ { print "}"; late=0; complete++ } \
	     late { print } END { if (ne != 1 || nl != 1 || complete != 1 || early || late) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_native_wal_stop: test_cluster_native_wal_stop.c test_cluster_native_wal_stop.inc test_cluster_native_postmaster_time.inc unit_test.h \
		$(top_srcdir)/src/include/access/xlog.h
	$(CC) $(CFLAGS) $(CPPFLAGS) $< -o $@

test_cluster_checkpointer_stop: test_cluster_checkpointer_stop.c test_cluster_checkpointer_stop.inc test_cluster_cf_observation.inc unit_test.h \
		$(top_srcdir)/src/include/cluster/cluster_clean_leave.h
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_UNIT_PORT_LIBS) $(LDFLAGS) -o $@

test_cluster_normal_stop_cleaner.inc: $(top_srcdir)/src/backend/cluster/cluster_undo_cleaner.c Makefile
	awk '/^undo_cleaner_normal_stop_exit\(/ { print "static void"; emit=1 } \
	     /^undo_cleaner_normal_stop_park\(/ { print "static bool"; emit=1 } \
	     /^UndoCleanerMain\(/ { print "void"; emit=1; count++ } \
	     emit { print } /^}/ { emit=0 } END { if (count != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_normal_stop_sinval.inc: $(top_srcdir)/src/backend/cluster/cluster_sinval_bcast.c Makefile
	awk '/^SinvalBcastNormalStopPoll\(/ { print "static ClusterNormalStopPollResult"; emit=1 } \
	     /^SinvalBcastNormalStopCanExit\(/ { print "static bool"; emit=1 } \
	     /^SinvalBcastBeforeShmemExit\(/ { print "static void"; emit=1 } \
	     /^SinvalBcastMain\(/ { print "void"; emit=1; count++ } \
	     emit { print } /^}/ { emit=0 } END { if (count != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_normal_stop_lms.inc: $(top_srcdir)/src/backend/cluster/cluster_lms.c Makefile
	awk '/^static bool lms_normal_stop_exit_verified;/ { print } \
	     /^cluster_lms_normal_stop_idle\(/ { print "ClusterNormalStopPollResult"; emit=1 } \
	     /^lms_normal_stop_exit_callback\(/ || /^lms_normal_stop_before_exit\(/ { print "static void"; emit=1 } \
	     /^LmsMain\(/ || /^LmsWorkerMain\(/ { print "void"; emit=1; count++ } \
	     emit { print } /^}/ { emit=0 } END { if (count != 2) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_normal_stop: test_cluster_normal_stop.c test_cluster_qvotec_observation.inc test_cluster_stop_membership_observation.inc test_cluster_stop_activation_product.o test_cluster_normal_stop_cleaner.inc test_cluster_normal_stop_sinval.inc test_cluster_normal_stop_lms.inc unit_test.h \
		$(top_srcdir)/src/backend/cluster/cluster_service_observe.c cluster_unit_service_stubs.o \
		$(top_srcdir)/src/backend/cluster/cluster_clean_leave.c \
		$(top_srcdir)/src/backend/cluster/cluster_control_root_private.h \
		$(top_srcdir)/src/backend/cluster/cluster_lms_data_plane.c \
		$(top_srcdir)/src/include/cluster/cluster_clean_leave.h $(CLUSTER_CLEAN_LEAVE_POLICY_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections $< \
		$(CLUSTER_CLEAN_LEAVE_POLICY_O) test_cluster_stop_activation_product.o \
		cluster_unit_service_stubs.o \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) \
		$(CLUSTER_UNDO_TEST_GC_SECTIONS) -o $@

test_cluster_clean_leave: test_cluster_clean_leave.c unit_test.h $(CLUSTER_VERSION_O) \
		$(CLUSTER_CLEAN_LEAVE_POLICY_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-DCLEAN_LEAVE_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_clean_leave.c"' \
		-DCHECKPOINTER_SOURCE_PATH='"$(top_srcdir)/src/backend/postmaster/checkpointer.c"' \
		-DPOSTMASTER_SOURCE_PATH='"$(top_srcdir)/src/backend/postmaster/postmaster.c"' \
		-DAUXPROCESS_SOURCE_PATH='"$(top_srcdir)/src/backend/postmaster/auxprocess.c"' \
		-DPGSTAT_SOURCE_PATH='"$(top_srcdir)/src/backend/utils/activity/pgstat.c"' \
		$< \
		$(CLUSTER_VERSION_O) $(CLUSTER_CLEAN_LEAVE_POLICY_O) \
		$(top_builddir)/src/port/libpgport.a -o $@

# spec-5.18 D18: test_cluster_node_remove links cluster_node_remove_policy.o (the
# pure permanent-removal decision layer: phase-FSM transition validity, precheck
# behaviour matrix, INV-LF2 ordering gate, fence-arm-timeout classify, version-
# coherent contest classify, INV-LF7 crash-recovery matrix, three-phase removal-
# marker validate/authority/carry-forward, IC payload integrity).  No PG-backend
# deps beyond the Assert hook; libpgport for the marker/payload CRC32C.  The
# runtime driver (shmem / voting-disk marker I/O / fence-arm / shrink commit / IC /
# LMON / GRD-PCM cleanup) is covered by cluster_tap t/NNN (2-node).
test_cluster_mrp_stop: test_cluster_mrp_stop.c unit_test.h \
		$(top_srcdir)/src/backend/cluster/cluster_mrp.c \
		$(top_srcdir)/src/include/cluster/cluster_clean_leave.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections $< \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) $(CLUSTER_UNDO_TEST_GC_SECTIONS) -o $@

test_cluster_backup_stop: test_cluster_backup_stop.c unit_test.h test_cluster_normal_cold_scn.inc \
		$(top_srcdir)/src/backend/cluster/cluster_backup.c \
		$(top_srcdir)/src/include/cluster/cluster_clean_leave.h $(CLUSTER_BACKUP_MANIFEST_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections $< \
		$(CLUSTER_BACKUP_MANIFEST_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) $(CLUSTER_UNDO_TEST_GC_SECTIONS) -o $@

test_cluster_recovery_stop: test_cluster_recovery_stop.c unit_test.h \
		$(top_srcdir)/src/backend/cluster/cluster_recovery_plan.c \
		$(top_srcdir)/src/backend/cluster/cluster_thread_recovery_orchestrator.c \
		$(top_srcdir)/src/include/cluster/cluster_clean_leave.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections $< \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) $(CLUSTER_UNDO_TEST_GC_SECTIONS) -o $@

CLUSTER_NODE_REMOVE_POLICY_O = $(top_builddir)/src/backend/cluster/cluster_node_remove_policy.o
test_cluster_node_remove_stop: test_cluster_node_remove_stop.c unit_test.h \
		$(top_srcdir)/src/backend/cluster/cluster_node_remove.c \
		$(top_srcdir)/src/include/cluster/cluster_clean_leave.h $(CLUSTER_NODE_REMOVE_POLICY_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections $< \
		$(CLUSTER_NODE_REMOVE_POLICY_O) $(CLUSTER_UNIT_PORT_LIBS) \
		$(CLUSTER_UNDO_TEST_GC_SECTIONS) -o $@

test_cluster_node_remove: test_cluster_node_remove.c unit_test.h $(CLUSTER_VERSION_O) \
		$(CLUSTER_NODE_REMOVE_POLICY_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) $(CLUSTER_NODE_REMOVE_POLICY_O) \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-5.15A §2.4: exact 96-byte replacement episode local mirror and
# dependency-free structural/identity/generation validation.
test_cluster_epoch_ballot_codec: test_cluster_epoch_ballot_codec.c unit_test.h \
		$(CLUSTER_EPOCH_BALLOT_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_EPOCH_BALLOT_O) \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

test_cluster_replacement_episode: test_cluster_replacement_episode.c unit_test.h \
		$(CLUSTER_REPLACEMENT_EPISODE_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_REPLACEMENT_EPISODE_O) -o $@

# spec-5.15A §2.1: pure exact-64-byte RPLM LE/CRC and reserved1 slice codec.
test_cluster_replacement_request: test_cluster_replacement_request.c unit_test.h \
		$(CLUSTER_REPLACEMENT_REQUEST_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_REPLACEMENT_REQUEST_O) \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-5.15A §2.3: dependency-free opcode-18 exact 72-byte LE codec.
test_cluster_replacement_wire: test_cluster_replacement_wire.c unit_test.h \
		$(CLUSTER_REPLACEMENT_WIRE_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_REPLACEMENT_WIRE_O) -o $@

# spec-8.4A §2.1A: pure exact-512-byte PGRD V1 codec and checked
# root-namespace/file-id arithmetic.  CRC32C comes from libpgport.
test_cluster_undo_root_descriptor: test_cluster_undo_root_descriptor.c unit_test.h \
		$(CLUSTER_UNDO_ROOT_DESCRIPTOR_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_UNDO_ROOT_DESCRIPTOR_O) \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# RF-ROOT P9 verification (cold-formation cold-formation ruling): pure
# 512-byte formation-commit-marker codec (encode/decode + wire CRC over
# header + compact incarnation table + 48/128 capacity clamp + corrupt
# n_admitted out-of-bounds guard).  CRC32C comes from libpgport; the
# codec has no PG-backend dependencies.
CLUSTER_FORMATION_MARKER_O = $(top_builddir)/src/backend/cluster/cluster_formation_marker.o
test_cluster_formation_marker: test_cluster_formation_marker.c unit_test.h \
		$(CLUSTER_FORMATION_MARKER_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_FORMATION_MARKER_O) \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

test_cluster_formation_restart.inc: $(top_srcdir)/src/backend/cluster/cluster_qvotec.c Makefile
	awk '/^qvotec_formation_(disk_snapshot|prior_fence_valid)\(/ { emit=1; count++; print "static bool" } \
	     emit { print } emit && /^}/ { emit=0 } \
	     END { if (count != 2 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_formation_restart: test_cluster_formation_restart.c unit_test.h \
		test_cluster_formation_restart.inc $(CLUSTER_FORMATION_MARKER_O) $(CLUSTER_VOTING_DISK_IO_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_FORMATION_MARKER_O) $(CLUSTER_VOTING_DISK_IO_O) \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# RF-PAGE PGDEL-01: PageVersion semantic type (valid/exact-equality),
# §3.2 expected-before -> result-version admission decision with the §3.3
# shape-1 trusted skip, and the §4.1 closed page/record classifier
# (unknown/ambiguous default UNKNOWN/BLOCKED; rmgr known-set registry
# compiled empty — PGDEL-02 owns the census).  Pure in-memory layer: no
# backend deps beyond the Assert hook.
XLOG_PAGE_EDGE_ENCODER_O = xloginsert_page_edge_encoder.o
xloginsert_page_edge_encoder.o: \
		$(top_srcdir)/src/backend/access/transam/xloginsert.c
	$(CC) $(CFLAGS) $(CPPFLAGS) -DPGRAC_XLOG_PAGE_EDGE_ENCODER_ONLY \
		-c $< -o $@

test_cluster_page_edge: test_cluster_page_edge.c unit_test.h \
		$(XLOG_PAGE_EDGE_ENCODER_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(XLOG_PAGE_EDGE_ENCODER_O) \
		$(top_builddir)/src/port/libpgport.a -o $@

test_cluster_page_edge_reader: test_cluster_page_edge_reader.c unit_test.h \
		xlogreader_fs.o $(XLOG_PAGE_EDGE_ENCODER_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< xlogreader_fs.o \
		$(XLOG_PAGE_EDGE_ENCODER_O) $(top_builddir)/src/common/libpgcommon.a \
		$(CLUSTER_UNIT_PORT_LIBS) $(LDFLAGS) \
		-lssl -lcrypto $(filter -llz4 -lzstd,$(LIBS)) -o $@

CLUSTER_RF_ROUTE_O = $(top_builddir)/src/backend/cluster/cluster_rf_route.o

$(CLUSTER_RF_ROUTE_O): $(top_srcdir)/src/backend/cluster/cluster_rf_route.c \
		$(top_srcdir)/src/include/cluster/cluster_rf_route.h \
		$(top_srcdir)/src/include/cluster/cluster_rf_route_manifest.def
	$(MAKE) -C $(top_builddir)/src/backend/cluster cluster_rf_route.o

test_cluster_rf_route: test_cluster_rf_route.c unit_test.h \
		$(CLUSTER_RF_ROUTE_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_RF_ROUTE_O) \
		$(top_builddir)/src/common/libpgcommon.a \
		$(CLUSTER_UNIT_PORT_LIBS) $(LDFLAGS) \
		-lssl -lcrypto -o $@

CLUSTER_PAGE_DETACHED_O = \
		test_cluster_unit_gc_cluster_page_detached.o

CLUSTER_PAGE_INSTALL_O = cluster_page_install_test.o

test_cluster_page_detached: test_cluster_page_detached.c unit_test.h \
		$(CLUSTER_PAGE_DETACHED_O) $(CLUSTER_RF_ROUTE_O) \
		$(CLUSTER_BLOCK_APPLY_O) test_cluster_space_bufpage_product.o
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_PAGE_DETACHED_O) \
		$(CLUSTER_RF_ROUTE_O) $(CLUSTER_BLOCK_APPLY_O) \
		test_cluster_space_bufpage_product.o \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) $(R4_RUNTIME_VIS_TEST_DEAD_STRIP) -o $@

CLUSTER_PAGE_REPLAY_BATCH_O = cluster_page_replay_batch_test.o

CLUSTER_PAGE_GUARD_O = cluster_page_guard_test.o

$(CLUSTER_PAGE_GUARD_O): \
		$(top_srcdir)/src/backend/cluster/cluster_page_guard.c \
		$(top_srcdir)/src/include/cluster/cluster_page_guard.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -DUSE_CLUSTER_UNIT -c $< -o $@

test_cluster_page_guard: test_cluster_page_guard.c unit_test.h \
		$(CLUSTER_PAGE_GUARD_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_PAGE_GUARD_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

CLUSTER_PAGE_AUTHORITY_O = cluster_page_authority_test.o

$(CLUSTER_PAGE_AUTHORITY_O): \
		$(top_srcdir)/src/backend/cluster/cluster_page_authority.c \
		$(top_srcdir)/src/include/cluster/cluster_page_authority.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -DUSE_CLUSTER_UNIT -c $< -o $@

test_cluster_page_authority: test_cluster_page_authority.c unit_test.h \
		$(CLUSTER_PAGE_AUTHORITY_O) $(CLUSTER_PAGE_GUARD_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) -DUSE_CLUSTER_UNIT $< $(CLUSTER_PAGE_AUTHORITY_O) \
		$(CLUSTER_PAGE_GUARD_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

CLUSTER_THREAD_RECOVERY_AUTHORITY_O = \
		cluster_thread_recovery_authority_test.o \
		cluster_thread_recovery_finalize_test.o

cluster_thread_recovery_authority_test.o: \
		$(top_srcdir)/src/backend/cluster/cluster_thread_recovery_authority.c \
		$(top_srcdir)/src/include/cluster/cluster_thread_recovery_authority.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -DUSE_CLUSTER_UNIT -c $< -o $@

cluster_thread_recovery_finalize_test.o: \
		$(top_srcdir)/src/backend/cluster/cluster_thread_recovery_finalize.c \
		$(top_srcdir)/src/include/cluster/cluster_thread_recovery_authority.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -DUSE_CLUSTER_UNIT -c $< -o $@

test_cluster_thread_recovery_authority: \
		test_cluster_thread_recovery_authority.c unit_test.h \
		$(CLUSTER_THREAD_RECOVERY_AUTHORITY_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) -DUSE_CLUSTER_UNIT $< \
		$(CLUSTER_THREAD_RECOVERY_AUTHORITY_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

CLUSTER_THREAD_RECOVERY_FABRIC_PLAN_O = \
		cluster_thread_recovery_fabric_plan_test.o

$(CLUSTER_THREAD_RECOVERY_FABRIC_PLAN_O): \
		$(top_srcdir)/src/backend/cluster/cluster_thread_recovery_fabric_plan.c \
		$(top_srcdir)/src/include/cluster/cluster_page_stable_base.h \
		$(top_srcdir)/src/include/cluster/cluster_thread_recovery_fabric.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -DUSE_CLUSTER_UNIT -c $< -o $@

test_cluster_thread_recovery_fabric_plan: \
		test_cluster_thread_recovery_fabric_plan.c unit_test.h \
		$(CLUSTER_THREAD_RECOVERY_FABRIC_PLAN_O) test_cluster_page_data_stable.o $(CLUSTER_WAL_CLAIM_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) -DUSE_CLUSTER_UNIT $< \
		$(CLUSTER_THREAD_RECOVERY_FABRIC_PLAN_O) \
		test_cluster_page_data_stable.o $(CLUSTER_WAL_CLAIM_O) \
		$(top_builddir)/src/common/libpgcommon.a \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(CLUSTER_UNIT_PORT_LIBS) $(LDFLAGS) -lcrypto -o $@

CLUSTER_THREAD_RECOVERY_FABRIC_APPLY_O = \
		cluster_thread_recovery_fabric_apply_test.o

$(CLUSTER_THREAD_RECOVERY_FABRIC_APPLY_O): \
		$(top_srcdir)/src/backend/cluster/cluster_thread_recovery_fabric_apply.c \
		$(top_srcdir)/src/include/cluster/cluster_thread_recovery_fabric.h \
		$(top_srcdir)/src/include/cluster/cluster_side_online_owner.h \
		$(top_srcdir)/src/include/cluster/cluster_space_recovery.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -DUSE_CLUSTER_UNIT -c $< -o $@

test_cluster_thread_recovery_fabric_apply: \
		test_cluster_thread_recovery_fabric_apply.c unit_test.h \
		$(CLUSTER_THREAD_RECOVERY_FABRIC_APPLY_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) -DUSE_CLUSTER_UNIT $< \
		$(CLUSTER_THREAD_RECOVERY_FABRIC_APPLY_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

CLUSTER_THREAD_RECOVERY_FABRIC_SCAN_O = \
		cluster_thread_recovery_fabric_scan_test.o

$(CLUSTER_THREAD_RECOVERY_FABRIC_SCAN_O): \
		$(top_srcdir)/src/backend/cluster/cluster_thread_recovery_fabric_scan.c \
		$(top_srcdir)/src/include/cluster/cluster_thread_recovery_fabric.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -DUSE_CLUSTER_UNIT -c $< -o $@

test_cluster_thread_recovery_fabric_scan: \
		test_cluster_thread_recovery_fabric_scan.c unit_test.h \
		$(CLUSTER_THREAD_RECOVERY_FABRIC_SCAN_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) -DUSE_CLUSTER_UNIT $< \
		$(CLUSTER_THREAD_RECOVERY_FABRIC_SCAN_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

CLUSTER_THREAD_RECOVERY_FABRIC_EXECUTE_O = \
		cluster_thread_recovery_fabric_execute_test.o

$(CLUSTER_THREAD_RECOVERY_FABRIC_EXECUTE_O): \
		$(top_srcdir)/src/backend/cluster/cluster_thread_recovery_fabric_execute.c \
		$(top_srcdir)/src/include/cluster/cluster_thread_recovery_fabric.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -DUSE_CLUSTER_UNIT -c $< -o $@

test_cluster_thread_recovery_fabric_execute: \
		test_cluster_thread_recovery_fabric_execute.c unit_test.h \
		$(CLUSTER_THREAD_RECOVERY_FABRIC_EXECUTE_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) -DUSE_CLUSTER_UNIT $< \
		$(CLUSTER_THREAD_RECOVERY_FABRIC_EXECUTE_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

test_cluster_pi_contribution_stream: test_cluster_pi_contribution_stream.c unit_test.h \
		$(top_srcdir)/src/backend/cluster/cluster_pi_contribution_stream.c \
		$(top_srcdir)/src/include/cluster/cluster_pi_contribution_stream.h \
		$(CLUSTER_WAL_CLAIM_O) $(CLUSTER_UNIT_CRYPTOHASH_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) -DUSE_CLUSTER_UNIT $< $(CLUSTER_WAL_CLAIM_O) $(CLUSTER_UNIT_CRYPTOHASH_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) \
		$(LDFLAGS) -lssl -lcrypto -o $@

CLUSTER_PAGE_ONLINE_PLAN_O = cluster_page_online_plan_test.o libcluster_page_checksum.a

# Some component fixtures provide pg_checksum_page from its exported implementation.
# Let the linker select the native checksum leaf only when still unresolved.
libcluster_page_checksum.a: $(top_srcdir)/src/backend/storage/page/checksum.c
	$(CC) $(CFLAGS) $(CPPFLAGS) -c $< -o cluster_page_checksum_test.o
	$(AR) $(AROPT) $@ cluster_page_checksum_test.o

cluster_page_online_plan_test.o: \
		$(top_srcdir)/src/backend/cluster/cluster_page_online_plan.c \
		$(top_srcdir)/src/include/cluster/cluster_page_online_plan.h \
		$(top_srcdir)/src/include/cluster/cluster_page_wal.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -DUSE_CLUSTER_UNIT -c $< -o $@

test_cluster_page_online_plan: test_cluster_page_online_plan.c unit_test.h \
		$(CLUSTER_PAGE_ONLINE_PLAN_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) -DUSE_CLUSTER_UNIT $< \
		$(CLUSTER_PAGE_ONLINE_PLAN_O) \
		$(top_builddir)/src/common/libpgcommon.a \
		$(CLUSTER_UNIT_PORT_LIBS) $(LDFLAGS) \
		-lssl -lcrypto -o $@

# Full-image coverage consumes the real sealed plan, retaining its original
# detached-redo component boundary rather than substituting ancestry results.
TESTS += test_cluster_page_image_coverage
all: test_cluster_page_image_coverage
test_cluster_page_online_plan_fixture.inc: test_cluster_page_online_plan.c Makefile
	awk '/^UT_TEST\(/ { stop=1 } !stop { print; lines++ } \
	     END { if (!stop || lines < 100) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
test_cluster_page_image_coverage: test_cluster_page_image_coverage.c unit_test.h \
		test_cluster_page_online_plan_fixture.inc $(CLUSTER_PAGE_ONLINE_PLAN_O) \
		$(top_srcdir)/src/include/cluster/cluster_page_wal.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -DUSE_CLUSTER_UNIT $< \
		$(CLUSTER_PAGE_ONLINE_PLAN_O) $(top_builddir)/src/common/libpgcommon.a \
		$(CLUSTER_UNIT_PORT_LIBS) $(LDFLAGS) -lssl -lcrypto -o $@
clean distclean maintainer-clean: clean-page-image-coverage
.PHONY: clean-page-image-coverage
clean-page-image-coverage:
	rm -f libcluster_page_checksum.a cluster_page_checksum_test.o test_cluster_page_image_coverage test_cluster_page_online_plan_fixture.inc \
		test_cluster_page_online_plan_fixture.inc.tmp

test_cluster_page_dependency_base.o: $(top_srcdir)/src/backend/cluster/cluster_page_stable_base.c
	$(CC) $(CFLAGS) $(CPPFLAGS) -DUSE_CLUSTER_UNIT -ffunction-sections -fdata-sections -c $< -o $@

test_thread_window_product.o: $(top_srcdir)/src/backend/cluster/cluster_thread_recovery_orchestrator.c
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections -c $< -o $@

test_cluster_page_dependency: test_cluster_page_dependency.c unit_test.h \
		$(top_srcdir)/src/include/cluster/cluster_page_image_compare.h \
		$(CLUSTER_THREAD_RECOVERY_FABRIC_EXECUTE_O) test_thread_window_env.o \
		test_thread_window_product.o \
		$(top_srcdir)/src/include/storage/bufpage.h \
		$(CLUSTER_THREAD_RECOVERY_FABRIC_SCAN_O) $(CLUSTER_THREAD_RECOVERY_FABRIC_PLAN_O) \
		$(CLUSTER_PAGE_ONLINE_PLAN_O) $(CLUSTER_PAGE_DETACHED_O) $(CLUSTER_RF_ROUTE_O) \
		$(CLUSTER_BLOCK_APPLY_O) test_cluster_space_bufpage_product.o \
		test_cluster_page_dependency_base.o xlogreader_fs.o $(XLOG_PAGE_EDGE_ENCODER_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_PAGE_ONLINE_PLAN_O) \
		$(CLUSTER_THREAD_RECOVERY_FABRIC_EXECUTE_O) test_thread_window_env.o \
		test_thread_window_product.o \
		$(CLUSTER_THREAD_RECOVERY_FABRIC_SCAN_O) $(CLUSTER_THREAD_RECOVERY_FABRIC_PLAN_O) \
		$(CLUSTER_PAGE_DETACHED_O) $(CLUSTER_RF_ROUTE_O) $(CLUSTER_BLOCK_APPLY_O) \
		test_cluster_space_bufpage_product.o test_cluster_page_dependency_base.o xlogreader_fs.o \
		$(XLOG_PAGE_EDGE_ENCODER_O) $(CLUSTER_WAL_CLAIM_O) \
		$(top_builddir)/src/common/libpgcommon.a $(CLUSTER_UNIT_PORT_LIBS) \
		$(LDFLAGS) $(R4_RUNTIME_VIS_TEST_DEAD_STRIP) -lssl -lcrypto $(filter -llz4 -lzstd,$(LIBS)) -o $@

$(CLUSTER_PAGE_REPLAY_BATCH_O): \
		$(top_srcdir)/src/backend/cluster/cluster_page_replay_batch.c \
		$(top_srcdir)/src/include/cluster/cluster_page_stable_base.h \
		$(top_srcdir)/src/include/cluster/cluster_page_replay_batch.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -DUSE_CLUSTER_UNIT -c $< -o $@

test_cluster_page_replay_batch: test_cluster_page_replay_batch.c unit_test.h \
		$(CLUSTER_PAGE_REPLAY_BATCH_O) $(CLUSTER_PAGE_INSTALL_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_PAGE_REPLAY_BATCH_O) \
		$(CLUSTER_PAGE_INSTALL_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

$(CLUSTER_PAGE_INSTALL_O): \
		$(top_srcdir)/src/backend/cluster/cluster_page_install.c \
		$(top_srcdir)/src/include/cluster/cluster_page_install.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -DUSE_CLUSTER_UNIT -c $< -o $@

test_cluster_page_install_smgr_types.inc: $(top_srcdir)/src/backend/cluster/cluster_page_install.c Makefile
	awk '/^(struct RfPageSmgrPreopenV1|typedef struct RfPageSmgrAuthorityContextV1) / { emit=1; found++ } \
	     emit { print } /^};|^} RfPageSmgrAuthorityContextV1;/ { emit=0 } \
	     END { if (found != 2) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_page_install_smgr_owner.inc: $(top_srcdir)/src/backend/cluster/cluster_page_install.c Makefile
	awk '/^page_smgr_authority_[a-z_]+\(/ { print "static bool"; emit=1 } \
	     /^rf_page_storage_install_smgr_preopened_v1\(/ { print "RfPageProofDetailV1"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } END { if (found != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_page_install: test_cluster_page_install.c unit_test.h \
		test_cluster_page_install_smgr_types.inc test_cluster_page_install_smgr_owner.inc \
		$(CLUSTER_PAGE_INSTALL_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_PAGE_INSTALL_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

CLUSTER_PAGE_PRODUCER_O = cluster_page_producer_test.o

# PGRAC: native heap redo differential; only buffer/VM I/O is a fixture.
test_cluster_heap_small_native.inc: $(top_srcdir)/src/backend/access/heap/heapam.c Makefile
	awk '/^fix_infomask_from_infobits\(/ { print "static void"; emit=1; found++ } \
	     /^heap_xlog_(confirm|lock|lock_updated|inplace|insert|multi_insert|delete|update|visible)\(/ { print "static void"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } END { if (found != 10) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

cluster_unit_port_stubs.o: test_cluster_heap_small_scn.inc

test_cluster_heap_small_scn.inc: $(top_srcdir)/src/backend/cluster/cluster_scn.c Makefile
	awk '/^scn_time_cmp\(/ { print "int"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } END { if (found != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_heap_maintenance_native.inc: $(top_srcdir)/src/backend/access/heap/heapam.c Makefile
	awk '/^heap_execute_freeze_tuple\(/ { print "static void"; emit=1; found++ } \
	     /^heap_xlog_(prune|vacuum|freeze_page)\(/ { print "static void"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } END { if (found != 4) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_block_apply_heap_product.o: $(top_srcdir)/src/backend/cluster/cluster_block_apply_heap.c
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections -c $< -o $@

test_cluster_heap_redo_uba_product.o: $(top_srcdir)/src/backend/cluster/cluster_uba.c
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections -c $< -o $@

test_cluster_heap_small_redo: test_cluster_heap_small_redo.c unit_test.h \
		test_cluster_heap_small_native.inc test_cluster_heap_small_scn.inc \
		test_cluster_heap_maintenance_native.inc test_cluster_heap_prune_helpers.inc \
		test_cluster_block_apply_heap_product.o test_cluster_space_bufpage_product.o \
		test_cluster_ctrc_itl_roles_product.o test_cluster_heap_redo_uba_product.o \
		test_cluster_ctrc_transam_product.o $(CLUSTER_BLOCK_APPLY_O) $(CLUSTER_UNIT_PORT_LIBS) \
		$(CLUSTER_PAGE_ONLINE_PLAN_O) $(CLUSTER_PAGE_DETACHED_O) $(CLUSTER_RF_ROUTE_O) \
		test_cluster_page_dependency_base.o xlogreader_fs.o $(CLUSTER_WAL_CLAIM_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< test_cluster_block_apply_heap_product.o \
		test_cluster_space_bufpage_product.o test_cluster_ctrc_itl_roles_product.o \
		test_cluster_heap_redo_uba_product.o test_cluster_ctrc_transam_product.o \
		$(CLUSTER_BLOCK_APPLY_O) $(CLUSTER_PAGE_ONLINE_PLAN_O) $(CLUSTER_PAGE_DETACHED_O) \
		$(CLUSTER_RF_ROUTE_O) test_cluster_page_dependency_base.o xlogreader_fs.o $(CLUSTER_WAL_CLAIM_O) \
		$(top_builddir)/src/common/libpgcommon.a $(CLUSTER_UNIT_PORT_LIBS) \
		$(LDFLAGS) $(R4_RUNTIME_VIS_TEST_DEAD_STRIP) -lssl -lcrypto $(filter -llz4 -lzstd,$(LIBS)) -o $@

# PGRAC: native btree redo and page initializer for byte comparisons.
test_cluster_btree_pageinit.inc: $(top_srcdir)/src/backend/access/nbtree/nbtpage.c Makefile
	awk '/^_bt_pageinit\(/ { print "void"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } END { if (found != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_btree_redo_native.inc: $(top_srcdir)/src/backend/access/nbtree/nbtxlog.c Makefile
	awk '/^(_bt_restore_page|_bt_restore_meta|_bt_clear_incomplete_split|btree_xlog_insert|btree_xlog_newroot|btree_xlog_split|btree_xlog_mark_page_halfdead|btree_xlog_unlink_page|btree_xlog_updates|btree_xlog_vacuum|btree_xlog_delete|btree_xlog_dedup)\(/ { print "static void"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } END { if (found != 12) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_btree_copytuple.inc: $(top_srcdir)/src/backend/access/common/indextuple.c Makefile
	awk '/^CopyIndexTuple\(/ { print "IndexTuple"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } END { if (found != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_btree_posting.inc: $(top_srcdir)/src/backend/access/nbtree/nbtdedup.c Makefile
	awk '/^(_bt_swap_posting|_bt_form_posting)\(/ { print "IndexTuple"; emit=1; found++ } \
	     /^(_bt_dedup_start_pending|_bt_update_posting)\(/ { print "void"; emit=1; found++ } \
	     /^_bt_dedup_save_htid\(/ { print "bool"; emit=1; found++ } \
	     /^_bt_dedup_finish_pending\(/ { print "Size"; emit=1; found++ } \
	     /^_bt_posting_valid\(/ { print "static bool"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } END { if (found != 7) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_btree_redo: test_cluster_btree_redo.c unit_test.h test_cluster_btree_pageinit.inc \
		test_cluster_btree_copytuple.inc test_cluster_btree_posting.inc test_cluster_inplace_itemptr_product.o \
		test_cluster_btree_redo_native.inc test_cluster_space_bufpage_product.o \
		$(CLUSTER_BLOCK_APPLY_O) $(CLUSTER_UNIT_PORT_LIBS)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< test_cluster_space_bufpage_product.o \
		test_cluster_inplace_itemptr_product.o \
		$(CLUSTER_BLOCK_APPLY_O) $(CLUSTER_UNIT_PORT_LIBS) $(R4_RUNTIME_VIS_TEST_DEAD_STRIP) -o $@

# PGRAC: actual shared/nonshared relation WAL-elision decisions.
test_cluster_btree_structure_version test_cluster_btree_leaf_version \
test_cluster_btree_build_version test_cluster_heap_insert_version \
test_cluster_sequence_version: $(top_srcdir)/src/include/utils/rel.h

test_cluster_relation_wal_types.inc: $(top_srcdir)/src/backend/catalog/storage.c Makefile
	awk '/^typedef struct PendingRelSync/ { emit=1 } emit { print } \
	     /^} PendingRelSync;/ { emit=0; found++ } END { if (found != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_relation_wal_native.inc: $(top_srcdir)/src/backend/catalog/storage.c Makefile
	awk '/^AddPendingSync\(/ { print "static void"; emit=1; found++ } \
	     /^RelFileLocatorSkippingWAL\(/ { print "bool"; emit=1; found++ } \
	     /^RestorePendingSyncs\(/ { print "void"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } END { if (found != 3) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_relation_wal_policy: test_cluster_relation_wal_policy.c unit_test.h \
		test_cluster_relation_wal_types.inc test_cluster_relation_wal_native.inc \
		$(top_srcdir)/src/include/utils/rel.h $(CLUSTER_UNIT_PORT_LIBS)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_UNIT_PORT_LIBS) -o $@

# PGRAC: run native sequence producers with explicit external I/O fixtures.
test_cluster_sequence_hint.inc: $(top_srcdir)/src/backend/commands/sequence.c Makefile
	awk '/^read_seq_tuple\(/ { inside=1 } \
	     inside && /^\tAssert\(!\(seqdatatuple/ { emit=1; found++ } \
	     emit && /^\tseq =/ { emit=0; done++ } emit { print } \
	     /^}/ { inside=0 } END { if (found != 1 || done != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_sequence_version_helpers.inc: $(top_srcdir)/src/backend/commands/sequence.c Makefile
	awk '/^cluster_seq_flush_if_shared\(/ { print "static void"; emit=1 } \
	     /^cluster_sq_compute_write_scn\(/ { print "static uint64"; emit=1 } \
	     /^cluster_seq_version_identity\(/ { print "static bool"; emit=1 } \
	     /^cluster_seq_prepare_version\(/ { print "static void"; emit=1 } \
	     emit { print } /^}/ { emit=0 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_sequence_version_native.inc: $(top_srcdir)/src/backend/commands/sequence.c Makefile
	awk '/^(cluster_sq_refill_page|cluster_sq_invalidate_if_managed|fill_seq_fork_with_data|do_setval)\(/ { print "static void"; emit=1; found++ } \
	     /^cluster_sq_classify\(/ { print "static ClusterSqDisposition"; emit=1; found++ } \
	     /^cluster_sq_nextval\(/ { print "static int64"; emit=1; found++ } \
	     /^nextval_internal\(/ { print "int64"; emit=1; found++ } \
	     /^seq_redo\(/ { print "void"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } END { if (found != 8) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_sequence_ddl_reset.inc: $(top_srcdir)/src/backend/commands/sequence.c Makefile
	awk '/^ResetSequence\(/ { inside=1 } inside && /^\tinit_sequence\(/ { emit=1; found++ } \
	     emit { print } emit && /read_seq_tuple\(/ { emit=0; inside=0; done++ } \
	     END { if (found != 1 || done != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
test_cluster_sequence_ddl_alter.inc: $(top_srcdir)/src/backend/commands/sequence.c Makefile
	awk '/^AlterSequence\(/ { inside=1 } inside && /^\tinit_sequence\(/ { emit=1; found++ } \
	     emit { print } emit && /read_seq_tuple\(/ { emit=0; inside=0; done++ } \
	     END { if (found != 1 || done != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
test_cluster_sequence_ddl_persistence.inc: $(top_srcdir)/src/backend/commands/sequence.c Makefile
	awk '/^SequenceChangePersistence\(/ { inside=1 } inside && /^\tinit_sequence\(/ { emit=1; found++ } \
	     emit { print } emit && /read_seq_tuple\(/ { emit=0; inside=0; done++ } \
	     END { if (found != 1 || done != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
test_cluster_sequence_ddl: test_cluster_sequence_ddl_reset.inc test_cluster_sequence_ddl_alter.inc test_cluster_sequence_ddl_persistence.inc

test_cluster_sequence_version test_cluster_sequence_ddl: %: %.c test_cluster_sequence_version.c unit_test.h \
		test_cluster_sequence_hint.inc \
		$(top_srcdir)/src/backend/cluster/cluster_sequence_shmem.c \
		test_cluster_sequence_version_helpers.inc test_cluster_sequence_version_native.inc \
		test_cluster_space_bufpage_product.o test_cluster_space_producer_product.o \
		test_cluster_space_storage_product.o $(CLUSTER_SEQUENCE_O) \
		$(CLUSTER_BLOCK_APPLY_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS)
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections $< test_cluster_space_bufpage_product.o \
		test_cluster_space_producer_product.o test_cluster_space_storage_product.o \
		$(CLUSTER_SEQUENCE_O) $(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_BLOCK_APPLY_O) \
		$(CLUSTER_UNIT_PORT_LIBS) $(R4_RUNTIME_VIS_TEST_DEAD_STRIP) -o $@

# PGRAC: execute native allocation and structural mutation bodies.
test_cluster_btree_hw_owner.inc: $(top_srcdir)/src/backend/access/nbtree/nbtinsert.c Makefile
	awk '/^_bt_(doinsert|insert_alloc_needed)\(/ { print "bool"; emit=1; found++ } \
	     /^_bt_doinsert_internal\(/ { print "static bool"; emit=1; found++ } \
	     /^_bt_insert_alloc_(begin|end)\(/ { print "static void"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } END { if (found != 5) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_btree_hw_needed.inc: $(top_srcdir)/src/backend/access/nbtree/nbtinsert.c Makefile
	awk '/^_bt_insert_alloc_needed\(/ { print "bool"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } END { if (found != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_btree_hw_insert_paths.inc: $(top_srcdir)/src/backend/access/nbtree/nbtinsert.c Makefile
	awk '/^_bt_(finish_split|getstackbuf)\(/ { print ($$0 ~ /finish_split/ ? "bool" : "Buffer"); emit=1; found++ } \
	     /^_bt_stepright\(/ { print "static bool"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } END { if (found != 3) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_btree_hw_search_paths.inc: $(top_srcdir)/src/backend/access/nbtree/nbtsearch.c Makefile
	awk '/^_bt_search\(/ { print "BTStack"; emit=1; found++ } \
	     /^_bt_moveright\(/ { print "Buffer"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } END { if (found != 2) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_btree_hw_restart: test_cluster_btree_hw_restart.c unit_test.h \
		test_cluster_btree_hw_owner.inc \
		test_cluster_space_bufpage_product.o \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< test_cluster_space_bufpage_product.o \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) -o $@

test_cluster_btree_structure_helpers.inc: $(top_srcdir)/src/backend/access/nbtree/nbtpage.c Makefile
	awk '/^_bt_(upgrademetapage|pageinit|get_version_identity)\(/ { print "void"; emit=1; found++ } \
	     /^_bt_prepare_page_versions?\(/ { print "bool"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } END { if (found != 5) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_btree_structure_alloc.inc: $(top_srcdir)/src/backend/access/nbtree/nbtpage.c Makefile
	awk '/^_bt_allocbuf\(/ { print "Buffer"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } END { if (found != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_btree_structure_root.inc: $(top_srcdir)/src/backend/access/nbtree/nbtpage.c Makefile
	awk '/^_bt_getmeta\(/ { print "static BTMetaPageData *"; emit=1; found++ } \
	     /^_bt_getroot\(/ { print "Buffer"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } END { if (found != 2) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_btree_structure_delete.inc: $(top_srcdir)/src/backend/access/nbtree/nbtpage.c Makefile
	awk '/^_bt_(mark_page_halfdead|unlink_halfdead_page)\(/ { print "static bool"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } END { if (found != 2) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_btree_structure_add.inc: $(top_srcdir)/src/backend/access/nbtree/nbtinsert.c Makefile
	awk '/^#define BTREE_FASTPATH_MIN_LEVEL/ { print } \
	     /^_bt_pgaddtup\(/ { print "static inline bool"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } END { if (found != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_btree_structure_split.inc: $(top_srcdir)/src/backend/access/nbtree/nbtinsert.c Makefile
	awk '/^_bt_split\(/ { inside=1; found++ } \
	     inside && /^{/ { emit=1 } emit { print } /^}/ { inside=emit=0 } \
	     END { if (found != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_btree_structure_newlevel.inc: $(top_srcdir)/src/backend/access/nbtree/nbtinsert.c Makefile
	awk '/^_bt_newlevel\(/ { inside=1; found++ } \
	     inside && /^{/ { emit=1 } emit { print } /^}/ { inside=emit=0 } \
	     END { if (found != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_btree_structure_insert.inc: $(top_srcdir)/src/backend/access/nbtree/nbtinsert.c Makefile
	awk '/^_bt_insertonpg\(/ { inside=1; found++ } \
	     inside && /^{/ { emit=1 } emit { print } /^}/ { inside=emit=0 } \
	     END { if (found != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_btree_split_handoff_wal: test_cluster_btree_structure_version.c test_page_producer_clock.h test_page_producer_allocate.h

test_cluster_btree_structure_version test_cluster_btree_split_handoff_wal: %: %.c unit_test.h \
		test_cluster_btree_hw_needed.inc \
		test_cluster_btree_structure_helpers.inc test_cluster_btree_structure_alloc.inc \
		test_cluster_btree_structure_root.inc \
		test_cluster_btree_structure_delete.inc \
		test_cluster_btree_structure_add.inc test_cluster_btree_structure_split.inc \
		test_cluster_btree_structure_newlevel.inc test_cluster_btree_structure_insert.inc \
		test_cluster_space_bufpage_product.o test_cluster_space_producer_product.o \
		test_cluster_space_storage_product.o test_cluster_inplace_itemptr_product.o \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(HANDOFF_WAL_OBJS) test_cluster_space_bufpage_product.o \
		test_cluster_space_producer_product.o test_cluster_space_storage_product.o \
		test_cluster_inplace_itemptr_product.o \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(HANDOFF_WAL_LIBS) -o $@

test_cluster_btree_hw_paths: test_cluster_btree_hw_paths.c test_cluster_btree_structure_version.c \
		test_cluster_btree_hw_insert_paths.inc test_cluster_btree_hw_search_paths.inc \
		test_cluster_btree_structure_helpers.inc test_cluster_btree_structure_alloc.inc \
		test_cluster_btree_structure_root.inc test_cluster_btree_structure_delete.inc \
		test_cluster_btree_structure_add.inc test_cluster_btree_structure_split.inc \
		test_cluster_btree_structure_newlevel.inc test_cluster_btree_structure_insert.inc \
		test_cluster_btree_hw_needed.inc test_cluster_space_bufpage_product.o \
		test_cluster_space_producer_product.o test_cluster_space_storage_product.o \
		test_cluster_inplace_itemptr_product.o unit_test.h \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< test_cluster_space_bufpage_product.o \
		test_cluster_space_producer_product.o test_cluster_space_storage_product.o \
		test_cluster_inplace_itemptr_product.o \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) -o $@

# PGRAC: execute native btree maintenance bodies, not a second policy model.
test_cluster_btree_unique_hint.inc: $(top_srcdir)/src/backend/access/nbtree/nbtinsert.c Makefile
	awk '/^_bt_check_unique\(/ { inside=1 } \
	     inside && /else if \(all_dead &&/ { emit=1; found++ } \
	     emit { print } emit && /^\t\t\t\t}/ { emit=0; done++ } \
	     /^}/ { inside=0 } END { if (found != 1 || done != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_btree_scan_hint.inc: $(top_srcdir)/src/backend/access/nbtree/nbtutils.c Makefile
	awk '/^_bt_killitems\(/ { print "void"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } END { if (found != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_btree_leaf_cycle.inc: $(top_srcdir)/src/backend/access/nbtree/nbtree.c Makefile
	awk '/Assert\(nhtidsdead == 0\)/ { emit=1; found++ } \
	     emit && /^\t\t}/ { emit=0; done++ } emit { print } \
	     END { if (found != 1 || done != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_btree_leaf_meta.inc: $(top_srcdir)/src/backend/access/nbtree/nbtpage.c Makefile
	awk '/^_bt_set_cleanup_info\(/ { inside=1; found++ } \
	     inside && /^{/ { emit=1 } emit { print } /^}/ { inside=emit=0 } \
	     END { if (found != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_btree_leaf_vacuum.inc: $(top_srcdir)/src/backend/access/nbtree/nbtpage.c Makefile
	awk '/^_bt_delitems_vacuum\(/ { inside=1; found++ } \
	     inside && /^{/ { emit=1 } emit { print } /^}/ { inside=emit=0 } \
	     END { if (found != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_btree_leaf_delete.inc: $(top_srcdir)/src/backend/access/nbtree/nbtpage.c Makefile
	awk '/^_bt_delitems_delete\(/ { inside=1; found++ } \
	     inside && /^{/ { emit=1 } emit { print } /^}/ { inside=emit=0 } \
	     END { if (found != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_btree_leaf_dedup.inc: $(top_srcdir)/src/backend/access/nbtree/nbtdedup.c Makefile
	awk '/^_bt_dedup_pass\(/ { inside=1; found++ } \
	     inside && /^{/ { emit=1 } emit { print } /^}/ { inside=emit=0 } \
	     END { if (found != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_btree_leaf_helpers.inc: $(top_srcdir)/src/backend/access/nbtree/nbtpage.c Makefile
	awk '/^_bt_(upgrademetapage|get_version_identity)\(/ { print "void"; emit=1; found++ } \
	     /^_bt_prepare_page_versions?\(/ { print "bool"; emit=1; found++ } \
	     /^_bt_delitems_update\(/ { print "static char *"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } END { if (found != 5) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_btree_leaf_dedup_helpers.inc: $(top_srcdir)/src/backend/access/nbtree/nbtdedup.c Makefile
	awk '/^_bt_(dedup_start_pending|update_posting)\(/ { print "void"; emit=1; found++ } \
	     /^_bt_dedup_save_htid\(/ { print "bool"; emit=1; found++ } \
	     /^_bt_dedup_finish_pending\(/ { print "Size"; emit=1; found++ } \
	     /^_bt_form_posting\(/ { print "IndexTuple"; emit=1; found++ } \
	     /^_bt_(posting_valid|do_singleval)\(/ { print "static bool"; emit=1; found++ } \
	     /^_bt_singleval_fillfactor\(/ { print "static void"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } END { if (found != 8) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

HANDOFF_WAL_SUPPORT = test_handoff_wal.o test_cluster_vm_redo_reader.o
test_cluster_heap_handoff_wal test_cluster_btree_handoff_wal test_cluster_btree_split_handoff_wal: HANDOFF_WAL_OBJS = $(HANDOFF_WAL_SUPPORT)
test_cluster_heap_handoff_wal test_cluster_btree_handoff_wal test_cluster_btree_split_handoff_wal: HANDOFF_WAL_LIBS = $(LDFLAGS) $(filter -llz4 -lzstd,$(LIBS))
test_cluster_heap_handoff_wal test_cluster_btree_handoff_wal test_cluster_btree_split_handoff_wal: $(HANDOFF_WAL_SUPPORT)

test_cluster_heap_handoff_wal: test_handoff_atomic_lsn.inc
test_handoff_atomic_lsn.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^BufferGetLSNAtomic\(/ {print "XLogRecPtr"; emit=1; seen++} \
	     /^BufferReadLSNAtomic\(/ {print "static inline XLogRecPtr"; emit=1} \
	     /^BufferCopyLSNAtomic\(/ {print "void"; emit=1} \
	     emit {print} /^}/ {emit=0} END {if (seen != 1) exit 1}' $< > $@.tmp
	mv $@.tmp $@

test_cluster_btree_handoff_wal: test_cluster_btree_leaf_version.c

test_cluster_btree_leaf_version test_cluster_btree_handoff_wal: %: %.c unit_test.h \
		test_cluster_btree_leaf_cycle.inc \
		test_cluster_btree_unique_hint.inc test_cluster_btree_scan_hint.inc \
		test_cluster_btree_leaf_meta.inc test_cluster_btree_leaf_vacuum.inc \
		test_cluster_btree_leaf_delete.inc test_cluster_btree_leaf_dedup.inc \
		test_cluster_btree_leaf_helpers.inc test_cluster_btree_leaf_dedup_helpers.inc \
		test_cluster_space_bufpage_product.o test_cluster_space_producer_product.o \
		test_cluster_space_storage_product.o test_cluster_inplace_itemptr_product.o \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(HANDOFF_WAL_OBJS) test_cluster_space_bufpage_product.o \
		test_cluster_space_producer_product.o test_cluster_space_storage_product.o \
		test_cluster_inplace_itemptr_product.o \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(HANDOFF_WAL_LIBS) -o $@

# PGRAC: native btree bulk writer; exact helpers linked without replacements.
test_cluster_btree_build_writer.inc: $(top_srcdir)/src/backend/access/nbtree/nbtsort.c Makefile
	awk '/^_bt_(blwritepage_data|blflushpages|blwritepage)\(/ { print "static void"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } END { if (found != 3) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_btree_build_state.inc: $(top_srcdir)/src/backend/access/nbtree/nbtsort.c Makefile
	awk '/^typedef struct BTWriteState/ { emit=1; found++ } emit { print } \
	     /^} BTWriteState;/ { emit=0; done++ } \
	     END { if (found != 1 || done != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_btree_build_finish.inc: $(top_srcdir)/src/backend/access/nbtree/nbtsort.c Makefile
	awk '/^_bt_load\(/ { inside=1 } \
	     inside && /Close down final pages and write the metapage/ { emit=1; found++ } \
	     /^}/ { if (emit) done++; inside=emit=0 } emit { print } \
	     END { if (found != 1 || done != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_btree_build_identity.inc: $(top_srcdir)/src/backend/access/nbtree/nbtsort.c Makefile
	awk '/PGRAC: one cached identity value for the native new-index writer/ { emit=1; found++ } \
	     emit && /^#endif/ { emit=0; done++ } emit { print } \
	     END { if (found != 1 || done != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_btree_build_leaf.inc: $(top_srcdir)/src/backend/access/nbtree/nbtsort.c Makefile
	awk '/^typedef struct BTSpool/ { emit=1; spool++ } \
	     /^_bt_leafbuild\(/ { print "static void"; emit=1; leaf++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (spool != 1 || leaf != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_btree_build_version: test_cluster_btree_build_version.c unit_test.h \
		$(top_srcdir)/src/include/cluster/cluster_ko.h \
		test_cluster_btree_build_writer.inc test_cluster_btree_build_state.inc \
		test_cluster_btree_build_finish.inc test_cluster_btree_build_leaf.inc \
		test_cluster_space_bufpage_product.o \
		test_cluster_space_producer_product.o test_cluster_space_storage_product.o $(CLUSTER_HW_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< test_cluster_space_bufpage_product.o \
		test_cluster_space_producer_product.o test_cluster_space_storage_product.o $(CLUSTER_HW_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) -o $@

# PGRAC: native VM setter and its original heap-visible WAL logger.
test_cluster_vm_visible_body.inc: $(top_srcdir)/src/backend/access/heap/visibilitymap.c Makefile
	awk '/^visibilitymap_set_locked\(/ { inside=1; found++ } \
	     inside && /^{/ { emit=1 } emit { print } /^}/ { inside=emit=0 } \
	     END { if (found != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_vm_visible_log.inc: $(top_srcdir)/src/backend/access/heap/heapam.c Makefile
	awk '/^log_heap_visible\(/ { print "XLogRecPtr"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } END { if (found != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_vm_visible_wrapper.inc: $(top_srcdir)/src/backend/access/heap/visibilitymap.c Makefile
	awk '/^visibilitymap_set\(/ { print "void"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } END { if (found != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_vm_visible_empty.inc: $(top_srcdir)/src/backend/access/heap/vacuumlazy.c Makefile
	awk '/Unlike new pages, empty pages/ { inside=1; found++ } \
	     inside && /if \(!vacrel->shared_maintenance_restricted/ { emit=1 } \
	     emit && /freespace = PageGetHeapFreeSpace/ { emit=inside=0; done++ } \
	     emit { print } END { if (found != 1 || done != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_vm_repair_versioned.inc: $(top_srcdir)/src/backend/access/heap/vacuumlazy.c Makefile
	awk '/^lazy_clear_visibility_versioned\(/ { print "static void"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } END { if (found != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_vm_repair_clear.inc: $(top_srcdir)/src/backend/access/heap/visibilitymap.c Makefile
	awk '/^visibilitymap_clear(_locked)?\(/ { print "bool"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } END { if (found != 2) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_vm_repair_missing_heap.inc: $(top_srcdir)/src/backend/access/heap/vacuumlazy.c Makefile
	awk '/elog\(WARNING, "page is not marked all-visible/ { emit=1; found++ } \
	     emit && /^\t\t}/ { emit=0; done++ } emit { print } \
	     END { if (found != 1 || done != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_vm_repair_lpdead.inc: $(top_srcdir)/src/backend/access/heap/vacuumlazy.c Makefile
	awk '/elog\(WARNING, "page containing LP_DEAD/ { emit=1; found++ } \
	     emit && /^\t\t}/ { emit=0; done++ } emit { print } \
	     END { if (found != 1 || done != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_vm_visible_version: test_cluster_vm_visible_version.c test_cluster_heap_maintenance_policy.inc unit_test.h \
		test_cluster_vm_repair_versioned.inc \
		test_cluster_vm_repair_clear.inc test_cluster_vm_repair_missing_heap.inc \
		test_cluster_vm_repair_lpdead.inc \
		test_cluster_vm_visible_body.inc test_cluster_vm_visible_log.inc \
		test_cluster_vm_visible_wrapper.inc test_cluster_vm_visible_empty.inc \
		test_cluster_space_bufpage_product.o test_cluster_space_producer_product.o \
		test_cluster_space_storage_product.o \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< test_cluster_space_bufpage_product.o \
		test_cluster_space_producer_product.o test_cluster_space_storage_product.o \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) -o $@

# PGRAC: native maintenance mutation/WAL bodies and tuple/page helpers.
test_cluster_heap_prune_version.inc: $(top_srcdir)/src/backend/access/heap/pruneheap.c Makefile
	awk '/Any error while applying the changes is critical/ { emit=1; found++ } \
	     emit { print } emit && /END_CRIT_SECTION\(\);/ { emit=0; done++ } \
	     END { if (found != 1 || done != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_heap_prune_helpers.inc: $(top_srcdir)/src/backend/access/heap/pruneheap.c Makefile
	awk '/^heap_page_prune_execute\(/ { print "void"; emit=1; found++ } \
	     /^page_verify_redirects\(/ { print "static void"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } END { if (found != 2) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_heap_freeze_body.inc: $(top_srcdir)/src/backend/access/heap/heapam.c Makefile
	awk '/^heap_freeze_execute_prepared\(/ { inside=1; found++ } \
	     inside && /^{/ { emit=1 } emit { print } /^}/ { inside=emit=0 } \
	     END { if (found != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_heap_freeze_helpers.inc: $(top_srcdir)/src/backend/access/heap/heapam.c Makefile
	awk '/^heap_execute_freeze_tuple\(/ { print "static void"; emit=1; found++ } \
	     /^heap_log_freeze_(cmp|plan)\(/ { print "static int"; emit=1; found++ } \
	     /^heap_log_freeze_eq\(/ { print "static bool"; emit=1; found++ } \
	     /^heap_log_freeze_new_plan\(/ { print "static void"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } END { if (found != 5) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_heap_vacuum_version.inc: $(top_srcdir)/src/backend/access/heap/vacuumlazy.c Makefile
	awk '/^lazy_vacuum_heap_page\(/ { inside=1 } \
	     inside && /^\tupdate_vacuum_error_info\(/ { emit=1; found++ } \
	     emit { print } emit && /END_CRIT_SECTION\(\);/ { emit=0; done++ } \
	     /^}/ { inside=0 } END { if (found != 1 || done != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_heap_maintenance_identity.inc: $(top_srcdir)/src/backend/access/heap/vacuumlazy.c Makefile
	awk '/^\tvacrel->rel = rel;/ { emit=1; found++ } \
	     emit && /^\tvac_open_indexes\(/ { emit=0; done++ } emit { print } \
	     END { if (found != 1 || done != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_heap_maintenance_version: test_cluster_heap_maintenance_version.c test_cluster_heap_maintenance_policy.inc unit_test.h \
		test_cluster_heap_maintenance_identity.inc \
		test_cluster_heap_prune_version.inc test_cluster_heap_prune_helpers.inc \
		test_cluster_heap_freeze_body.inc test_cluster_heap_freeze_helpers.inc \
		test_cluster_heap_vacuum_version.inc test_cluster_space_bufpage_product.o \
		test_cluster_space_producer_product.o test_cluster_space_storage_product.o \
		test_cluster_inplace_itemptr_product.o \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< test_cluster_space_bufpage_product.o \
		test_cluster_space_producer_product.o test_cluster_space_storage_product.o \
		test_cluster_inplace_itemptr_product.o \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) -o $@

# PGRAC: the real INSERT mutation/WAL block and native tuple/page insertion.
test_cluster_heap_multi_version.inc: $(top_srcdir)/src/backend/access/heap/heapam.c Makefile
	awk '/^heap_multi_insert\(/ { inside=1 } \
	     inside && /START_CRIT_SECTION\(\);/ { emit=1; starts++ } emit { print } \
	     inside && /END_CRIT_SECTION\(\);/ { emit=0; ends++ } \
	     /^}/ { inside=0 } END { if (starts != 1 || ends != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_heap_multi_capture.inc: $(top_srcdir)/src/backend/access/heap/heapam.c Makefile
	awk '/PGRAC: native multi-insert captures/ { emit=1; found++ } \
	     emit { print } emit && /^\t\t}/ { emit=0; done++ } \
	     END { if (found != 1 || done != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_heap_insert_version.inc: $(top_srcdir)/src/backend/access/heap/heapam.c Makefile
	awk '/^heap_insert\(/ { inside=1 } \
	     inside && /START_CRIT_SECTION\(\);/ { emit=1; starts++ } \
	     emit { print } \
	     inside && /END_CRIT_SECTION\(\);/ { emit=0; ends++ } \
	     /^}/ { inside=0 } END { if (starts != 1 || ends != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_heap_put_tuple.inc: $(top_srcdir)/src/backend/access/heap/hio.c Makefile
	awk '/^RelationPutHeapTuple\(/ { print "static void"; emit=1; count++ } \
	     emit { print } /^}/ { emit=0 } END { if (count != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_heap_delete_version.inc: $(top_srcdir)/src/backend/access/heap/heapam.c Makefile
	awk '/^heap_delete\(/ { inside=1 } \
	     inside && /START_CRIT_SECTION\(\);/ { emit=1; starts++ } \
	     emit { print } \
	     inside && /END_CRIT_SECTION\(\);/ { emit=0; ends++ } \
	     /^}/ { inside=0 } END { if (starts != 1 || ends != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

# PGRAC: both native speculative finalization owners keep their original WAL.
test_cluster_heap_confirm_capture.inc: $(top_srcdir)/src/backend/access/heap/heapam.c Makefile
	awk '/PGRAC: speculative confirmation captures/ { emit=1; count++ } \
	     emit { print } emit && /^\t}/ { emit=0 } END { if (count != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_heap_spec_abort_capture.inc: $(top_srcdir)/src/backend/access/heap/heapam.c Makefile
	awk '/PGRAC: speculative abort captures/ { emit=1; count++ } \
	     emit { print } emit && /^\t}/ { emit=0 } END { if (count != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_heap_confirm_version.inc: $(top_srcdir)/src/backend/access/heap/heapam.c Makefile
	awk '/^heap_finish_speculative\(/ { inside=1 } \
	     inside && /START_CRIT_SECTION\(\);/ { emit=1; starts++ } \
	     emit { print } inside && /END_CRIT_SECTION\(\);/ { emit=0; ends++ } \
	     /^}/ { inside=0 } END { if (starts != 1 || ends != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_heap_spec_abort_version.inc: $(top_srcdir)/src/backend/access/heap/heapam.c Makefile
	awk '/^heap_abort_speculative\(/ { inside=1 } \
	     inside && /START_CRIT_SECTION\(\);/ { emit=1; starts++ } \
	     emit { print } inside && /END_CRIT_SECTION\(\);/ { emit=0; ends++ } \
	     /^}/ { inside=0 } END { if (starts != 1 || ends != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

# PGRAC: distinct pre-TOAST LOCK and final UPDATE publication from the real caller.
test_cluster_heap_update_temp_capture.inc: $(top_srcdir)/src/backend/access/heap/heapam.c Makefile
	awk '/^heap_update\(/ { inside=1 } \
	     inside && /PGRAC: capture before APPLY/ { emit=1; count++ } \
	     emit { print } emit && /^\t\t}/ { exit } END { if (count != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_heap_update_capture.inc: $(top_srcdir)/src/backend/access/heap/heapam.c Makefile
	awk '/^heap_update\(/ { inside=1 } \
	     inside && /PGRAC: capture again after TOAST/ { emit=1; count++ } \
	     emit { print } emit && /^\t}/ { exit } END { if (count != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_heap_update_temp_version.inc: $(top_srcdir)/src/backend/access/heap/heapam.c Makefile
	awk '/^heap_update\(/ { inside=1 } \
	     inside && /START_CRIT_SECTION\(\);/ { starts++; if (starts == 1) emit=1 } \
	     emit { print } \
	     inside && /END_CRIT_SECTION\(\);/ { emit=0; ends++ } \
	     /^}/ { inside=0 } END { if (starts != 2 || ends != 2 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_heap_update_version.inc: $(top_srcdir)/src/backend/access/heap/heapam.c Makefile
	awk '/^heap_update\(/ { inside=1 } \
	     inside && /START_CRIT_SECTION\(\);/ { starts++; if (starts == 2) emit=1 } \
	     emit { print } \
	     inside && /END_CRIT_SECTION\(\);/ { emit=0; ends++ } \
	     /^}/ { inside=0 } END { if (starts != 2 || ends != 2 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_heap_update_log.inc: $(top_srcdir)/src/backend/access/heap/heapam.c Makefile
	awk '/^log_heap_update\(/ { print "static XLogRecPtr"; emit=1; count++ } \
	     emit { print } /^}/ { emit=0 } END { if (count != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

# PGRAC: original row-lock and successor-lock mutation/WAL owners.
test_cluster_heap_lock_vm_needed.inc: $(top_srcdir)/src/backend/access/heap/heapam.c Makefile
	awk '/^cluster_heap_lock_vm_needs_clear\(/ { print "static bool"; emit=1; count++ } \
	     emit { print } /^}/ { emit=0 } END { if (count != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_heap_insert_version test_cluster_heap_handoff_wal: test_cluster_heap_lock_vm_needed.inc

test_cluster_heap_handoff_wal test_cluster_btree_handoff_wal test_cluster_btree_split_handoff_wal: test_handoff_wal.h \
		test_page_producer_clock.h test_page_producer_allocate.h $(top_srcdir)/src/include/utils/rel.h

test_cluster_heap_lock_capture.inc: $(top_srcdir)/src/backend/access/heap/heapam.c Makefile
	awk '/PGRAC: tuple-lock versions are captured/ { emit=1; count++ } \
	     emit { print } emit && /^\t}/ { emit=0 } END { if (count != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_heap_chain_capture.inc: $(top_srcdir)/src/backend/access/heap/heapam.c Makefile
	awk '/PGRAC: chain-lock capture precedes/ { emit=1; count++ } \
	     emit { print } emit && /^\t\t\t}/ { emit=0 } END { if (count != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_heap_chain_no_itl_capture.inc: $(top_srcdir)/src/backend/access/heap/heapam.c Makefile
	awk '/PGRAC: no-ITL still has/ { emit=1; count++ } \
	     emit { line=$$0; sub(/else if/, "if", line); print line } \
	     emit && /^\t\t}/ { emit=0 } END { if (count != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_heap_lock_version.inc: $(top_srcdir)/src/backend/access/heap/heapam.c Makefile
	awk '/^heap_lock_tuple_internal\(/ { inside=1 } \
	     inside && /START_CRIT_SECTION\(\);/ { emit=1; starts++ } \
	     emit { print } inside && /END_CRIT_SECTION\(\);/ { emit=0; ends++ } \
	     /^}/ { inside=0 } END { if (starts != 1 || ends != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_heap_chain_lock_version.inc: $(top_srcdir)/src/backend/access/heap/heapam.c Makefile
	awk '/^heap_lock_updated_tuple_rec\(/ { inside=1 } \
	     inside && /START_CRIT_SECTION\(\);/ { emit=1; starts++ } \
	     emit { print } inside && /END_CRIT_SECTION\(\);/ { emit=0; ends++ } \
	     /^}/ { inside=0 } END { if (starts != 1 || ends != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_heap_infobits.inc: $(top_srcdir)/src/backend/access/heap/heapam.c Makefile
	awk '/^compute_infobits\(/ { print "static uint8"; emit=1; count++ } \
	     emit { print } /^}/ { emit=0 } END { if (count != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_space_xid_precedes.inc: $(top_srcdir)/src/backend/access/transam/transam.c Makefile
	awk '/^TransactionIdPrecedes\(/ { print "bool"; emit=1; count++ } \
	     emit { print } /^}/ { emit=0 } END { if (count != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_space_bufpage_product.o: $(top_srcdir)/src/backend/storage/page/bufpage.c
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections -c $< -o $@

# PGRAC: original VM lookup and pin/reuse consumers, no rewritten product branch.
test_cluster_vm_version.inc: $(top_srcdir)/src/backend/access/heap/visibilitymap.c Makefile
	awk '/^visibilitymap_pin\(/ { print "void"; emit=1; pins++ } \
	     /^visibilitymap_pin_ok\(/ { print "bool"; emit=1; pinok++ } \
	     /^visibilitymap_pin_recent\(/ { print "bool"; emit=1; recent++ } \
	     /^visibilitymap_prepare_truncate\(/ { print "BlockNumber"; emit=1; truncs++ } \
	     /^visibilitymap_prepare_cold_truncate\(/ { print "bool"; emit=1; coldtruncs++ } \
	     /^vm_readbuf\(/ { print "static Buffer"; emit=1; reads++ } \
	     /^vm_extend\(/ { print "static Buffer"; emit=1; extends++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (pins != 1 || pinok != 1 || recent != 1 || truncs != 1 || coldtruncs != 1 || reads != 1 || extends != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_vm_version: test_cluster_vm_version.c test_cluster_vm_version.inc unit_test.h \
		test_cluster_space_bufpage_product.o test_cluster_space_producer_product.o \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< test_cluster_space_bufpage_product.o \
		test_cluster_space_producer_product.o \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) -o $@

# PGRAC: execute all seven original heap redo VM clauses, not a copied policy.
test_cluster_vm_redo_consumers.inc: $(top_srcdir)/src/backend/access/heap/heapam.c Makefile
	awk '/^heap_xlog_(delete|insert|multi_insert|update|lock|lock_updated)\(/ { \
	       name=$$0; sub(/\(.*/, "", name); sub(/^heap_xlog_/, "", name); inside=1 } \
	     inside && /^\tif .*xlrec->flags & XLH_.*ALL_(VISIBLE|FROZEN)_CLEARED/ { \
	       count++; emit=1; print "static void vm_consumer_" count "(XLogReaderState *record) {"; \
	       print "const xl_heap_" name " *xlrec = (const xl_heap_" name " *) XLogRecGetData(record);"; \
	       if (name !~ /^lock/) { \
	         print "RelFileLocator target_locator, rlocator; BlockNumber blkno, oldblk, newblk;"; \
	         print "XLogRecGetBlockTag(record, 0, &target_locator, NULL, &blkno); rlocator=target_locator; newblk=blkno;"; \
	         print "oldblk=XLogRecHasBlockRef(record,1)?XLogRecGetBlock(record,1)->blkno:blkno;"; \
	         print "(void)rlocator; (void)oldblk; (void)newblk;" } } \
	     emit { print } emit && /^\t}/ { emit=0; print "}" } \
	     /^}/ { inside=0 } END { if (count != 7 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_vm_redo_product.o: $(top_srcdir)/src/backend/access/heap/visibilitymap.c
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections -c $< -o $@

test_cluster_vm_redo_xlogutils.o: $(top_srcdir)/src/backend/access/transam/xlogutils.c Makefile
	$(CC) $(CFLAGS) $(CPPFLAGS) -DXLogReadBufferExtended=vm_redo_unused_read \
		-DXLogReadBufferForRedoExtended=vm_redo_unused_for_redo \
		-ffunction-sections -fdata-sections -c $< -o $@

test_handoff_wal.o: test_handoff_wal.c test_handoff_wal.h $(top_srcdir)/src/backend/access/transam/xloginsert.c
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections -c $< -o $@

test_cluster_vm_redo_reader.o: $(top_srcdir)/src/backend/access/transam/xlogreader.c
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections -c $< -o $@

test_cluster_page_cold_redo_product.o: $(top_srcdir)/src/backend/cluster/cluster_page_cold_redo.c \
		$(top_srcdir)/src/include/cluster/cluster_page_cold_redo.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections -c $< -o $@

test_cluster_vm_redo: test_cluster_vm_redo.c test_cluster_vm_redo_consumers.inc unit_test.h \
		test_cluster_typed_redo_reader.inc test_cluster_page_cold_redo_product.o \
		test_cluster_vm_redo_product.o test_cluster_space_bufpage_product.o test_cluster_vm_redo_xlogutils.o \
		test_cluster_vm_redo_reader.o $(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< test_cluster_vm_redo_product.o test_cluster_space_bufpage_product.o \
		test_cluster_page_cold_redo_product.o \
		test_cluster_vm_redo_xlogutils.o test_cluster_vm_redo_reader.o $(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) $(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(LDFLAGS) \
		$(filter-out -lpgcommon -lpgport,$(LIBS)) -o $@

test_cluster_heap_handoff_wal: test_cluster_heap_insert_version.c

test_cluster_heap_insert_version test_cluster_heap_handoff_wal: %: %.c test_cluster_heap_maintenance_policy.inc unit_test.h \
		test_cluster_heap_multi_version.inc test_cluster_heap_multi_capture.inc \
		test_cluster_heap_insert_version.inc test_cluster_heap_put_tuple.inc \
		test_cluster_heap_confirm_version.inc test_cluster_heap_spec_abort_version.inc \
		test_cluster_heap_confirm_capture.inc test_cluster_heap_spec_abort_capture.inc \
		test_cluster_heap_delete_version.inc test_cluster_heap_infobits.inc test_cluster_space_xid_precedes.inc \
		test_cluster_heap_update_temp_version.inc test_cluster_heap_update_version.inc test_cluster_heap_update_log.inc \
		test_cluster_heap_update_temp_capture.inc test_cluster_heap_update_capture.inc \
		test_cluster_heap_lock_version.inc test_cluster_heap_chain_lock_version.inc \
		test_cluster_heap_lock_capture.inc test_cluster_heap_chain_capture.inc test_cluster_heap_chain_no_itl_capture.inc \
		test_cluster_space_bufpage_product.o test_cluster_space_producer_product.o test_cluster_space_storage_product.o \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(HANDOFF_WAL_OBJS) test_cluster_space_bufpage_product.o \
		test_cluster_space_producer_product.o test_cluster_space_storage_product.o $(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(HANDOFF_WAL_LIBS) -o $@

# PGRAC: exercise the frontend-safe native relpath consumer, not a copied map.
test_cluster_space_fork: test_cluster_space_fork.c unit_test.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -DFRONTEND $< \
		$(top_builddir)/src/common/libpgcommon.a $(top_builddir)/src/port/libpgport.a -o $@

test_cluster_space_identity test_cluster_space_wal test_cluster_space_reservation: %: %.c unit_test.h \
		$(top_builddir)/src/common/libpgcommon.a
	$(CC) $(CFLAGS) $(CPPFLAGS) -DFRONTEND $< \
		$(top_builddir)/src/common/libpgcommon.a $(top_builddir)/src/port/libpgport.a -o $@

test_cluster_space_catalog_product.o: $(top_srcdir)/src/backend/catalog/storage.c \
		$(top_srcdir)/src/include/cluster/cluster_space_storage.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections -c $< -o $@

# PGRAC: extract each actual identity-acquisition branch, including its error gate.
test_cluster_space_cache_insert.inc: $(top_srcdir)/src/backend/access/heap/heapam.c Makefile
	awk '/^heap_insert\(/ { inside=1 } inside && /if \(cluster_shared_config$$/ { emit=1; count++ } \
	     emit { print } emit && /^\t}/ { exit } END { if (count != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_space_cache_delete.inc: $(top_srcdir)/src/backend/access/heap/heapam.c Makefile
	awk '/^heap_delete\(/ { inside=1 } inside && /if \(cluster_shared_config$$/ { emit=1; count++ } \
	     emit { print } emit && /^\t}/ { exit } END { if (count != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_space_cache_update.inc: $(top_srcdir)/src/backend/access/heap/heapam.c Makefile
	awk '/^heap_update\(/ { inside=1 } inside && /if \(cluster_shared_config && RelationIsPermanent/ { emit=1; count++ } \
	     emit { print } emit && /^\t}/ { exit } END { if (count != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_space_cache_allocation.inc: $(top_srcdir)/src/backend/access/heap/hio.c Makefile
	awk '/^RelationGetBufferForTuple\(/ { inside=1 } inside && /if \(cluster_shared_config$$/ { emit=1; count++ } \
	     emit { print } emit && /^\t}/ { exit } END { if (count != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_space_cache_hash.o: $(top_srcdir)/src/backend/utils/hash/dynahash.c
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections -c $< -o $@

test_cluster_space_hint_owners.inc: $(top_srcdir)/src/backend/access/heap/heapam_visibility.c Makefile
	awk '/^SetHintBits\(/ { print "static void"; emit=1; found++ } \
	     /^cluster_heap_stamp_released_xmax_invalid\(/ { print "void"; emit=1; found++ } \
	     /^HeapTupleSetHintBits\(/ { print "void"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } END { if (found != 3) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_space_hint_write_gate.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^cluster_bufmgr_(pcm_x_content_holder_write_permitted|block_write_permitted)\(/ { print "bool"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } END { if (found != 2) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_space_xmax_hint.inc: $(top_srcdir)/src/backend/access/heap/heapam.c Makefile
	awk '/^UpdateXmaxHintBits\(/ { print "static void"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } END { if (found != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_space_census_types.inc: $(top_srcdir)/src/backend/access/heap/heapam.c Makefile
	awk '/^typedef (struct|enum) ClusterHeapItlTerminal(Census|BatchApplyKind|BatchApplyResult)$$/ { emit=1; found++ } \
	     /^#define CLUSTER_HEAP_ITL_SLOT_BIT/ { print; macro++ } emit { print } \
	     /^} ClusterHeapItlTerminal(Census|BatchApplyKind|BatchApplyResult);/ { emit=0 } \
	     END { if (found != 3 || macro != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_space_census_mutation.inc: $(top_srcdir)/src/backend/access/heap/heapam.c Makefile
	awk '/^cluster_heap_itl_apply_terminal_census\(/ { inside=1 } \
	     inside && /^\tif \(!cluster_semantic_activation_recheck_r4_terminal_census/ { emit=1; found++ } \
	     emit && /^}/ { emit=inside=0; done++ } emit { print } \
	     END { if (found != 1 || done != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_space_fsm_hint.inc: $(top_srcdir)/src/backend/access/transam/xloginsert.c Makefile
	awk '/^XLogPageLSNForFullPageWrite\(/ { print "static inline XLogRecPtr"; emit=1; found++ } \
	     /^XLogSaveBufferForHint\(/ { print "XLogRecPtr"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } END { if (found != 2) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_space_fsm_truncate.inc: $(top_srcdir)/src/backend/storage/freespace/freespace.c Makefile
	awk '/^FreeSpaceMapPrepareTruncateRel\(/ { inside=1 } \
	     inside && /Prepare the optional rebuildable WAL component/ { emit=1; found++ } emit { print } \
	     emit && /END_CRIT_SECTION\(\);/ { emit=0; done++ } \
	     /^}/ { inside=0 } END { if (found != 1 || done != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_space_fsm_product.o: $(top_srcdir)/src/backend/storage/freespace/fsmpage.c
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections -c $< -o $@

test_cluster_space_cache: test_cluster_space_cache.c unit_test.h test_cluster_space_hint_owners.inc \
		test_cluster_space_hint_write_gate.inc $(top_srcdir)/src/include/cluster/cluster_pcm_x_bufmgr.h \
		test_cluster_space_xmax_hint.inc \
		test_cluster_space_fsm_hint.inc \
		test_cluster_space_fsm_truncate.inc test_cluster_space_fsm_product.o \
		test_cluster_space_census_types.inc test_cluster_space_census_mutation.inc \
		test_cluster_space_cache_insert.inc test_cluster_space_cache_delete.inc test_cluster_space_cache_allocation.inc \
		test_cluster_space_cache_update.inc test_cluster_btree_build_identity.inc \
		test_cluster_space_cache_hash.o test_cluster_space_storage_product.o \
		test_cluster_space_bufpage_product.o test_cluster_space_producer_product.o \
		test_cluster_space_cleanout_product.o \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< test_cluster_space_storage_product.o test_cluster_space_cache_hash.o \
		test_cluster_space_fsm_product.o \
		test_cluster_space_bufpage_product.o test_cluster_space_producer_product.o \
		test_cluster_space_cleanout_product.o \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) -o $@

test_cluster_space_cleanout_product.o: $(top_srcdir)/src/backend/cluster/cluster_itl_cleanout.c
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections -c $< -o $@

test_cluster_space_recovery_product.o: $(top_srcdir)/src/backend/cluster/cluster_space_recovery.c \
		$(top_srcdir)/src/include/cluster/cluster_grd.h \
        $(top_srcdir)/src/include/cluster/cluster_ges_handoff.h \
		$(top_srcdir)/src/include/cluster/cluster_hw.h \
		$(top_srcdir)/src/include/cluster/cluster_lock_acquire.h \
		$(top_srcdir)/src/include/cluster/cluster_page_stable_base.h \
		$(top_srcdir)/src/include/cluster/cluster_side_online_plan.h \
		$(top_srcdir)/src/include/cluster/cluster_space_recovery.h \
		$(top_srcdir)/src/include/cluster/cluster_thread_recovery_fabric.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -DUSE_CLUSTER_UNIT -ffunction-sections -fdata-sections -c $< -o $@

test_cluster_space_recovery_flush.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c
	awk '/^FlushBufferWithRecovery\(/ { print "static void"; emit=1; n++ } \
	     /^FlushOneBufferForSpaceRecovery\(/ { print "bool"; emit=1; n++ } \
	     emit { print } emit && /^}/ { emit=0 } END { if (n != 2) exit 1 }' $< > $@

test_cluster_page_data.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c $(top_srcdir)/src/backend/cluster/cluster_pcm_lock.c Makefile
	awk '/^cluster_bufmgr_pcm_x_retained_image_reuse_blocked_locked\(/ { print "static inline bool"; helper=1; h++ } \
	     helper { print; if ($$0 ~ /^}/) helper=0; next } \
	     /^\/\* PGRAC DATA receipt implementation/ { emit=1; n++ } \
	     emit && /^#endif/ { print; emit=0 } emit { print } \
	     END { if (n != 1 || h != 1 || emit || helper) exit 1 }' $< > $@
	awk '/^static ClusterPiVersionEvents pcm_pi_events;/ { emit=1 } \
	     /^cluster_pcm_pi_retire_image_conflict\(/ { last=1 } emit { print } \
	     last && /^}/ { end++; exit } END { if (!emit || end != 1) exit 1 }' $(word 2,$^) >> $@

# PGRAC: FlushBuffer wraps FlushBufferWithAttempt; declare and extract both.
test_cluster_page_flush.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk 'BEGIN { print "static void FlushBufferWithAttempt(BufferDesc *, SMgrRelation, IOObject, IOContext, volatile bool *);" } \
	     /^FlushBuffer\(/ || /^FlushBufferWithAttempt\(/ { print "static void"; emit=1; n++ } \
	     emit { print } emit && /^}/ { emit=0 } END { if (n != 2) exit 1 }' $< > $@

test_cluster_block_redeclare_scan.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^cluster_bufmgr_redeclare_scan_chunk\(/ { print "int"; emit=1; n++ } \
	     emit { print } emit && /^}/ { emit=0 } END { if (n != 1) exit 1 }' $< > $@

test_cluster_page_data_stable.o: $(top_srcdir)/src/backend/cluster/cluster_page_stable_base.c
	$(CC) $(CFLAGS) $(CPPFLAGS) -DUSE_CLUSTER_UNIT -ffunction-sections -fdata-sections -c $< -o $@

test_cluster_page_wal_product.o: $(top_srcdir)/src/backend/cluster/cluster_page_wal.c \
		$(top_srcdir)/src/include/cluster/cluster_page_wal.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections -c $< -o $@

test_cluster_page_wal_insert.inc: $(top_srcdir)/src/backend/access/transam/xloginsert.c Makefile
	awk '/^XLogInsert\(/ { print "XLogRecPtr"; emit=1; n++ } \
	     /^XLogResetInsertion\(/ || /^XLogRegisterBuffer\(/ || /^XLogRegisterBlock\(/ \
	       { print "void"; emit=1; n++ } \
	     /^XLogGetLastInsertRecord\(/ { print "bool"; emit=1; n++ } \
	     emit { print } emit && /^}/ { emit=0 } END { if (n != 5) exit 1 }' $< > $@

test_cluster_page_wal_image.inc: $(top_srcdir)/src/backend/cluster/cluster_gcs_block.c Makefile
	awk '/^gcs_block_resource_x_put_u32\(/ || /^gcs_block_resource_x_put_u64\(/ \
	       { print "static void"; emit=1; n++ } \
	     /^gcs_block_pcm_x_resource_x_dependency_crc\(/ { print "static uint32"; emit=1; n++ } \
	     /^gcs_block_pcm_x_resource_x_build_source_frames\(/ { print "static bool"; emit=1; n++ } \
	     emit { print } emit && /^}/ { emit=0 } END { if (n != 4) exit 1 }' $< > $@

test_cluster_page_wal_pregrant.inc: $(top_srcdir)/src/backend/cluster/cluster_gcs_block.c Makefile
	awk '/^[[:space:]]gcs_block_pcm_x_resource_x_install_target_image_exact\(/ { print "static ClusterPcmOwnResult"; emit=1; n++ } \
	     emit { print } emit && /^}/ { emit=0 } END { if (n != 1) exit 1 }' $< > $@

test_cluster_page_wal: test_cluster_page_wal.c unit_test.h test_cluster_page_wal_insert.inc \
		test_cluster_page_wal_pregrant.inc test_cluster_page_data_scn.inc \
		test_cluster_page_wal_image.inc test_cluster_pcm_checksum_owner.inc \
		$(top_builddir)/src/backend/storage/lmgr/s_lock.o \
		test_cluster_page_wal_product.o test_cluster_page_data_stable.o \
		$(CLUSTER_RESOURCE_X_IDENTITY_O) $(CLUSTER_RESOURCE_X_NODE_WIRE_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< test_cluster_page_wal_product.o test_cluster_page_data_stable.o \
		$(top_builddir)/src/backend/storage/lmgr/s_lock.o \
		$(CLUSTER_RESOURCE_X_IDENTITY_O) $(CLUSTER_RESOURCE_X_NODE_WIRE_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) \
		$(LDFLAGS) $(R4_RUNTIME_VIS_TEST_DEAD_STRIP) -lcrypto -lm -o $@

test_cluster_page_data_scn.inc: $(top_srcdir)/src/backend/cluster/cluster_scn.c Makefile
	awk '/^scn_(time|total)_cmp\(/ { print "int"; emit=1; n++ } \
	     emit { print } emit && /^}/ { emit=0 } END { if (n != 2) exit 1 }' $< > $@

# Run the complete managed identity read in its own PCM fixture process.
test_cluster_page_data_identity_space.inc: $(top_srcdir)/src/backend/cluster/cluster_space_storage.c Makefile
	awk '/^(space_namespace_capture|space_namespace|space_read_locked_identity|space_read_identity)\(/ {print "static bool"; emit=1; n++} \
		 /^space_read_identity_buffer\(/ {print "static Buffer"; emit=1; n++} \
		 /^cluster_space_relation_read_identity\(/ {print "bool"; emit=1; n++} \
		 emit {print} emit && /^}/ {emit=0} END {if (n != 6 || emit) exit 1}' $< > $@.tmp
	mv $@.tmp $@
test_cluster_page_data_identity_buffer.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^ReadBuffer_common\(/ {print "static Buffer"; emit=1; n++} \
		 /^ReadBufferWithoutRelcache\(/ {print "Buffer"; emit=1; n++} \
		 emit {print} emit && /^}/ {emit=0} END {if (n != 2 || emit) exit 1}' $< > $@.tmp
	mv $@.tmp $@
test_cluster_page_data_identity_driver: cluster_space_identity_read_driver.c test_cluster_native_resident_lock \
		test_cluster_native_resident_lock_fixture.inc test_cluster_page_data_identity_buffer.inc \
		test_cluster_page_data_identity_space.inc
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-DGCS_BLOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_gcs_block.c"' \
		-DPCM_LOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_pcm_lock.c"' \
		$< test_cluster_space_bufpage_product.o test_cluster_page_wal_product.o test_cluster_page_data_stable.o \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(CLUSTER_VERSION_O) \
		test_cluster_pcm_lock_clock_product.o $(CLUSTER_RESOURCE_X_IDENTITY_O) \
		$(CLUSTER_RESOURCE_X_NODE_WIRE_O) $(CLUSTER_PCM_OWN_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) -o $@
test_cluster_page_data test_cluster_pi_writeback test_cluster_sync_error test_cluster_pi_drop_storage test_cluster_abort_writer: test_cluster_page_data_identity_driver
clean distclean maintainer-clean: clean-page-data-identity-driver
.PHONY: clean-page-data-identity-driver
clean-page-data-identity-driver:
	rm -f test_cluster_page_data_identity_driver test_cluster_page_data_identity_space.inc test_cluster_page_data_identity_buffer.inc
test_cluster_page_data: test_cluster_page_data.c
test_cluster_abort_writer: test_cluster_abort_writer.c test_cluster_page_data.c test_cluster_abort_writer_flush.inc

test_cluster_abort_writer_flush.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk 'BEGIN { print "static int rlocator_comparator(const void *, const void *);" } \
	     /^#define[ \t]+RELS_BSEARCH_THRESHOLD/ { print; threshold++ } \
	     /^typedef struct SMgrSortArray/ { type=1; types++ } \
	     type { print; if ($$0 ~ /^} SMgrSortArray;/) type=0; next } \
	     /^cluster_bufmgr_should_pcm_track\(/ || /^cluster_bufmgr_pcm_aux_pin_admission_locked\(/ \
	       { print "static inline bool"; emit=1; helpers++ } \
	     /^rlocator_comparator\(/ { print "static int"; emit=1; compare++ } \
	     /^FlushRelationsAllBuffers\(/ { print "void"; emit=1; walk++ } \
	     /^cluster_bufmgr_flush_created_abort_v1\(/ { print "bool"; emit=1; finish++ } \
	     emit { print } emit && /^}/ { emit=0 } \
	     END { if (threshold != 1 || types != 1 || helpers != 2 || compare != 1 || walk != 1 || finish != 1 || emit || type) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
test_cluster_pi_drop_storage: test_cluster_pi_drop_storage.c test_cluster_page_data.c
test_cluster_page_data test_cluster_pi_writeback test_cluster_sync_error test_cluster_pi_drop_storage test_cluster_abort_writer: PI_WRITEBACK_CODEC_OBJS = $(CLUSTER_KO_O)
test_cluster_page_data test_cluster_sync_error test_cluster_pi_drop_storage test_cluster_abort_writer: $(CLUSTER_KO_O)
test_cluster_pi_writeback: test_cluster_pi_writeback_v2.inc $(CLUSTER_KO_O) $(CLUSTER_RESOURCE_X_NODE_WIRE_O) $(CLUSTER_RESOURCE_X_IDENTITY_O)
test_cluster_pi_writeback: PI_WRITEBACK_CODEC_OBJS += $(CLUSTER_RESOURCE_X_NODE_WIRE_O) $(CLUSTER_RESOURCE_X_IDENTITY_O)
test_cluster_pi_writeback: test_cluster_writeback_retained_sources.inc
test_cluster_writeback_retained_sources.inc: $(top_srcdir)/src/backend/cluster/cluster_wal_retained_cut.c
	awk '/^retained_complete_by\(/ { print "static void"; emit=1; n++ } \
	     /^retained_(own_floors|sources)\(/ { print "static bool"; emit=1; n++ } \
	     emit { print } emit && /^}/ { emit=0 } END { if (n != 3 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
test_cluster_pi_writeback: test_cluster_pi_writeback.c test_cluster_page_data.c \
		$(top_srcdir)/src/backend/cluster/cluster_pi_rebuild.c \
		$(top_srcdir)/src/include/cluster/cluster_pi_rebuild.h \
		$(top_srcdir)/src/backend/cluster/cluster_pi_writeback.c \
		$(top_srcdir)/src/backend/cluster/cluster_pi_data_wire.h
test_cluster_page_data test_cluster_pi_writeback test_cluster_sync_error test_cluster_pi_drop_storage test_cluster_abort_writer: unit_test.h test_cluster_page_data.inc test_cluster_page_data_scn.inc \
		test_cluster_block_redeclare_scan.inc \
		$(top_srcdir)/src/include/cluster/cluster_ko.h \
		$(top_srcdir)/src/include/cluster/cluster_pi_write.h \
		$(top_srcdir)/src/include/cluster/cluster_pi_writeback.h $(CLUSTER_WAL_CLAIM_O) \
		$(top_builddir)/src/backend/storage/lmgr/s_lock.o \
		test_cluster_page_flush.inc \
		test_cluster_space_recovery_flush.inc test_cluster_page_data_stable.o test_cluster_page_wal_product.o \
		$(CLUSTER_PAGE_ONLINE_PLAN_O) $(CLUSTER_PAGE_DETACHED_O) $(CLUSTER_RF_ROUTE_O) \
		$(CLUSTER_BLOCK_APPLY_O) test_cluster_space_bufpage_product.o xlogreader_fs.o \
		$(CLUSTER_UNIT_CRYPTOHASH_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a $(top_builddir)/src/common/libpgcommon.a \
		$(CLUSTER_UNIT_PORT_LIBS)
	$(CC) $(CFLAGS) $(CPPFLAGS) -DPAGE_DATA_IDENTITY_DRIVER='"$(CURDIR)/test_cluster_page_data_identity_driver"' $(srcdir)/$@.c test_cluster_page_data_stable.o test_cluster_page_wal_product.o $(CLUSTER_WAL_CLAIM_O) \
		$(PAGE_DATA_SPACE_OBJS) $(PI_WRITEBACK_CODEC_OBJS) \
		$(top_builddir)/src/backend/storage/lmgr/s_lock.o \
		$(CLUSTER_PAGE_ONLINE_PLAN_O) $(CLUSTER_PAGE_DETACHED_O) $(CLUSTER_RF_ROUTE_O) \
		$(CLUSTER_BLOCK_APPLY_O) test_cluster_space_bufpage_product.o xlogreader_fs.o \
		$(CLUSTER_UNIT_CRYPTOHASH_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a $(top_builddir)/src/common/libpgcommon.a \
		$(CLUSTER_UNIT_PORT_LIBS) \
		$(LDFLAGS) $(R4_RUNTIME_VIS_TEST_DEAD_STRIP) -lcrypto $(filter -llz4 -lzstd,$(LIBS)) -lm -o $@

# The SQL object-size seam must use its bound storage provider.
test_cluster_relation_size.inc: $(top_srcdir)/src/backend/utils/adt/dbsize.c Makefile
	awk '/^calculate_relation_size\(/ { print "static int64\n/* cppcheck-suppress constParameterPointer */"; emit=1; n++ } \
	     emit { print } emit && /^}/ { emit=0 } END { if (n != 1 || emit) exit 1 }' $< > $@

test_cluster_relation_size: test_cluster_relation_size.c test_cluster_relation_size.inc unit_test.h $(CLUSTER_UNIT_PORT_LIBS)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_UNIT_PORT_LIBS) $(LDFLAGS) -o $@

# Keep the native sync policy and the exact queue-full/provider boundaries.
test_cluster_data_sync_policy.inc: $(top_srcdir)/src/backend/storage/file/fd.c Makefile
	awk 'BEGIN { print "#include \"storage/fd.h\"\nbool data_sync_retry = false;" } \
	     /^data_sync_elevel\(/ { print "int"; emit=1; n++ } \
	     emit { print } emit && /^}/ { emit=0 } END { if (n != 1 || emit) exit 1 }' $< > $@

test_cluster_sync_providers.inc: $(top_srcdir)/src/backend/cluster/storage/cluster_shared_fs_local.c \
		$(top_srcdir)/src/backend/cluster/storage/cluster_shared_fs_sharedfs.c \
		$(top_srcdir)/src/backend/cluster/storage/cluster_shared_fs_block_device.c Makefile
	awk '/^cluster_shared_fs_(local|sharedfs|block_device)_immedsync\(/ { print "static void"; emit=1; n++ } \
	     /^cluster_shared_fs_(local|sharedfs|block_device)_barrier_sync\(/ { print "static int"; emit=1; n++ } \
	     /^cluster_shared_fs_(local|sharedfs)_write\(/ || /^raw_device_sync\(/ { print "static int"; emit=1; n++ } \
	     emit { print } emit && /^}/ { emit=0 } END { if (n != 9 || emit) exit 1 }' $(filter %.c,$^) > $@

test_cluster_sync_dispatch.inc: $(top_srcdir)/src/backend/cluster/storage/cluster_shared_fs.c Makefile
	awk '/^cluster_shared_fs_(write|barrier_sync)\(/ { print "int"; emit=1; n++ } \
	     /^cluster_shared_fs_immedsync\(/ { print "void"; emit=1; n++ } \
	     emit { print } emit && /^}/ { emit=0 } END { if (n != 3 || emit) exit 1 }' $< > $@

test_cluster_sync_smgr.inc: $(top_srcdir)/src/backend/cluster/storage/cluster_smgr.c Makefile
	awk '/^cluster_smgr_begin_write_io\(/ { print "static void"; emit=1 } \
	     /^cluster_smgr_(init_filetag|register_dirty)\(/ { print "static void"; emit=1; n++ } \
	     /^cluster_smgr_write\(/ { print "void"; emit=1; n++ } \
	     /^cluster_smgr_writeback\(/ { print "void"; emit=1; n++ } \
	     /^cluster_smgr_immedsync\(/ { print "void"; emit=1; n++ } \
	     /^cluster_smgr_syncfiletag\(/ { print "int"; emit=1; n++ } \
	     emit { print } emit && /^}/ { emit=0 } END { if (n != 6 || emit) exit 1 }' $< > $@

test_cluster_sync_error: test_cluster_sync_error.c test_cluster_page_data.c \
		test_cluster_data_sync_policy.inc test_cluster_sync_providers.inc test_cluster_sync_dispatch.inc test_cluster_sync_smgr.inc
test_cluster_shared_fs test_cluster_smgr test_cluster_shared_fs_sharedfs test_cluster_shared_fs_block_device test_cluster_shared_fs_drop: test_cluster_data_sync_policy.inc

test_cluster_space_recovery: test_cluster_space_recovery.c unit_test.h test_cluster_space_recovery_flush.inc \
		test_cluster_space_recovery_product.o test_cluster_space_storage_product.o $(CLUSTER_HW_O) $(CLUSTER_UNIT_CRYPTOHASH_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< test_cluster_space_recovery_product.o test_cluster_space_storage_product.o $(CLUSTER_HW_O) \
		$(CLUSTER_SIDE_ONLINE_PLAN_TEST_O) $(CLUSTER_SIDE_XACT_O) $(SIDE_XACT_XACTDESC_O) \
		$(CLUSTER_REMOTE_XACT_IDENTITY_O) \
		$(SIDE_XACT_TT_2PC_RECORD_O) test_cluster_side_xact_undo_product.o \
		$(CLUSTER_SIDE_ROUTE_O) $(CLUSTER_RF_ROUTE_O) \
		$(CLUSTER_UNIT_CRYPTOHASH_O) $(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) \
		$(LDFLAGS) $(R4_RUNTIME_VIS_TEST_DEAD_STRIP) -lcrypto -o $@

test_cluster_space_storage_product.o: $(top_srcdir)/src/backend/cluster/cluster_space_storage.c \
		$(top_srcdir)/src/include/cluster/cluster_space_storage.h \
		$(top_srcdir)/src/include/cluster/cluster_grd.h \
        $(top_srcdir)/src/include/cluster/cluster_ges_handoff.h \
		$(top_srcdir)/src/include/cluster/cluster_hw.h \
		$(top_srcdir)/src/include/cluster/cluster_lock_acquire.h \
		$(top_srcdir)/src/include/cluster/cluster_space_storage.h \
		$(top_srcdir)/src/include/cluster/cluster_page_wal.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections -c $< -o $@

test_cluster_space_producer_product.o: $(top_srcdir)/src/backend/cluster/cluster_page_producer.c
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections -c $< -o $@

# PGRAC: native generic producer, with only buffer/WAL I/O replaced by fixtures.
test_cluster_generic_product.o: $(top_srcdir)/src/backend/access/transam/generic_xlog.c
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections -c $< -o $@

test_cluster_generic_redo: test_cluster_generic_redo.c unit_test.h \
		test_cluster_typed_redo_reader.inc test_cluster_page_cold_redo_product.o \
		test_cluster_generic_product.o test_cluster_vm_redo_reader.o \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< test_cluster_generic_product.o test_cluster_vm_redo_reader.o \
		test_cluster_page_cold_redo_product.o \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(LDFLAGS) $(filter-out -lpgcommon -lpgport,$(LIBS)) -o $@

test_cluster_generic_version: test_cluster_generic_version.c unit_test.h \
		test_cluster_generic_product.o test_cluster_space_storage_product.o test_cluster_space_producer_product.o \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< test_cluster_generic_product.o \
		test_cluster_space_storage_product.o test_cluster_space_producer_product.o \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) -o $@

test_cluster_space_copy_buffer.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^RelationCopyStorageUsingBuffer\(/ { print "static void"; emit=1; count++ } \
	     emit { print } /^}/ { emit=0 } END { if (count != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_space_copy_create.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^CreateAndCopyRelationData\(/ { print "void"; emit=1; count++ } \
	     emit { print } /^}/ { emit=0 } END { if (count != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_space_copy_version: test_cluster_space_copy_version.c test_cluster_space_copy_buffer.inc \
		test_cluster_space_copy_create.inc test_cluster_space_copy_index.inc \
		test_cluster_space_copy_heap.inc test_cluster_heap_extend_page.inc unit_test.h \
		test_cluster_page_wal_product.o test_cluster_page_data_stable.o $(top_builddir)/src/backend/storage/lmgr/s_lock.o \
		test_cluster_space_copy_catalog_product.o test_cluster_space_storage_product.o test_cluster_space_producer_product.o \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< test_cluster_space_copy_catalog_product.o \
		test_cluster_page_wal_product.o test_cluster_page_data_stable.o $(top_builddir)/src/backend/storage/lmgr/s_lock.o \
		test_cluster_space_storage_product.o test_cluster_space_producer_product.o \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) -lm -o $@

test_cluster_space_copy_catalog_product.o: $(top_srcdir)/src/backend/catalog/storage.c
	$(CC) $(CFLAGS) $(CPPFLAGS) -Dcluster_space_reserve_exact=fixture_copy_reserve \
		-ffunction-sections -fdata-sections -c $< -o $@

test_cluster_space_smgrdesc_product.o: $(top_srcdir)/src/backend/access/rmgrdesc/smgrdesc.c
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections -c $< -o $@

# PGRAC: retain the real allocation/free calls made by truncate preparation.
# Invalid-page bookkeeping remains an I/O boundary fixture in this test.
test_cluster_space_xlogutils_product.o: $(top_srcdir)/src/backend/access/transam/xlogutils.c
	$(CC) $(CFLAGS) $(CPPFLAGS) -DXLogTruncateRelation=space_unused_XLogTruncateRelation \
		-ffunction-sections -fdata-sections -c $< -o $@

# PGRAC: execute the original static classifier, with no test branch in it.
test_cluster_space_recovery_route.inc: $(top_srcdir)/src/backend/access/transam/xlogrecovery.c Makefile
	awk '/^cluster_record_apply_class\(/ { print "static ClusterRecoveryRecordClass"; emit=1; count++ } \
	     emit { print } /^}/ { emit=0 } END { if (count != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_space_recovery_route: test_cluster_space_recovery_route.c test_cluster_space_recovery_route.inc unit_test.h \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

test_cluster_space_commit.inc: $(top_srcdir)/src/backend/access/transam/xact.c Makefile
	awk '/^RecordTransactionCommit\(/ { inside=1 } \
	     inside && /^\t\tif \(cluster_shared_config && nrels > 0\)/ { print "#ifdef USE_PGRAC_CLUSTER"; emit=1; parts++ } \
	     emit && /^\t\tif \(replorigin\)/ { emit=0 } \
	     inside && /^\tif \(\(wrote_xlog && markXidCommitted &&/ { emit=1; parts++ } \
	     emit && /^\t\/\* Compute latestXid/ { emit=0; done++ } \
	     emit { print } /^}/ { inside=0 } END { if (parts != 2 || done != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_space_commit_redo.inc: $(top_srcdir)/src/backend/access/transam/xact.c Makefile
	awk '/^xact_redo_commit\(/ { inside=1 } \
	     inside && /^\tAssert\(TransactionIdIsValid\(xid\)\);/ { emit=1; found++ } \
	     emit && /^\tcluster_scn_recovery_replay_observe/ { print "#endif"; emit=0; done++ } \
	     emit { print } /^}/ { inside=0 } END { if (found != 1 || done != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_space_commit_emit.inc: $(top_srcdir)/src/backend/access/transam/xact.c Makefile
	awk '/^XactLogCommitRecord\(/ { print "XLogRecPtr"; emit=1; found++ } \
	     emit { print } emit && /^}/ { emit=0; done++ } \
	     END { if (found != 1 || done != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_storage_delete_gate.inc: $(top_srcdir)/src/backend/catalog/dependency.c Makefile
	awk '/^typedef struct$$/ && !extra_done { emit=1 } \
	     /^} ObjectAddressExtra;/ { extra_done=1; print; emit=0; next } \
	     /^#define DEPFLAG_/ { print } \
	     /^struct ObjectAddresses$$/ { emit=1 } \
	     /^deleteObjectsInList\(/ { print "static void"; emit=1; found++ } \
	     emit { print } /^};/ || /^}/ { emit=0 } \
	     END { if (found != 1 || !extra_done || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_storage_truncate_gate.inc: $(top_srcdir)/src/backend/commands/tablecmds.c Makefile
	awk '/^ExecuteTruncateGuts\(/ { print "void"; emit=1; found++ } \
	     emit && /^#ifdef USE_ASSERT_CHECKING/ { print "truncate_preflight_exits++; }"; emit=0; done++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (found != 1 || done != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

# Execute the original per-relation storage loop, after trigger/preflight work.
# Catalog replacement, TOAST opening and index rebuild are fixture boundaries.
test_cluster_storage_truncate_apply.inc: $(top_srcdir)/src/backend/commands/tablecmds.c Makefile
	awk '/^typedef struct ForeignTruncateInfo$$/ { type=1; types++ } \
	     type { print } /^} ForeignTruncateInfo;/ { type=0 } \
	     /^ExecuteTruncateGuts\(/ { inside=1 } \
	     inside && /^\tmySubid = GetCurrentSubTransactionId\(\);/ \
	     { print "static void execute_truncate_storage_fixture(List *rels) { HTAB *ft_htab = NULL; SubTransactionId mySubid; ListCell *cell;"; emit=1; found++ } \
	     emit && /^\t\/\* Now go through the hash table, and truncate foreign tables \*\// \
	     { print "UT_ASSERT(ft_htab == NULL); }"; emit=0; done++ } \
	     emit { print } /^}/ { inside=0 } \
	     END { if (types != 1 || found != 1 || done != 1 || type || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_storage_owned_gate.inc: $(top_srcdir)/src/backend/catalog/pg_shdepend.c Makefile
	awk '/^shdepDropOwnedInternal\(/ { print "static void"; emit=1; found++ } \
	     /^shdep(CheckOwnedStorageDrop|DropOwned)\(/ { print "void"; emit=1; found++ } \
	     emit { print } emit && /^}/ { emit=0; done++ } \
	     END { if (found != 3 || done != 3 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_storage_pending_types.inc: $(top_srcdir)/src/backend/catalog/storage.c Makefile
	awk '/^typedef struct PendingRelDelete/ { emit=1; found++ } \
	     emit { print } /^} PendingRelDelete;/ { emit=0; done++ } \
	     END { if (found != 1 || done != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_storage_xact_types.inc: $(top_srcdir)/src/backend/access/transam/xact.c Makefile
	awk '/^typedef enum TBlockState/ { emit=1; found++ } emit { print } /^} TBlockState;/ { emit=0; done++ } END { if (found != 1 || done != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_storage_xact_gate.inc: $(top_srcdir)/src/backend/access/transam/xact.c Makefile
	awk '/^(IsTransactionBlock|IsInTransactionBlock|PreventInTransactionBlock)\(/ { print ($$0 ~ /^Prevent/ ? "void" : "bool"); emit=1; found++ } emit { print } emit && /^}/ { emit=0; done++ } END { if (found != 3 || done != 3 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_space_storage test_cluster_space_token_clock test_cluster_storage_subtransaction test_cluster_space_committed_drop test_cluster_storage_abort_writeback: test_cluster_storage_xact_types.inc test_cluster_storage_xact_gate.inc test_cluster_storage_pending_types.inc

test_cluster_space_token_clock: $(CLUSTER_SCN_O)

test_cluster_storage_subtransaction: test_cluster_storage_delete_gate.inc test_cluster_storage_truncate_gate.inc test_cluster_storage_truncate_apply.inc test_cluster_storage_owned_gate.inc $(top_srcdir)/src/backend/nodes/list.c

test_cluster_space_storage test_cluster_space_token_clock test_cluster_storage_subtransaction test_cluster_space_committed_drop test_cluster_storage_abort_writeback: %: %.c test_cluster_space_storage.c test_cluster_space_commit.inc test_cluster_space_commit_redo.inc test_cluster_space_commit_emit.inc unit_test.h test_cluster_space_catalog_product.o test_cluster_space_smgrdesc_product.o test_cluster_side_xact_xactdesc.o \
		$(top_builddir)/src/backend/storage/page/checksum.o \
		test_cluster_space_xlogutils_product.o \
		test_cluster_space_storage_product.o test_cluster_space_producer_product.o $(CLUSTER_HW_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS)
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections $< \
		test_cluster_space_storage_product.o test_cluster_space_producer_product.o \
		test_cluster_space_catalog_product.o test_cluster_space_smgrdesc_product.o \
		$(top_builddir)/src/backend/storage/page/checksum.o \
		test_cluster_space_xlogutils_product.o test_cluster_side_xact_xactdesc.o $(CLUSTER_HW_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) \
		$(filter $(CLUSTER_SCN_O),$^) $(R4_RUNTIME_VIS_TEST_DEAD_STRIP) -o $@

# Execute the real extension caller through its allocation decision; physical
# extension after this point remains the native buffer/I/O implementation.
test_cluster_space_extend.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^ExtendBufferedRelSharedInternal\(/ { print "static BlockNumber"; emit=1; found++ } \
	     emit { print } emit && /^\tfirst_block = smgrnblocks\(bmr.smgr, fork\);/ \
	     { print "\t*extended_by = extend_by; return first_block; }"; emit=0; done++ } \
	     END { if (found != 1 || done != 1) exit 1 }' $< > $@.tmp
	awk '/^ExtendBufferedRelShared\(/ { print "static BlockNumber"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } END { if (found != 1 || emit) exit 1 }' $< >> $@.tmp
	mv $@.tmp $@

test_cluster_space_extend_finish.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^ExtendBufferedRelSharedInternal\(/ { inside=1 } \
	     inside && /^\t\/\* Set BM_VALID, terminate IO, and wake up any waiters \*\// { emit=1; found++ } \
	     emit && /^\tpgBufferUsage.shared_blks_written/ { emit=0; done++ } \
	     emit { print } /^}/ { inside=0 } \
	     END { if (found != 1 || done != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_space_extend_resize.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^ExtendBufferedRelShared(Internal)?\(/ { inside=1 } \
	     inside && /^\tif \(extend_upto != InvalidBlockNumber\)/ { emit=1; found++ } \
	     emit { print } emit && /^\t}/ { emit=0; done++ } /^}/ { inside=0 } \
	     END { if (found != 1 || done != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_space_extend_zero.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^ExtendBufferedRelSharedInternal\(/ { inside=1 } \
	     inside && /^\tsmgrzeroextend\(bmr.smgr, fork, first_block, extend_by, false\);/ { emit=1; found++ } \
	     emit { print } emit && /^#endif/ { emit=0; done++ } /^}/ { inside=0 } \
	     END { if (found != 1 || done != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_space_extend_handoff.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^ExtendBufferedRelSharedInternal\(/ { inside=1 } \
	     inside && /^\tif \(ko_scoped && preheld_ko_serial == 0\) \{/ { emit=1; found++ } \
	     emit { print } emit && /^\t}/ { emit=0; done++ } /^}/ { inside=0 } \
	     END { if (found != 1 || done != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_space_extend_g6.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^typedef enum (PinBufferLookupResult|ClusterBufmgrPcmDirectInitArmResult)/ { emit=1; found++ } \
	     /^cluster_(pcm_own_snapshot_(post_state_locked|locked)|bufmgr_pcm_x_retained_image_locked|bufmgr_wait_native_slot|bufmgr_extend_check_collision_locked|pcm_own_fence_matches_locked|bufmgr_pcm_own_begin_x_reservation|bufmgr_pcm_own_abort_n_revoke|pcm_own_abort_grant_reservation|pcm_own_finish_grant_reservation|pcm_own_abort_grant_after_master_rollback|pcm_own_finish_grant_or_rollback|pcm_own_report_bump_failure|bufmgr_pcm_(direct_init_(snapshot_locked|report_failure)|arm_direct_init))\(/ { print previous; emit=1; found++ } \
	     /^cluster_bufmgr_pcm_own_wake_waiters\(/ { print previous; emit=1; found++ } \
	     /^ExtendBufferedRelShared(Internal)?\(/ { print previous; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } { previous=$$0 } \
	     END { if (found != 21 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_space_lazy_fork.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^ExtendBufferedRelTo\(/ { print "Buffer"; emit=1; count++ } \
	     emit { print } /^}/ { emit=0 } END { if (count != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_space_lazy_fork: test_cluster_space_lazy_fork.c test_cluster_space_lazy_fork.inc unit_test.h $(CLUSTER_UNIT_PORT_LIBS)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_UNIT_PORT_LIBS) -o $@

test_cluster_space_extend: test_cluster_space_extend.c test_cluster_space_extend_g6.h test_cluster_space_extend_g6.inc test_cluster_space_extend.inc test_cluster_space_extend_finish.inc test_cluster_space_extend_resize.inc test_cluster_space_extend_zero.inc test_cluster_space_extend_handoff.inc unit_test.h $(CLUSTER_HW_O) $(CLUSTER_PCM_OWN_O) $(CLUSTER_PCM_DIRECT_INIT_O) $(CLUSTER_UNIT_PORT_LIBS)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_HW_O) $(CLUSTER_PCM_OWN_O) $(CLUSTER_PCM_DIRECT_INIT_O) $(CLUSTER_UNIT_PORT_LIBS) \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) -o $@

# PGRAC: the three native relation-copy callers, no copied fork-loop policy.
test_cluster_space_copy_heap.inc: $(top_srcdir)/src/backend/access/heap/heapam_handler.c Makefile
	awk '/^heapam_relation_copy_data\(/ { print "static void"; emit=1; count++ } \
	     emit { print } /^}/ { emit=0 } END { if (count != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_space_copy_index.inc: $(top_srcdir)/src/backend/commands/tablecmds.c Makefile
	awk '/^index_copy_data\(/ { print "static void"; emit=1; count++ } \
	     emit { print } /^}/ { emit=0 } END { if (count != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_space_copy_database.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^CreateAndCopyRelationData\(/ { print "void"; emit=1; count++ } \
	     emit { print } /^}/ { emit=0 } END { if (count != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_space_copy: test_cluster_space_copy.c test_cluster_space_copy_heap.inc \
		test_cluster_space_copy_index.inc test_cluster_space_copy_database.inc unit_test.h $(CLUSTER_UNIT_PORT_LIBS)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_UNIT_PORT_LIBS) -o $@

test_cluster_space_tableam_product.o: $(top_srcdir)/src/backend/access/table/tableam.c
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections -c $< -o $@

test_cluster_space_table_size: test_cluster_space_table_size.c unit_test.h \
		test_cluster_space_tableam_product.o $(CLUSTER_UNIT_PORT_LIBS)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< test_cluster_space_tableam_product.o \
		$(CLUSTER_UNIT_PORT_LIBS) $(R4_RUNTIME_VIS_TEST_DEAD_STRIP) -o $@

$(CLUSTER_PAGE_PRODUCER_O): \
		$(top_srcdir)/src/backend/cluster/cluster_page_producer.c \
		$(top_srcdir)/src/include/cluster/cluster_page_producer.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -DUSE_CLUSTER_UNIT -c $< -o $@

test_cluster_page_producer: test_cluster_page_producer.c unit_test.h \
		$(CLUSTER_PAGE_PRODUCER_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) -DUSE_CLUSTER_UNIT $< \
		$(CLUSTER_PAGE_PRODUCER_O) \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

CLUSTER_PAGE_ANCHOR_CACHE_O = \
		$(top_builddir)/src/backend/cluster/cluster_page_anchor_cache.o
CLUSTER_PAGE_STABLE_BASE_O = cluster_page_stable_base_test.o

$(CLUSTER_PAGE_ANCHOR_CACHE_O): \
		$(top_srcdir)/src/backend/cluster/cluster_page_anchor_cache.c \
		$(top_srcdir)/src/include/cluster/cluster_page_anchor_cache.h
	$(MAKE) -C $(top_builddir)/src/backend/cluster cluster_page_anchor_cache.o

test_cluster_page_anchor_cache: test_cluster_page_anchor_cache.c unit_test.h \
		$(CLUSTER_PAGE_ANCHOR_CACHE_O) $(CLUSTER_PAGE_STABLE_BASE_O) \
		xlogreader_fs.o
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_PAGE_ANCHOR_CACHE_O) $(CLUSTER_PAGE_STABLE_BASE_O) \
		xlogreader_fs.o $(top_builddir)/src/common/libpgcommon.a \
		$(CLUSTER_UNIT_PORT_LIBS) $(LDFLAGS) \
		-lssl -lcrypto $(filter -llz4 -lzstd,$(LIBS)) -o $@
$(CLUSTER_PAGE_STABLE_BASE_O): \
		$(top_srcdir)/src/backend/cluster/cluster_page_stable_base.c \
		$(top_srcdir)/src/include/cluster/cluster_page_stable_base.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -DUSE_CLUSTER_UNIT -c $< -o $@

test_cluster_page_stable_base: test_cluster_page_stable_base.c unit_test.h \
		$(CLUSTER_PAGE_STABLE_BASE_O) xlogreader_fs.o \
		cluster_thread_recovery_authority_test.o $(CLUSTER_PAGE_AUTHORITY_O) $(CLUSTER_PAGE_GUARD_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) -DUSE_CLUSTER_UNIT $< \
		$(CLUSTER_PAGE_STABLE_BASE_O) xlogreader_fs.o \
		cluster_thread_recovery_authority_test.o $(CLUSTER_PAGE_AUTHORITY_O) $(CLUSTER_PAGE_GUARD_O) \
		$(top_builddir)/src/common/libpgcommon.a \
		$(CLUSTER_UNIT_PORT_LIBS) $(LDFLAGS) \
		-lssl -lcrypto $(filter -llz4 -lzstd,$(LIBS)) -o $@

CLUSTER_PAGE_VERSION_O = $(top_builddir)/src/backend/cluster/cluster_page_version.o
test_cluster_page_version: test_cluster_page_version.c unit_test.h \
		$(CLUSTER_PAGE_VERSION_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_PAGE_VERSION_O) \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# RF-PAGE PGDEL-02: rmgr census (closed-table row assignment + t/256
# differential-evidence state), census -> classifier wiring, and the
# §3.1 hints decoder (identity + record-side facts; no version judgement).
# Links cluster_page_rmgr.o + cluster_page_version.o; the fabricator
# constructs a minimal XLogReaderState, so no backend objects are needed.
CLUSTER_PAGE_RMGR_O = $(top_builddir)/src/backend/cluster/cluster_page_rmgr.o
test_cluster_page_rmgr: test_cluster_page_rmgr.c unit_test.h \
		$(CLUSTER_PAGE_RMGR_O) $(CLUSTER_PAGE_VERSION_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_PAGE_RMGR_O) $(CLUSTER_PAGE_VERSION_O) \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# RF-PAGE PGDEL-03: §4.1 recovery-action table, §3.5 per-block state
# machine (adjacent advance only) and §8.1 dispatcher verdict.  Pure
# in-memory layer.
CLUSTER_PAGE_RECOVERY_O = $(top_builddir)/src/backend/cluster/cluster_page_recovery.o
test_cluster_page_recovery: test_cluster_page_recovery.c unit_test.h \
		$(CLUSTER_PAGE_RECOVERY_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_PAGE_RECOVERY_O) \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# RF-PAGE PGDEL-04: CURRENT/PI/STORAGE provenance validators (§5.2/5.3/
# 5.4 conjunctions) + §5.5/§6.2 source selection.  Pure judgement over
# caller-declared typed facts.
CLUSTER_PAGE_SOURCE_O = $(top_builddir)/src/backend/cluster/cluster_page_source.o
test_cluster_page_source: test_cluster_page_source.c unit_test.h \
		$(CLUSTER_PAGE_SOURCE_O) $(CLUSTER_PAGE_VERSION_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_PAGE_SOURCE_O) $(CLUSTER_PAGE_VERSION_O) \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# RF-PAGE PGDEL-05: in-memory per-block recovery set + §6.3 contributor
# closure + §3.3 shape-2 chain skip.  Pure judgement over the ordered
# contributor list.
CLUSTER_PAGE_SET_O = $(top_builddir)/src/backend/cluster/cluster_page_set.o
test_cluster_page_set: test_cluster_page_set.c unit_test.h \
		$(CLUSTER_PAGE_SET_O) $(CLUSTER_PAGE_VERSION_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_PAGE_SET_O) $(CLUSTER_PAGE_VERSION_O) \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# RF-PAGE PGDEL-06: §7.1 mutation admission, §7.2 sequence-step gates,
# §7.6 stable-base STOP (permanent RED) and §7.7 crash-matrix verdicts.
# Judgement-only layer; links the recovery state machine too.
CLUSTER_PAGE_APPLY_O = $(top_builddir)/src/backend/cluster/cluster_page_apply.o
test_cluster_page_apply: test_cluster_page_apply.c unit_test.h \
		$(CLUSTER_PAGE_APPLY_O) $(CLUSTER_PAGE_RECOVERY_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_PAGE_APPLY_O) $(CLUSTER_PAGE_RECOVERY_O) \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# RF-PAGE PGDEL-07: §7.4 FND-10 per-resource handoff judgement + PL-12
# retention denial.  Judgement-only; links the apply layer for the
# ClusterPageProof type.
CLUSTER_PAGE_HANDOFF_O = $(top_builddir)/src/backend/cluster/cluster_page_handoff.o
test_cluster_page_handoff: test_cluster_page_handoff.c unit_test.h \
		$(CLUSTER_PAGE_HANDOFF_O) $(CLUSTER_PAGE_APPLY_O) $(CLUSTER_PAGE_RECOVERY_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_PAGE_HANDOFF_O) $(CLUSTER_PAGE_APPLY_O) \
		$(CLUSTER_PAGE_RECOVERY_O) \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# RF-PAGE PGDEL-08: §9.1 recovery-only counters (G2-classified),
# vocabulary table and §9.3 attempt dump.  GetCurrentTimestamp comes
# from the port library; no backend objects needed.
CLUSTER_PAGE_STATS_O = $(top_builddir)/src/backend/cluster/cluster_page_stats.o
test_cluster_page_stats: test_cluster_page_stats.c unit_test.h \
		$(CLUSTER_PAGE_STATS_O) $(CLUSTER_PAGE_VERSION_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_PAGE_STATS_O) $(CLUSTER_PAGE_VERSION_O) \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# RF-PAGE PGDEL-09: PU matrix + unit-level PL face over the delivered
# semantic layers (classifier/decide/closure/source/handoff/crash matrix).
CLUSTER_PAGE_MATRIX_LIBS = $(CLUSTER_PAGE_APPLY_O) $(CLUSTER_PAGE_HANDOFF_O) \
		$(CLUSTER_PAGE_RECOVERY_O) $(CLUSTER_PAGE_SET_O) $(CLUSTER_PAGE_SOURCE_O) \
		$(CLUSTER_PAGE_VERSION_O)
test_cluster_page_recovery_matrix: test_cluster_page_recovery_matrix.c unit_test.h \
		$(CLUSTER_PAGE_MATRIX_LIBS)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_PAGE_MATRIX_LIBS) \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# RF-PAGE PGDEL-10: ABI-baseline guards (page header / WAL record header /
# buffer tag / relfilelocator sizes frozen at the PGRAC HEAD baseline).
test_cluster_page_abi: test_cluster_page_abi.c unit_test.h
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# RF-SIDE D-SIDE-06/07/08: RF-PAGE integration verdict, per-resource
# readiness, retention proof exporter.  Links the page version layer.
CLUSTER_SIDE_RECOVERY_O = $(top_builddir)/src/backend/cluster/cluster_side_recovery.o
test_cluster_side_recovery: test_cluster_side_recovery.c unit_test.h \
		$(CLUSTER_SIDE_RECOVERY_O) $(CLUSTER_PAGE_VERSION_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_SIDE_RECOVERY_O) $(CLUSTER_PAGE_VERSION_O) \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# RF-SIDE D-SIDE-01: total route registry (§3.2 matrix) + §2.1 verdicts.
CLUSTER_SIDE_ROUTE_O = test_cluster_unit_gc_cluster_side_route.o
test_cluster_side_route: test_cluster_side_route.c unit_test.h \
		$(CLUSTER_SIDE_ROUTE_O) $(CLUSTER_RF_ROUTE_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_SIDE_ROUTE_O) $(CLUSTER_RF_ROUTE_O) \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# RF-SIDE D-SIDE-02: TT/undo decode + preflight primitives (single
# parser; malformed/unknown -> BLOCKED pre-mutation).
CLUSTER_SIDE_UNDO_O = test_cluster_side_xact_undo_product.o

# Use the original transition tables, never mock their decisions in typed
# header preparation tests. The extracted functions retain their real bodies.
test_cluster_undo_tt_transition.inc: $(top_srcdir)/src/backend/cluster/cluster_tt_durable.c Makefile
	awk 'BEGIN { print "#include \"postgres.h\""; print "#include \"cluster/cluster_tt_durable.h\""; \
	             print "#include \"cluster/cluster_uba.h\"" } \
	     /^cluster_tt_durable_redo_decide\(/ { print "ClusterTTRedoDecision"; emit=1; found++ } \
	     /^cluster_tt_active_transition_decide\(/ { print "ClusterTTActiveTransitionDecision"; emit=1; found++ } \
	     /^cluster_tt_terminal_transition_decide\(/ { print "ClusterTTTerminalTransitionDecision"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } END { if (found != 3) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
test_cluster_undo_producer_owner.inc: $(top_srcdir)/src/backend/cluster/storage/cluster_undo_xlog.c Makefile
	awk '/^(cluster_undo_emit_[a-z_]+|cluster_hw_emit_reserve|cluster_undo_xlog_insert_tt_ctrc_release)\(/ \
	     { print "XLogRecPtr"; emit=1; found++ } emit { print } /^}/ { emit=0 } \
	     END { if (found != 12) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_undo_block_native.inc: $(top_srcdir)/src/backend/cluster/storage/cluster_undo_xlog.c Makefile
	awk '/^cluster_undo_redo_block_write\(/ { print "static void"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } END { if (found != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_undo_lifecycle_native.inc: $(top_srcdir)/src/backend/cluster/storage/cluster_undo_xlog.c Makefile
	awk '/^cluster_undo_redo_segment_(init|recycle|reuse)\(/ { print "static void"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } END { if (found != 3) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_undo_bind_native.inc: $(top_srcdir)/src/backend/cluster/storage/cluster_undo_xlog.c Makefile
	awk '/^cluster_tt_durable_redo_(bind_slot|stamp_slot|stamp_slot_exact)\(/ { print "void"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } END { if (found != 3) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_undo_header_identity.inc: $(top_srcdir)/src/backend/cluster/storage/cluster_undo_alloc.c Makefile
	awk '/^cluster_undo_segment_header_identity_ok\(/ { print "bool"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } END { if (found != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_undo_path_native.inc: $(top_srcdir)/src/backend/cluster/storage/cluster_undo_alloc.c Makefile
	awk '/^cluster_undo_path_resolve\(/ { print "int"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } END { if (found != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_undo_fd_native.inc: $(top_srcdir)/src/backend/cluster/storage/cluster_undo_smgr.c Makefile
	awk '/^(fd_cache_close|cluster_undo_smgr_fd_cache_reset)\(/ { print "void"; emit=1; found++ } \
	     /^get_segment_fd\(/ { print "static int"; emit=1; found++ } \
	     /^cluster_undo_smgr_fsync_segment_file\(/ { print "bool"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } END { if (found != 4) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_undo_dir_native.inc: $(top_srcdir)/src/backend/cluster/storage/cluster_undo_xlog.c Makefile
	awk '/^ensure_undo_instance_subdir\(/ { print "static void"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } END { if (found != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_undo_recovery_product.o: $(top_srcdir)/src/backend/cluster/cluster_undo_recovery.c \
		$(top_srcdir)/src/include/cluster/cluster_undo_recovery.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections -c $< -o $@

test_cluster_undo_recovery: test_cluster_undo_recovery.c unit_test.h \
		test_cluster_undo_path_native.inc test_cluster_undo_fd_native.inc test_cluster_undo_dir_native.inc \
		test_cluster_undo_recovery_product.o \
		$(top_builddir)/src/backend/cluster/cluster_undo_gcs.o \
		$(top_builddir)/src/backend/cluster/cluster_undo_resid.o
	$(CC) $(CFLAGS) $(CPPFLAGS) $< test_cluster_undo_recovery_product.o \
		$(top_builddir)/src/backend/cluster/cluster_undo_gcs.o \
		$(top_builddir)/src/backend/cluster/cluster_undo_resid.o $(CLUSTER_UNIT_PORT_LIBS) \
		$(LDFLAGS) $(R4_RUNTIME_VIS_TEST_DEAD_STRIP) -o $@

test_cluster_undo_native_lifecycle: test_cluster_undo_native_lifecycle.c unit_test.h \
		test_cluster_undo_lifecycle_native.inc test_cluster_undo_header_identity.inc \
		test_cluster_undo_bind_native.inc \
		$(top_srcdir)/src/include/cluster/cluster_side_undo.h \
		$(top_srcdir)/src/include/cluster/cluster_undo_segment.h \
		test_cluster_side_xact_undo_product.o $(CLUSTER_SIDE_ROUTE_O) $(CLUSTER_RF_ROUTE_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< test_cluster_side_xact_undo_product.o \
		$(CLUSTER_SIDE_ROUTE_O) $(CLUSTER_RF_ROUTE_O) \
		$(top_builddir)/src/common/libpgcommon.a $(CLUSTER_UNIT_PORT_LIBS) \
		$(LDFLAGS) $(R4_RUNTIME_VIS_TEST_DEAD_STRIP) -o $@

test_cluster_undo_producer: test_cluster_undo_producer.c unit_test.h \
		test_cluster_undo_producer_owner.inc test_cluster_undo_block_native.inc \
		$(top_srcdir)/src/include/cluster/storage/cluster_undo_xlog.h \
		$(top_srcdir)/src/include/cluster/cluster_side_undo.h \
		test_cluster_side_xact_undo_product.o $(CLUSTER_SIDE_ROUTE_O) $(CLUSTER_RF_ROUTE_O) \
		xlogreader_fs.o
	$(CC) $(CFLAGS) $(CPPFLAGS) $< test_cluster_side_xact_undo_product.o \
		$(CLUSTER_SIDE_ROUTE_O) $(CLUSTER_RF_ROUTE_O) xlogreader_fs.o \
		$(top_builddir)/src/common/libpgcommon.a $(CLUSTER_UNIT_PORT_LIBS) \
		$(LDFLAGS) $(R4_RUNTIME_VIS_TEST_DEAD_STRIP) -lssl -lcrypto $(filter -llz4 -lzstd,$(LIBS)) -o $@

test_cluster_side_undo: test_cluster_side_undo.c unit_test.h \
		$(CLUSTER_SIDE_UNDO_O) $(CLUSTER_SIDE_ROUTE_O) $(CLUSTER_RF_ROUTE_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_SIDE_UNDO_O) $(CLUSTER_SIDE_ROUTE_O) \
		$(CLUSTER_RF_ROUTE_O) \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

CLUSTER_SIDE_XACT_O = test_cluster_side_xact_product.o
CLUSTER_REMOTE_XACT_IDENTITY_O = \
	$(top_builddir)/src/backend/cluster/cluster_remote_xact_identity.o
$(CLUSTER_SIDE_XACT_O): $(top_srcdir)/src/backend/cluster/cluster_side_xact.c \
		$(top_srcdir)/src/include/cluster/cluster_side_xact.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -DRF_SIDE_XACT_TESTING \
		-ffunction-sections -fdata-sections -c $< -o $@
CLUSTER_SIDE_ONLINE_PLAN_TEST_O = test_cluster_side_online_plan.o
$(CLUSTER_SIDE_ONLINE_PLAN_TEST_O): \
		$(top_srcdir)/src/backend/cluster/cluster_side_online_plan.c \
		Makefile \
		$(top_srcdir)/src/include/cluster/cluster_side_online_plan.h \
		$(top_srcdir)/src/include/cluster/cluster_side_xact.h \
		$(top_srcdir)/src/include/cluster/cluster_side_undo.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -DRF_SIDE_ONLINE_TESTING -ffunction-sections -fdata-sections -c $< -o $@
SIDE_XACT_XACTDESC_O = test_cluster_side_xact_xactdesc.o
$(SIDE_XACT_XACTDESC_O): $(top_srcdir)/src/backend/access/rmgrdesc/xactdesc.c
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections -c $< -o $@
SIDE_XACT_TT_2PC_RECORD_O = $(top_builddir)/src/backend/cluster/cluster_tt_2pc_record.o
test_cluster_side_xact_undo_product.o: $(top_srcdir)/src/backend/cluster/cluster_side_undo.c \
		test_cluster_undo_tt_transition.inc \
		$(top_srcdir)/src/include/cluster/cluster_side_undo.h \
		$(top_srcdir)/src/include/cluster/cluster_undo_segment.h \
		$(top_srcdir)/src/include/cluster/storage/cluster_undo_xlog.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -include test_cluster_undo_tt_transition.inc \
		-ffunction-sections -fdata-sections -c $< -o $@

test_cluster_wal_checkpoint_sample.inc: $(top_srcdir)/src/backend/cluster/cluster_wal_thread.c Makefile
	awk '/^typedef struct ClusterWalThreadShmemData/ { emit=1; count++ } \
	     /^cluster_wal_thread_current_v2_ref\(/ || /^cluster_wal_thread_checkpoint_observed_v1\(/ || /^cluster_wal_thread_checkpoint_sample_v1\(/ { print prev; emit=1; count++ } \
	     emit { print } /^}/ { emit=0 } { prev=$$0 } \
	     END { if (count != 4) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_wal_checkpoint_dump.inc: $(top_srcdir)/src/backend/cluster/cluster_debug.c Makefile
	awk '/^dump_wal_thread\(/ { print prev; emit=1; count++ } \
	     emit { print } /^}/ { emit=0 } { prev=$$0 } \
	     END { if (count != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_wal_checkpoint_sample: test_cluster_wal_checkpoint_sample.c unit_test.h \
		test_cluster_wal_checkpoint_sample.inc test_cluster_wal_checkpoint_dump.inc
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_UNIT_PORT_LIBS) $(LDFLAGS) -o $@

test_cluster_pi_contribution: test_cluster_page_data_stable.o

test_cluster_side_xact test_cluster_pi_contribution: %: %.c unit_test.h test_cluster_side_xact.c test_cluster_undo_header_identity.inc \
		test_cluster_side_online_owner_product.o \
		$(CLUSTER_SIDE_XACT_O) $(CLUSTER_SIDE_ONLINE_PLAN_TEST_O) \
		$(CLUSTER_REMOTE_XACT_IDENTITY_O) \
		$(SIDE_XACT_XACTDESC_O) $(SIDE_XACT_TT_2PC_RECORD_O) \
		test_cluster_side_xact_undo_product.o $(CLUSTER_SIDE_ROUTE_O) $(CLUSTER_RF_ROUTE_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_SIDE_XACT_O) \
		test_cluster_side_online_owner_product.o \
		$(CLUSTER_SIDE_ONLINE_PLAN_TEST_O) $(SIDE_XACT_XACTDESC_O) \
		$(CLUSTER_REMOTE_XACT_IDENTITY_O) \
		$(SIDE_XACT_TT_2PC_RECORD_O) test_cluster_side_xact_undo_product.o \
		$(CLUSTER_SIDE_ROUTE_O) $(CLUSTER_RF_ROUTE_O) \
		$(filter test_cluster_page_data_stable.o,$^) \
		$(top_builddir)/src/common/libpgcommon.a \
		$(CLUSTER_UNIT_PORT_LIBS) \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(LDFLAGS) -lssl -lcrypto -o $@

CLUSTER_SIDE_ONLINE_OWNER_O = test_cluster_side_online_owner_product.o
# The DATA integration uses the actual immutable fabric and typed SIDE
# planner. The writeback scheduling fixture keeps its explicit input boundary.
test_cluster_page_data test_cluster_sync_error test_cluster_pi_drop_storage test_cluster_abort_writer test_cluster_source_coverage: PAGE_DATA_SPACE_OBJS = $(CLUSTER_THREAD_RECOVERY_FABRIC_PLAN_O) \
		$(CLUSTER_SIDE_ONLINE_PLAN_TEST_O) $(CLUSTER_SIDE_XACT_O) $(SIDE_XACT_XACTDESC_O) \
		$(SIDE_XACT_TT_2PC_RECORD_O) test_cluster_side_xact_undo_product.o \
		$(CLUSTER_SIDE_ROUTE_O) $(CLUSTER_REMOTE_XACT_IDENTITY_O)
test_cluster_page_data test_cluster_sync_error test_cluster_pi_drop_storage test_cluster_abort_writer test_cluster_source_coverage: $(CLUSTER_THREAD_RECOVERY_FABRIC_PLAN_O) \
		$(CLUSTER_SIDE_ONLINE_PLAN_TEST_O) $(CLUSTER_SIDE_XACT_O) $(SIDE_XACT_XACTDESC_O) \
		$(SIDE_XACT_TT_2PC_RECORD_O) test_cluster_side_xact_undo_product.o \
		$(CLUSTER_SIDE_ROUTE_O) $(CLUSTER_REMOTE_XACT_IDENTITY_O)
test_cluster_space_recovery: $(CLUSTER_SIDE_ONLINE_PLAN_TEST_O) $(CLUSTER_SIDE_XACT_O) \
		$(CLUSTER_REMOTE_XACT_IDENTITY_O) \
		$(SIDE_XACT_XACTDESC_O) $(SIDE_XACT_TT_2PC_RECORD_O) test_cluster_side_xact_undo_product.o \
		$(CLUSTER_SIDE_ROUTE_O) $(CLUSTER_RF_ROUTE_O)
SIDE_OWNER_TEST_CPPFLAGS = -DRF_SIDE_OWNER_TESTING \
	-Dcluster_undo_preflight_tt_target_v1=fixture_preflight_tt_target \
	-Dcluster_undo_apply_tt_v1=fixture_apply_tt
$(CLUSTER_SIDE_ONLINE_OWNER_O): $(top_srcdir)/src/backend/cluster/cluster_side_online_owner.c \
		$(top_srcdir)/src/include/cluster/cluster_side_online_owner.h \
		$(top_srcdir)/src/include/cluster/cluster_side_online_plan.h \
		$(top_srcdir)/src/include/cluster/cluster_side_xact.h
	$(CC) $(CFLAGS) $(CPPFLAGS) $(SIDE_OWNER_TEST_CPPFLAGS) \
		-ffunction-sections -fdata-sections -c $< -o $@
test_cluster_side_online_owner: test_cluster_side_online_owner.c unit_test.h test_cluster_undo_header_identity.inc \
		$(CLUSTER_SIDE_ONLINE_OWNER_O) test_cluster_side_xact_undo_product.o \
		$(CLUSTER_SIDE_ROUTE_O) $(CLUSTER_RF_ROUTE_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $(SIDE_OWNER_TEST_CPPFLAGS) $< $(CLUSTER_SIDE_ONLINE_OWNER_O) \
		test_cluster_side_xact_undo_product.o $(CLUSTER_SIDE_ROUTE_O) $(CLUSTER_RF_ROUTE_O) \
		$(top_builddir)/src/common/libpgcommon.a $(CLUSTER_UNIT_PORT_LIBS) \
		$(LDFLAGS) $(R4_RUNTIME_VIS_TEST_DEAD_STRIP) -o $@

# RF-SIDE D-SIDE-03: PREPARED/in-doubt binding + RECO-style resolution
# judgements.
CLUSTER_SIDE_PREPARED_O = $(top_builddir)/src/backend/cluster/cluster_side_prepared.o
test_cluster_side_prepared: test_cluster_side_prepared.c unit_test.h \
		$(CLUSTER_SIDE_PREPARED_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_SIDE_PREPARED_O) \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# RF-SIDE D-SIDE-04: CLOG/MULTIXACT/COMMIT_TS derived-projection
# judgements (verified / rebuildable / fail-closed lookup).
CLUSTER_SIDE_PROJECTION_O = $(top_builddir)/src/backend/cluster/cluster_side_projection.o
$(CLUSTER_SIDE_PROJECTION_O): $(top_srcdir)/src/include/cluster/cluster_side_online_plan.h \
		$(top_srcdir)/src/include/cluster/cluster_side_xact.h
test_cluster_side_projection: test_cluster_side_projection.c unit_test.h \
		$(CLUSTER_SIDE_PROJECTION_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_SIDE_PROJECTION_O) \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# RF-SIDE D-SIDE-05: canonical space metadata gates (HWM/extent/bitmap)
# under STOP-RF-SIDE-SPACE-ABI.
CLUSTER_SIDE_SPACE_O = $(top_builddir)/src/backend/cluster/cluster_side_space.o
test_cluster_side_space: test_cluster_side_space.c unit_test.h \
		$(CLUSTER_SIDE_SPACE_O) $(CLUSTER_PAGE_VERSION_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_SIDE_SPACE_O) $(CLUSTER_PAGE_VERSION_O) \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# RF-SIDE D-SIDE-10: observability counters (observational only —
# U-SIDE-16: counters can never change a verdict).
CLUSTER_SIDE_STATS_O = $(top_builddir)/src/backend/cluster/cluster_side_stats.o
test_cluster_side_stats: test_cluster_side_stats.c unit_test.h \
		$(CLUSTER_SIDE_STATS_O) $(CLUSTER_SIDE_ROUTE_O) $(CLUSTER_RF_ROUTE_O) \
		$(CLUSTER_SIDE_RECOVERY_O) \
		$(CLUSTER_PAGE_VERSION_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_SIDE_STATS_O) $(CLUSTER_SIDE_ROUTE_O) \
		$(CLUSTER_RF_ROUTE_O) $(CLUSTER_SIDE_RECOVERY_O) $(CLUSTER_PAGE_VERSION_O) \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# RF-SIDE D-SIDE-09: fault corpus judgement face — U-SIDE-17 + L1..L20
# legs over the delivered judgement layers.
CLUSTER_SIDE_CORPUS_LIBS = $(CLUSTER_PAGE_APPLY_O) $(CLUSTER_PAGE_SET_O) \
		$(CLUSTER_PAGE_SOURCE_O) $(CLUSTER_PAGE_RECOVERY_O) \
		$(CLUSTER_SIDE_PREPARED_O) $(CLUSTER_SIDE_PROJECTION_O) \
		$(CLUSTER_SIDE_RECOVERY_O) $(CLUSTER_SIDE_ROUTE_O) $(CLUSTER_RF_ROUTE_O) \
		$(CLUSTER_SIDE_SPACE_O) $(CLUSTER_PAGE_VERSION_O) \
		$(CLUSTER_PAGE_HANDOFF_O)
test_cluster_side_corpus: test_cluster_side_corpus.c unit_test.h \
		$(CLUSTER_SIDE_CORPUS_LIBS)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_SIDE_CORPUS_LIBS) \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

test_cluster_hw_remaster_native.inc: $(top_srcdir)/src/backend/cluster/cluster_hw_remaster.c \
		$(top_srcdir)/src/backend/cluster/cluster_hw_shmem.c Makefile
	awk '/^cluster_hw_remaster_rebuild_origin\(/ { print "ClusterHwRemasterResult"; emit=1; n++ } \
	     /^hw_remaster_record_terminal\(/ { print "static void"; emit=1; n++ } \
	     /^cluster_hw_remaster_result_name\(/ { print "const char *"; emit=1; n++ } \
	     /^cluster_hw_authority_active\(/ { print "bool"; emit=1; n++ } \
	     emit { print } emit && /^}/ { emit=0 } END { if (n != 4) exit 1 }' \
	     $(filter %.c,$^) > $@

test_cluster_hw_remaster_retry: test_cluster_hw_remaster_native.inc

test_cluster_hw_authority_gate.inc: $(top_srcdir)/src/backend/cluster/cluster_hw_shmem.c \
		$(top_srcdir)/src/backend/cluster/cluster_hw_remaster.c Makefile
	awk '/^cluster_hw_(authority_active|remaster_gate_unfreeze)\(/ { print "bool"; emit=1; n++ } \
	     emit { print } emit && /^}/ { emit=0 } END { if (n != 2) exit 1 }' \
	     $(filter %.c,$^) > $@

# spec-5.7 D3 S1: test_cluster_hw_snapshot links cluster_hw_snapshot.o (the HW
# authority durable-snapshot envelope: serialize / deserialize+validate /
# identity / generation-supersede).  CRC32C comes from libpgport; the pure
# layer has no PG-backend dependencies, so nothing is stubbed beyond the
# Assert ExceptionalCondition hook.  The durable file round trip (temp +
# durable_rename) is added to this binary with D3 S3.
CLUSTER_HW_SNAPSHOT_O = $(top_builddir)/src/backend/cluster/cluster_hw_snapshot.o
test_cluster_hw_snapshot_io.o: test_cluster_hw_snapshot_io.c \
		$(top_srcdir)/src/backend/cluster/cluster_hw_snapshot.c \
		$(top_srcdir)/src/include/cluster/cluster_hw_snapshot.h \
		$(top_srcdir)/src/include/common/cluster_hw_snapshot_codec.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -c $< -o $@

test_cluster_hw_snapshot_codec_backend.o: $(top_srcdir)/src/common/cluster_hw_snapshot_codec.c \
		$(top_srcdir)/src/include/common/cluster_hw_snapshot_codec.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -c $< -o $@

test_cluster_hw_snapshot_codec_frontend.o: $(top_srcdir)/src/common/cluster_hw_snapshot_codec.c \
		$(top_srcdir)/src/include/common/cluster_hw_snapshot_codec.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -DFRONTEND \
		-Dcluster_hw_snapshot_codec_size=frontend_hw_snapshot_codec_size \
		-Dcluster_hw_snapshot_codec_serialize=frontend_hw_snapshot_codec_serialize \
		-Dcluster_hw_snapshot_codec_deserialize=frontend_hw_snapshot_codec_deserialize \
		-c $< -o $@

test_cluster_hw_snapshot: test_cluster_hw_snapshot.c unit_test.h $(CLUSTER_VERSION_O) \
		$(CLUSTER_HW_SNAPSHOT_O) test_cluster_hw_snapshot_codec_backend.o \
		test_cluster_hw_snapshot_codec_frontend.o test_cluster_hw_snapshot_io.o
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) test_cluster_hw_snapshot_io.o \
		test_cluster_hw_snapshot_codec_backend.o test_cluster_hw_snapshot_codec_frontend.o \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-5.6 Da1: test_cluster_cf_authority links cluster_cf_authority.o and
# exercises the pure classify/decide logic plus a real durable_rename read/
# write round trip against a temp dir.  The fd.c openers, pg_fsync,
# durable_rename and the ereport machinery are stubbed locally; CRC32C comes
# from libpgport, so no PG backend is needed.
# PGRAC: immutable image hashes use libpgcommon and configured crypto libraries.
# Author: SqlRush <sqlrush@gmail.com>
CLUSTER_CF_AUTHORITY_O = $(top_builddir)/src/backend/cluster/cluster_cf_authority.o
# PGRAC: real immutable configuration codec and filesystem reader.
# Author: SqlRush <sqlrush@gmail.com>
CLUSTER_SHARED_CONFIG_O = $(top_builddir)/src/backend/cluster/cluster_shared_config.o
# PGRAC: execute the exact production router, not a source-text assertion.
# Author: SqlRush <sqlrush@gmail.com>
test_cluster_config_delivery_route.inc: $(top_srcdir)/src/backend/utils/misc/guc-file.l
	@awk '/^ProcessConfigFile\(GucContext context\)/ { print "void"; emit=1; starts++ } \
	     emit { print } emit && /^}/ { emit=0; ends++ } \
	     END { if (starts != 1 || ends != 1) exit 1 }' $< > $@.tmp && mv $@.tmp $@
test_cluster_config_delivery_route: test_cluster_config_delivery_route.c unit_test.h test_cluster_config_delivery_route.inc
	$(CC) $(CFLAGS) $(CPPFLAGS) -I. $< $(CLUSTER_UNIT_PORT_LIBS) -o $@

test_cluster_config_delivery_driver: test_cluster_config_delivery_driver.c unit_test.h \
		$(top_builddir)/src/backend/cluster/cluster_shared_config_lmon.o
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(top_builddir)/src/backend/cluster/cluster_shared_config_lmon.o $(CLUSTER_UNIT_PORT_LIBS) -o $@


test_cluster_shared_config: test_cluster_shared_config.c unit_test.h $(CLUSTER_SHARED_CONFIG_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_SHARED_CONFIG_O) \
		$(top_builddir)/src/common/libpgcommon.a $(CLUSTER_UNIT_PORT_LIBS) \
		$(LDFLAGS) $(filter-out -lpgcommon -lpgport,$(LIBS)) -o $@

test_cluster_cf_authority: test_cluster_cf_authority.c unit_test.h \
		$(CLUSTER_CF_AUTHORITY_O) $(top_builddir)/src/common/libpgcommon.a
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_CF_AUTHORITY_O) \
		$(top_builddir)/src/common/libpgcommon.a \
		$(CLUSTER_UNIT_PORT_LIBS) $(LDFLAGS) $(filter-out -lpgcommon -lpgport,$(LIBS)) -o $@

# Exercise the exact pre-transaction initialization block with backend crypto
# and the complete ResourceOwner implementation, rather than frontend hashes.
test_cluster_startup_relcache_owner.inc: $(top_srcdir)/src/backend/utils/init/postinit.c Makefile
	awk '/Load relcache entries for the shared system catalogs/ { start++; emit=1; next } \
	     emit && !body && /\*\// { body=1; next } \
	     emit && /Set up process-exit callback/ { end++; emit=0 } \
	     emit && body { lines[++n]=$$0 } \
	     END { if (start!=1 || end!=1 || n<3) exit 1; \
	           for (i=1;i<=n-2;i++) print lines[i] }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_startup_relcache_owner: test_cluster_startup_relcache_owner.c \
		test_cluster_startup_relcache_owner.inc test_cluster_cf_authority.c unit_test.h \
		$(top_srcdir)/src/backend/utils/resowner/resowner.c \
		$(CLUSTER_CF_AUTHORITY_O) $(top_builddir)/src/common/libpgcommon_srv.a
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections $< \
		$(CLUSTER_CF_AUTHORITY_O) $(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) $(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(LDFLAGS) \
		$(filter-out -lpgcommon -lpgport,$(LIBS)) -o $@

clean: clean-startup-relcache-owner
.PHONY: clean-startup-relcache-owner
clean-startup-relcache-owner:
	rm -f test_cluster_startup_relcache_owner test_cluster_startup_relcache_owner.d \
		test_cluster_startup_relcache_owner.inc test_cluster_startup_relcache_owner.inc.tmp

CLUSTER_CONTROL_ROOT_O = $(top_builddir)/src/backend/cluster/cluster_control_root.o
# migration_wal_scan (contract) drives a real XLogReader over the thread
# stream.  The reader is compiled -DFRONTEND (pg_waldump style) so the
# unit binary does not drag in backend palloc/elog/ShmemVariableCache
# machinery; err*/BasicOpenFile are stubbed in the test file.
test_cluster_control_root_worker.inc: $(top_srcdir)/src/backend/cluster/cluster_thread_recovery_worker.c \
		$(top_srcdir)/src/backend/cluster/cluster_thread_recovery_authority.c \
		$(top_srcdir)/src/backend/cluster/cluster_thread_recovery_orchestrator.c \
		$(top_srcdir)/src/backend/cluster/cluster_reconfig.c $(srcdir)/Makefile
	awk '/^root_owner_exact\(/ { print "static bool"; emit=1; count++ } \
	     /^cluster_thread_recovery_root_complete_patch_build_v1\(/ { print "bool"; emit=1; count++ } \
	     /^thread_recovery_root_projection\(/ { print "static bool"; emit=1; count++ } \
	     /^typedef struct ClusterThreadRecOwnedWorker \{/ { emit=1; types++ } \
	     /^static ClusterThreadRecOwnedWorker thread_recovery_owned\[/ { print; arrays++ } \
	     /^cluster_thread_recovery_pin_request_build_v1\(/ || /^cluster_reconfig_thread_recovery_eligibility_consume\(/ { print "bool"; emit=1; count++ } \
	     /^thread_recovery_worker_run\(/ { print "static ClusterThreadRecResult"; emit=1; count++ } \
	     /^thread_recovery_launch_one\(/ { print "static void"; emit=1; count++ } \
	     /^cluster_thread_recovery_worker_main\(/ { print "void"; emit=1; count++ } \
	     emit { print } /^}/ { emit=0 } END { if (count != 8 || types != 1 || arrays != 1) exit 1 }' \
		$(top_srcdir)/src/backend/cluster/cluster_thread_recovery_authority.c \
		$(top_srcdir)/src/backend/cluster/cluster_thread_recovery_orchestrator.c \
		$(top_srcdir)/src/backend/cluster/cluster_reconfig.c \
		$(top_srcdir)/src/backend/cluster/cluster_thread_recovery_worker.c > $@.tmp
	mv $@.tmp $@

# PGRAC: use the real native authority classifier without linking its unrelated
# writer paths into this raw-file collector test. Author: SqlRush <sqlrush@gmail.com>
test_cluster_control_native_xid.inc: $(top_srcdir)/src/backend/cluster/cluster_xid_authority.c $(srcdir)/Makefile
	awk '/^cluster_xid_authority_classify\(/ { print "ClusterXidAuthorityValidity"; emit=1; count++ } \
	     emit { print } /^}/ { emit=0 } END { if (count != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

# The full-source owner feeds actual PAGE/SIDE plans, not graph stubs.
WAL_INPUT_CONTRIBUTION_TEST_OBJS = $(CLUSTER_THREAD_RECOVERY_FABRIC_PLAN_O) \
		$(CLUSTER_PAGE_ONLINE_PLAN_O) $(CLUSTER_PAGE_DETACHED_O) $(CLUSTER_RF_ROUTE_O) \
		$(CLUSTER_BLOCK_APPLY_O) test_cluster_space_bufpage_product.o \
		test_cluster_page_dependency_base.o $(CLUSTER_SIDE_ONLINE_PLAN_TEST_O) \
		$(CLUSTER_SIDE_XACT_O) $(SIDE_XACT_XACTDESC_O) $(SIDE_XACT_TT_2PC_RECORD_O) \
		test_cluster_side_xact_undo_product.o $(CLUSTER_SIDE_ROUTE_O) \
		$(CLUSTER_REMOTE_XACT_IDENTITY_O)

# Observe only the claim-call boundary; the input owner and claim reader both
# execute their production implementations.
test_cluster_wal_inputs_product.o: $(top_srcdir)/src/backend/cluster/cluster_wal_inputs.c \
		$(top_srcdir)/src/include/cluster/cluster_wal_inputs.h
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-Dcluster_wal_claim_v2_read=test_wal_inputs_claim_read -c $< -o $@

test_cluster_catalog_origin_io.o: $(top_srcdir)/src/backend/cluster/cluster_initdb_origin.c \
		$(top_srcdir)/src/backend/cluster/cluster_initdb_origin_private.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections -c $< -o $@

test_cluster_control_root: test_cluster_control_root.c unit_test.h wal_test_fixture.h test_cluster_control_root_worker.inc test_cluster_control_root_serving.inc \
		test_cluster_control_root_initialized.inc test_cluster_control_root_first_start.inc test_cluster_control_catalog.inc \
		$(top_builddir)/src/backend/cluster/cluster_thread_recovery_finalize.o \
		test_cluster_control_native_xid.inc \
		$(WAL_INPUT_CONTRIBUTION_TEST_OBJS) \
		$(top_srcdir)/src/include/cluster/cluster_wal_inputs.h \
		test_cluster_wal_inputs_product.o \
		$(CLUSTER_CONTROL_ROOT_O) $(CLUSTER_CF_AUTHORITY_O) $(CLUSTER_SHARED_CONFIG_O) \
		$(top_builddir)/src/backend/cluster/cluster_wal_history.o \
		$(top_builddir)/src/backend/cluster/cluster_control_bootstrap.o \
		cluster_control_bootstrap_read_test.o \
		$(top_builddir)/src/backend/cluster/cluster_control_catalog_read.o \
		$(top_builddir)/src/backend/cluster/cluster_initdb_catalog.o \
		test_cluster_catalog_origin_io.o \
		$(top_builddir)/src/backend/cluster/cluster_initdb_common.o \
		$(top_builddir)/src/backend/cluster/cluster_recovery_anchor.o \
		$(top_builddir)/src/backend/cluster/cluster_wal_tail.o \
		$(top_builddir)/src/backend/cluster/cluster_wal_claim.o xlogreader_fs.o \
		$(top_srcdir)/src/include/cluster/cluster_wal_tail.h
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_CONTROL_ROOT_O) $(CLUSTER_CF_AUTHORITY_O) $(CLUSTER_SHARED_CONFIG_O) \
		$(top_builddir)/src/backend/cluster/cluster_thread_recovery_finalize.o \
		$(WAL_INPUT_CONTRIBUTION_TEST_OBJS) \
		test_cluster_wal_inputs_product.o \
		$(top_builddir)/src/backend/cluster/cluster_wal_history.o \
		$(top_builddir)/src/backend/cluster/cluster_control_bootstrap.o \
		cluster_control_bootstrap_read_test.o \
		$(top_builddir)/src/backend/cluster/cluster_control_catalog_read.o \
		$(top_builddir)/src/backend/cluster/cluster_initdb_catalog.o \
		test_cluster_catalog_origin_io.o \
		$(top_builddir)/src/backend/cluster/cluster_initdb_common.o \
		$(top_builddir)/src/backend/cluster/cluster_recovery_anchor.o \
		$(top_builddir)/src/backend/cluster/cluster_wal_claim.o \
		$(top_builddir)/src/backend/cluster/cluster_wal_tail.o \
		xlogreader_fs.o \
		$(top_builddir)/src/common/libpgcommon.a \
		$(CLUSTER_UNIT_PORT_LIBS) $(LDFLAGS) \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(filter-out -lpgcommon -lpgport,$(LIBS)) -o $@

# PGRAC: perturb only syscall timing/failure; all read/decoder/selection code is
# production code. Author: SqlRush <sqlrush@gmail.com>
cluster_control_bootstrap_read_test.o: cluster_control_bootstrap_read_test.c \
		$(top_srcdir)/src/backend/cluster/cluster_control_bootstrap_read.c \
		$(top_srcdir)/src/backend/cluster/cluster_control_bootstrap_private.h \
		$(top_srcdir)/src/backend/cluster/cluster_control_root_private.h \
		$(top_srcdir)/src/include/cluster/cluster_wal_tail.h \
		$(top_srcdir)/src/include/cluster/cluster_native_startup.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -c $< -o $@

xlogreader_fs.o: $(top_srcdir)/src/backend/access/transam/xlogreader.c \
		$(top_srcdir)/src/include/access/xlog_internal.h \
		$(top_srcdir)/src/include/access/xlogrecord.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -DFRONTEND -c $< -o $@

CLUSTER_WAL_RETENTION_O = $(top_builddir)/src/backend/cluster/cluster_wal_retention.o

# S07 census and native record classifications use the product implementation.
test_cluster_wal_retained_cut: test_cluster_wal_retained_cut.c unit_test.h \
		test_cluster_wal_retained_cut_cases.h \
		$(top_srcdir)/src/backend/cluster/cluster_wal_retained_cut.c \
		$(top_srcdir)/src/backend/cluster/cluster_wal_retained_side.c \
		$(top_srcdir)/src/backend/cluster/cluster_wal_retained_generation.c \
		$(top_srcdir)/src/backend/cluster/cluster_wal_retained_cut_internal.h \
		$(top_srcdir)/src/include/cluster/cluster_wal_retained_cut.h \
		$(SIDE_XACT_XACTDESC_O) $(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS)
	$(CC) $(CFLAGS) $(CPPFLAGS) -DUSE_CLUSTER_UNIT $< $(SIDE_XACT_XACTDESC_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) $(LDFLAGS) \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) -o $@

RETAINED_RECORD_OBJS = $(CLUSTER_PAGE_DETACHED_O) $(CLUSTER_RF_ROUTE_O) \
		$(CLUSTER_SIDE_ONLINE_PLAN_TEST_O) $(CLUSTER_SIDE_XACT_O) $(SIDE_XACT_XACTDESC_O) \
		$(SIDE_XACT_TT_2PC_RECORD_O) test_cluster_side_xact_undo_product.o \
		$(CLUSTER_REMOTE_XACT_IDENTITY_O) $(CLUSTER_SIDE_ROUTE_O)
test_cluster_wal_retained_cut_records: test_cluster_wal_retained_cut_records.c unit_test.h \
		test_cluster_wal_retained_cut_records_boundary.h test_cluster_wal_retained_cut_records_cases.h \
		$(top_srcdir)/src/backend/cluster/cluster_wal_retained_cut.c \
		$(top_srcdir)/src/backend/cluster/cluster_wal_retained_side.c \
		$(top_srcdir)/src/backend/cluster/cluster_wal_retained_generation.c \
		$(top_srcdir)/src/backend/cluster/cluster_wal_retained_cut_internal.h \
		$(top_srcdir)/src/include/cluster/cluster_wal_retained_cut.h \
		$(RETAINED_RECORD_OBJS) $(top_builddir)/src/common/libpgcommon.a $(CLUSTER_UNIT_PORT_LIBS)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(RETAINED_RECORD_OBJS) \
		$(top_builddir)/src/common/libpgcommon.a $(CLUSTER_UNIT_PORT_LIBS) \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(LDFLAGS) $(filter-out -lpgcommon -lpgport,$(LIBS)) -o $@

# PGRAC: real exact-generation claim validation for physical WAL reuse tests.
# Author: SqlRush <sqlrush@gmail.com>
test_cluster_wal_retention: test_cluster_wal_retention.c unit_test.h \
		$(CLUSTER_WAL_RETENTION_O) $(top_builddir)/src/backend/cluster/cluster_wal_claim.o
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_WAL_RETENTION_O) \
		$(top_builddir)/src/backend/cluster/cluster_wal_claim.o \
		$(top_builddir)/src/common/libpgcommon.a \
		$(CLUSTER_UNIT_PORT_LIBS) $(LDFLAGS) -lssl -lcrypto -o $@

CLUSTER_RECOVERY_DUTY_O = $(top_builddir)/src/backend/cluster/cluster_recovery_duty.o
test_cluster_recovery_duty: test_cluster_recovery_duty.c unit_test.h \
		$(CLUSTER_RECOVERY_DUTY_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_RECOVERY_DUTY_O) \
		$(top_builddir)/src/common/libpgcommon.a \
		$(CLUSTER_UNIT_PORT_LIBS) $(LDFLAGS) -lssl -lcrypto -o $@

test_cluster_formation_witness: test_cluster_formation_witness.c unit_test.h \
		$(CLUSTER_RECOVERY_DUTY_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_RECOVERY_DUTY_O) \
		$(top_builddir)/src/common/libpgcommon.a \
		$(CLUSTER_UNIT_PORT_LIBS) $(LDFLAGS) -lssl -lcrypto -o $@

test_pgrac_external_fence_protocol: \
		test_pgrac_external_fence_protocol.c unit_test.h \
		$(PGRAC_EXTERNAL_FENCE_PROTOCOL_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(PGRAC_EXTERNAL_FENCE_PROTOCOL_O) \
		$(top_builddir)/src/common/libpgcommon.a \
		$(CLUSTER_UNIT_PORT_LIBS) $(LDFLAGS) -lssl -lcrypto -o $@

test_pgrac_control_binding: test_pgrac_control_binding.c unit_test.h \
		$(top_builddir)/src/common/libpgcommon.a
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(top_builddir)/src/common/libpgcommon.a \
		$(top_builddir)/src/port/libpgport.a $(LDFLAGS) \
		$(filter-out -lpgcommon -lpgport,$(LIBS)) -o $@

test_pgrac_protected_set: test_pgrac_protected_set.c unit_test.h \
		data/pgrac_fence_map_v2_fixture.h \
		$(top_builddir)/src/common/libpgcommon.a
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(top_builddir)/src/common/libpgcommon.a \
		$(top_builddir)/src/port/libpgport.a $(LDFLAGS) -lssl -lcrypto -o $@

PGRAC_FENCED_CONFIG_O = \
	$(top_builddir)/src/bin/pgrac_fenced/pgrac_fenced_config.o
# PGRAC: actual bounded filter, same signed-map implementation as the daemon.
test_pgrac_fenced_map_filter: test_pgrac_fenced_map_filter.c unit_test.h \
		data/pgrac_fence_map_v2_fixture.h \
		$(top_builddir)/src/bin/pgrac_fenced/pgrac_fenced_map_filter.o \
		$(top_builddir)/src/common/libpgcommon.a
	$(CC) $(CFLAGS) $(CPPFLAGS) -I$(top_srcdir)/src/bin/pgrac_fenced $< \
		$(top_builddir)/src/bin/pgrac_fenced/pgrac_fenced_map_filter.o \
		$(top_builddir)/src/common/libpgcommon.a $(top_builddir)/src/port/libpgport.a \
		$(LDFLAGS) $(LDFLAGS_EX) $(LIBS) -o $@

# PGRAC: the target signing boundary uses real crypto and the production consumer.
test_pgrac_fenced_drain_sign_filter: test_pgrac_fenced_drain_sign_filter.c unit_test.h \
		$(top_builddir)/src/bin/pgrac_fenced/pgrac_fenced_drain_sign_filter.o \
		$(top_builddir)/src/bin/pgrac_fenced/pgrac_fenced_drain.o \
		$(top_builddir)/src/common/libpgcommon.a
	$(CC) $(CFLAGS) $(CPPFLAGS) -I$(top_srcdir)/src/bin/pgrac_fenced $< \
		$(top_builddir)/src/bin/pgrac_fenced/pgrac_fenced_drain_sign_filter.o \
		$(top_builddir)/src/bin/pgrac_fenced/pgrac_fenced_drain.o \
		$(top_builddir)/src/common/libpgcommon.a $(top_builddir)/src/port/libpgport.a \
		$(LDFLAGS) $(LDFLAGS_EX) $(LIBS) -o $@

# PGRAC: authenticated management readback uses the configured crypto library.
test_pgrac_fenced_drain: test_pgrac_fenced_drain.c unit_test.h \
		$(top_builddir)/src/bin/pgrac_fenced/pgrac_fenced_drain.o \
		$(top_builddir)/src/common/libpgcommon.a
	$(CC) $(CFLAGS) $(CPPFLAGS) -I$(top_srcdir)/src/bin/pgrac_fenced $< \
		$(top_builddir)/src/bin/pgrac_fenced/pgrac_fenced_drain.o \
		$(top_builddir)/src/common/libpgcommon.a $(top_builddir)/src/port/libpgport.a \
		$(LDFLAGS) $(LDFLAGS_EX) $(LIBS) -o $@

# Test-only stonith_api_new/delete replacements; never link them into the daemon.
test_pgrac_fenced_pacemaker: test_pgrac_fenced_pacemaker.c unit_test.h \
		$(top_builddir)/src/bin/pgrac_fenced/pgrac_fenced_pacemaker.o
	$(CC) $(CFLAGS) $(CPPFLAGS) $(PACEMAKER_CFLAGS) \
		-I$(top_srcdir)/src/bin/pgrac_fenced $< \
		$(top_builddir)/src/bin/pgrac_fenced/pgrac_fenced_pacemaker.o -o $@

# PGRAC: native CIB replacement is test-only; XML/crypto are real library calls.
test_pgrac_fenced_cib: test_pgrac_fenced_cib.c unit_test.h \
		data/pgrac_fenced_cib_policy.xml \
		$(top_builddir)/src/bin/pgrac_fenced/pgrac_fenced_cib.o
	$(CC) $(CFLAGS) $(CPPFLAGS) $(PACEMAKER_CFLAGS) \
		-DPGRAC_CIB_POLICY_FIXTURE='"$(abspath $(srcdir))/data/pgrac_fenced_cib_policy.xml"' \
		-I$(top_srcdir)/src/bin/pgrac_fenced $< \
		$(top_builddir)/src/bin/pgrac_fenced/pgrac_fenced_cib.o \
		$(top_builddir)/src/common/libpgcommon.a $(top_builddir)/src/port/libpgport.a \
		$(LDFLAGS) $(LDFLAGS_EX) $(PACEMAKER_LIBS) $(LIBS) -o $@

# PGRAC: explicit read-only smoke, not an automatic test or installed utility.
probe_pgrac_fenced_cib: probe_pgrac_fenced_cib.c \
		$(top_builddir)/src/bin/pgrac_fenced/pgrac_fenced_cib.o
	$(CC) $(CFLAGS) $(CPPFLAGS) -I$(top_srcdir)/src/bin/pgrac_fenced $< \
		$(top_builddir)/src/bin/pgrac_fenced/pgrac_fenced_cib.o \
		$(top_builddir)/src/common/libpgcommon.a $(top_builddir)/src/port/libpgport.a \
		$(LDFLAGS) $(LDFLAGS_EX) $(PACEMAKER_LIBS) $(LIBS) -o $@

test_pgrac_fenced_config: test_pgrac_fenced_config.c unit_test.h \
		data/pgrac_fence_map_v2_fixture.h \
		$(PGRAC_FENCED_CONFIG_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-I$(top_srcdir)/src/bin/pgrac_fenced $< \
		$(PGRAC_FENCED_CONFIG_O) \
		$(top_builddir)/src/common/libpgcommon.a \
		$(top_builddir)/src/port/libpgport.a $(LDFLAGS) -lssl -lcrypto -o $@

PGRAC_FENCED_CORE_O = \
	$(top_builddir)/src/bin/pgrac_fenced/pgrac_fenced_core.o
test_pgrac_fenced_core: test_pgrac_fenced_core.c unit_test.h \
		$(PGRAC_FENCED_CORE_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-I$(top_srcdir)/src/bin/pgrac_fenced $< \
		$(PGRAC_FENCED_CORE_O) -o $@

PGRAC_FENCED_SCHEDULE_O = \
	$(top_builddir)/src/bin/pgrac_fenced/pgrac_fenced_schedule.o
test_pgrac_fenced_schedule: test_pgrac_fenced_schedule.c unit_test.h \
		$(PGRAC_FENCED_SCHEDULE_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-I$(top_srcdir)/src/bin/pgrac_fenced $< \
		$(PGRAC_FENCED_SCHEDULE_O) -o $@

PGRAC_FENCED_JOURNAL_O = \
	$(top_builddir)/src/bin/pgrac_fenced/pgrac_fenced_journal.o \
	$(top_builddir)/src/bin/pgrac_fenced/pgrac_fenced_journal_intent.o
# PGRAC: real frontend command encoder, not a test-only schema implementation.
PGRAC_FENCED_TARGET_COMMAND_O = $(top_builddir)/src/bin/pgrac_fenced/pgrac_fenced_target_command.o
# PGRAC: production owner checks; only external actions are test boundaries.
test_pgrac_fenced_pacemaker_owned: test_pgrac_fenced_pacemaker_owned.c unit_test.h \
		data/pgrac_fence_map_v2_fixture.h \
		$(top_builddir)/src/bin/pgrac_fenced/pgrac_fenced_pacemaker_owned.o \
		$(PGRAC_FENCED_CONFIG_O) $(PGRAC_FENCED_TARGET_COMMAND_O) $(PGRAC_FENCED_JOURNAL_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) -I$(top_srcdir)/src/bin/pgrac_fenced $< \
		$(top_builddir)/src/bin/pgrac_fenced/pgrac_fenced_pacemaker_owned.o \
		$(PGRAC_FENCED_CONFIG_O) $(PGRAC_FENCED_TARGET_COMMAND_O) $(PGRAC_FENCED_JOURNAL_O) \
		$(top_builddir)/src/common/libpgcommon.a $(top_builddir)/src/port/libpgport.a \
		$(LDFLAGS) $(LIBS) -o $@
# PGRAC: strict observations do not populate the independent proof readback.
test_pgrac_fenced_target_request: test_pgrac_fenced_target_request.c unit_test.h \
		data/pgrac_fence_map_v2_fixture.h \
		$(top_builddir)/src/bin/pgrac_fenced/pgrac_fenced_target_request.o \
		$(top_builddir)/src/bin/pgrac_fenced/pgrac_fenced_target_reply.o \
		$(PGRAC_FENCED_CONFIG_O) $(PGRAC_FENCED_TARGET_COMMAND_O) $(PGRAC_FENCED_JOURNAL_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) -I$(top_srcdir)/src/bin/pgrac_fenced $< \
		$(top_builddir)/src/bin/pgrac_fenced/pgrac_fenced_target_request.o \
		$(top_builddir)/src/bin/pgrac_fenced/pgrac_fenced_target_reply.o \
		$(PGRAC_FENCED_CONFIG_O) $(PGRAC_FENCED_TARGET_COMMAND_O) $(PGRAC_FENCED_JOURNAL_O) \
		$(top_builddir)/src/common/libpgcommon.a $(top_builddir)/src/port/libpgport.a \
		$(LDFLAGS) $(LIBS) -o $@
test_pgrac_fenced_target_client: test_pgrac_fenced_target_client.c unit_test.h \
		$(top_builddir)/src/bin/pgrac_fenced/pgrac_fenced_target_client.o
	$(CC) $(CFLAGS) $(CPPFLAGS) -I$(top_srcdir)/src/bin/pgrac_fenced $< \
		$(top_builddir)/src/bin/pgrac_fenced/pgrac_fenced_target_client.o \
		$(top_builddir)/src/common/libpgcommon.a $(top_builddir)/src/port/libpgport.a \
		$(LDFLAGS) $(LIBS) -o $@
test_pgrac_fenced_target_reply: test_pgrac_fenced_target_reply.c unit_test.h \
		$(top_builddir)/src/bin/pgrac_fenced/pgrac_fenced_target_reply.o \
		$(PGRAC_FENCED_TARGET_COMMAND_O) $(PGRAC_FENCED_JOURNAL_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) -I$(top_srcdir)/src/bin/pgrac_fenced $< \
		$(top_builddir)/src/bin/pgrac_fenced/pgrac_fenced_target_reply.o \
		$(PGRAC_FENCED_TARGET_COMMAND_O) $(PGRAC_FENCED_JOURNAL_O) \
		$(top_builddir)/src/common/libpgcommon.a $(top_builddir)/src/port/libpgport.a \
		$(LDFLAGS) $(LIBS) -o $@
test_pgrac_fenced_target_command: test_pgrac_fenced_target_command.c unit_test.h \
		$(PGRAC_FENCED_TARGET_COMMAND_O) $(PGRAC_FENCED_JOURNAL_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) -I$(top_srcdir)/src/bin/pgrac_fenced $< \
		$(PGRAC_FENCED_TARGET_COMMAND_O) $(PGRAC_FENCED_JOURNAL_O) \
		$(top_builddir)/src/common/libpgcommon.a $(top_builddir)/src/port/libpgport.a \
		$(LDFLAGS) $(LIBS) -o $@
PGRAC_FENCED_RUNTIME_O = \
	$(top_builddir)/src/bin/pgrac_fenced/pgrac_fenced_runtime.o
test_pgrac_fenced_journal: test_pgrac_fenced_journal.c unit_test.h \
		$(PGRAC_FENCED_JOURNAL_O) $(PGRAC_FENCED_RUNTIME_O) \
		$(top_builddir)/src/bin/pgrac_fenced/pgrac_fenced_ctl.o
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-I$(top_srcdir)/src/bin/pgrac_fenced $< \
		$(PGRAC_FENCED_JOURNAL_O) $(PGRAC_FENCED_RUNTIME_O) \
		$(top_builddir)/src/bin/pgrac_fenced/pgrac_fenced_ctl.o \
		$(top_builddir)/src/common/libpgcommon.a \
		$(top_builddir)/src/port/libpgport.a $(LDFLAGS) -lssl -lcrypto -o $@

PGRAC_FENCED_IPMI_O = \
	$(top_builddir)/src/bin/pgrac_fenced/pgrac_fenced_ipmi.o
PGRAC_FENCED_PROVIDER_O = \
	$(top_builddir)/src/bin/pgrac_fenced/pgrac_fenced_provider.o \
	$(PGRAC_FENCED_IPMI_O) $(PGRAC_FENCED_JOURNAL_O)
test_pgrac_fenced_provider: test_pgrac_fenced_provider.c unit_test.h \
		$(PGRAC_FENCED_PROVIDER_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-I$(top_srcdir)/src/bin/pgrac_fenced $< \
		$(PGRAC_FENCED_PROVIDER_O) \
		$(top_builddir)/src/common/libpgcommon.a \
		$(top_builddir)/src/port/libpgport.a $(LDFLAGS) -lssl -lcrypto -o $@

test_pgrac_fenced_process_group: test_pgrac_fenced_process_group.c unit_test.h \
        $(top_srcdir)/src/bin/pgrac_fenced/pgrac_fenced_provider.c \
        $(PGRAC_FENCED_IPMI_O) $(PGRAC_FENCED_JOURNAL_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-I$(top_srcdir)/src/bin/pgrac_fenced $< \
		$(PGRAC_FENCED_IPMI_O) $(PGRAC_FENCED_JOURNAL_O) \
		$(top_builddir)/src/common/libpgcommon.a \
		$(top_builddir)/src/port/libpgport.a $(LDFLAGS) -lssl -lcrypto -o $@

PGRAC_FENCED_OPERATION_O = \
	$(PGRAC_FENCED_CONFIG_O) \
	$(top_builddir)/src/bin/pgrac_fenced/pgrac_fenced_operation.o \
	$(top_builddir)/src/bin/pgrac_fenced/pgrac_fenced_provider.o \
	$(PGRAC_FENCED_IPMI_O) \
	$(PGRAC_FENCED_JOURNAL_O) \
	$(top_builddir)/src/common/pgrac_external_fence_protocol.o
PGRAC_FENCED_SESSION_O = \
	$(top_builddir)/src/bin/pgrac_fenced/pgrac_fenced_session.o
PGRAC_FENCED_DISPATCH_O = \
	$(top_builddir)/src/bin/pgrac_fenced/pgrac_fenced_dispatch.o
test_pgrac_fenced_operation: test_pgrac_fenced_operation.c unit_test.h \
		data/pgrac_fence_map_v2_fixture.h \
		$(PGRAC_FENCED_OPERATION_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-I$(top_srcdir)/src/bin/pgrac_fenced $< \
		$(PGRAC_FENCED_OPERATION_O) \
		$(top_builddir)/src/common/libpgcommon.a \
		$(top_builddir)/src/port/libpgport.a $(LDFLAGS) -lssl -lcrypto -o $@

PGRAC_FENCED_REJOIN_O = \
	$(top_builddir)/src/bin/pgrac_fenced/pgrac_fenced_rejoin.o
test_pgrac_fenced_rejoin: test_pgrac_fenced_rejoin.c unit_test.h \
		$(PGRAC_FENCED_OPERATION_O) $(PGRAC_FENCED_REJOIN_O) $(PGRAC_FENCED_TARGET_COMMAND_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-I$(top_srcdir)/src/bin/pgrac_fenced $< \
		$(PGRAC_FENCED_OPERATION_O) $(PGRAC_FENCED_REJOIN_O) $(PGRAC_FENCED_TARGET_COMMAND_O) \
		$(top_builddir)/src/common/libpgcommon.a \
		$(top_builddir)/src/port/libpgport.a $(LDFLAGS) -lssl -lcrypto -o $@

PGRAC_FENCED_REJOIN_ASYNC_O = \
	$(top_builddir)/src/bin/pgrac_fenced/pgrac_fenced_rejoin_async.o
test_pgrac_fenced_rejoin_async: test_pgrac_fenced_rejoin_async.c unit_test.h \
		$(PGRAC_FENCED_OPERATION_O) $(PGRAC_FENCED_REJOIN_O) \
		$(PGRAC_FENCED_REJOIN_ASYNC_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-I$(top_srcdir)/src/bin/pgrac_fenced $< \
		$(PGRAC_FENCED_OPERATION_O) $(PGRAC_FENCED_REJOIN_O) \
		$(PGRAC_FENCED_REJOIN_ASYNC_O) \
		$(top_builddir)/src/common/libpgcommon.a \
		$(top_builddir)/src/port/libpgport.a $(LDFLAGS) -lssl -lcrypto -o $@

test_pgrac_fenced_session: test_pgrac_fenced_session.c unit_test.h \
		$(PGRAC_FENCED_OPERATION_O) $(PGRAC_FENCED_CORE_O) \
		$(PGRAC_FENCED_SESSION_O) $(PGRAC_FENCED_DISPATCH_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-I$(top_srcdir)/src/bin/pgrac_fenced $< \
		$(PGRAC_FENCED_OPERATION_O) $(PGRAC_FENCED_CORE_O) \
		$(PGRAC_FENCED_SESSION_O) $(PGRAC_FENCED_DISPATCH_O) \
		$(top_builddir)/src/common/libpgcommon.a \
		$(top_builddir)/src/port/libpgport.a $(LDFLAGS) -lssl -lcrypto -o $@

PGRAC_FENCED_ASYNC_O = \
	$(top_builddir)/src/bin/pgrac_fenced/pgrac_fenced_async.o
test_pgrac_fenced_async: test_pgrac_fenced_async.c unit_test.h \
		$(PGRAC_FENCED_OPERATION_O) $(PGRAC_FENCED_ASYNC_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-I$(top_srcdir)/src/bin/pgrac_fenced $< \
		$(PGRAC_FENCED_OPERATION_O) $(PGRAC_FENCED_ASYNC_O) \
		$(top_builddir)/src/common/libpgcommon.a \
		$(top_builddir)/src/port/libpgport.a $(LDFLAGS) -lssl -lcrypto -o $@

PGRAC_FENCED_COORDINATOR_O = \
	$(top_builddir)/src/bin/pgrac_fenced/pgrac_fenced_coordinator.o \
	$(top_builddir)/src/bin/pgrac_fenced/pgrac_fenced_schedule.o \
	$(PGRAC_FENCED_ASYNC_O) $(PGRAC_FENCED_SESSION_O)
test_pgrac_fenced_coordinator: test_pgrac_fenced_coordinator.c unit_test.h \
		$(PGRAC_FENCED_OPERATION_O) $(PGRAC_FENCED_CORE_O) \
		$(PGRAC_FENCED_COORDINATOR_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-I$(top_srcdir)/src/bin/pgrac_fenced $< \
		$(PGRAC_FENCED_OPERATION_O) $(PGRAC_FENCED_CORE_O) \
		$(PGRAC_FENCED_COORDINATOR_O) \
		$(top_builddir)/src/common/libpgcommon.a \
		$(top_builddir)/src/port/libpgport.a $(LDFLAGS) -lssl -lcrypto -o $@

PGRAC_FENCED_REJOIN_COORDINATOR_O = \
	$(top_builddir)/src/bin/pgrac_fenced/pgrac_fenced_rejoin_coordinator.o
test_pgrac_fenced_rejoin_coordinator: \
		test_pgrac_fenced_rejoin_coordinator.c unit_test.h \
		$(PGRAC_FENCED_OPERATION_O) $(PGRAC_FENCED_CORE_O) \
		$(PGRAC_FENCED_REJOIN_O) $(PGRAC_FENCED_REJOIN_ASYNC_O) \
		$(PGRAC_FENCED_COORDINATOR_O) $(PGRAC_FENCED_REJOIN_COORDINATOR_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-I$(top_srcdir)/src/bin/pgrac_fenced $< \
		$(PGRAC_FENCED_OPERATION_O) $(PGRAC_FENCED_CORE_O) \
		$(PGRAC_FENCED_REJOIN_O) $(PGRAC_FENCED_REJOIN_ASYNC_O) \
		$(PGRAC_FENCED_COORDINATOR_O) $(PGRAC_FENCED_REJOIN_COORDINATOR_O) \
		$(top_builddir)/src/common/libpgcommon.a \
		$(top_builddir)/src/port/libpgport.a $(LDFLAGS) -lssl -lcrypto -o $@

pgrac_fenced_live_rejoin_client: pgrac_fenced_live_rejoin_client.c \
		$(top_builddir)/src/common/pgrac_external_fence_protocol.o
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-I$(top_srcdir)/src/bin/pgrac_fenced $< \
		$(top_builddir)/src/common/pgrac_external_fence_protocol.o \
		$(top_builddir)/src/common/libpgcommon.a \
		$(top_builddir)/src/port/libpgport.a $(LDFLAGS) -lssl -lcrypto -o $@

test_pgrac_fenced_ipmi: test_pgrac_fenced_ipmi.c unit_test.h \
		$(PGRAC_FENCED_IPMI_O) \
		$(top_builddir)/src/bin/pgrac_fenced/pgrac_fenced_provider.o $(PGRAC_FENCED_JOURNAL_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-I$(top_srcdir)/src/bin/pgrac_fenced $< \
		$(PGRAC_FENCED_IPMI_O) \
		$(top_builddir)/src/bin/pgrac_fenced/pgrac_fenced_provider.o $(PGRAC_FENCED_JOURNAL_O) \
		$(top_builddir)/src/common/libpgcommon.a \
		$(top_builddir)/src/port/libpgport.a $(LDFLAGS) -lssl -lcrypto -o $@

PGRAC_FENCED_IPMI_FEXECVE_O = pgrac_fenced_ipmi_fexecve.o
$(PGRAC_FENCED_IPMI_FEXECVE_O): \
		$(top_srcdir)/src/bin/pgrac_fenced/pgrac_fenced_ipmi.c \
		$(top_srcdir)/src/bin/pgrac_fenced/pgrac_fenced_ipmi.h Makefile
	$(CC) $(CFLAGS) $(CPPFLAGS) -DHAVE_FEXECVE \
		-Dsetpgid=fixture_ipmi_setpgid -Dgetpgid=fixture_ipmi_getpgid \
		-Dgetsid=fixture_ipmi_getsid \
		-I$(top_srcdir)/src/bin/pgrac_fenced -c $< -o $@

test_pgrac_fenced_ipmi_exec: test_pgrac_fenced_ipmi_exec.c unit_test.h \
		$(PGRAC_FENCED_IPMI_FEXECVE_O) \
		$(top_builddir)/src/bin/pgrac_fenced/pgrac_fenced_provider.o $(PGRAC_FENCED_JOURNAL_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-I$(top_srcdir)/src/bin/pgrac_fenced $< \
		$(PGRAC_FENCED_IPMI_FEXECVE_O) \
		$(top_builddir)/src/bin/pgrac_fenced/pgrac_fenced_provider.o $(PGRAC_FENCED_JOURNAL_O) \
		$(top_builddir)/src/common/libpgcommon.a \
		$(top_builddir)/src/port/libpgport.a $(LDFLAGS) -lssl -lcrypto -o $@

PGRAC_FENCED_CTL_O = \
	$(top_builddir)/src/bin/pgrac_fenced/pgrac_fenced_ctl.o
test_pgrac_fenced_ctl: test_pgrac_fenced_ctl.c unit_test.h \
		$(PGRAC_FENCED_CTL_O) $(PGRAC_FENCED_JOURNAL_O) \
		$(PGRAC_EXTERNAL_FENCE_PROTOCOL_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-I$(top_srcdir)/src/bin/pgrac_fenced $< \
		$(PGRAC_FENCED_CTL_O) $(PGRAC_FENCED_JOURNAL_O) \
		$(PGRAC_EXTERNAL_FENCE_PROTOCOL_O) \
		$(top_builddir)/src/common/libpgcommon.a \
		$(CLUSTER_UNIT_PORT_LIBS) $(LDFLAGS) -lssl -lcrypto -o $@

CLUSTER_FENCE_AUTHORITY_O = $(top_builddir)/src/backend/cluster/cluster_fence_authority.o
test_cluster_write_fence_durable: test_cluster_write_fence_durable.c unit_test.h \
		$(CLUSTER_FENCE_AUTHORITY_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_FENCE_AUTHORITY_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

CLUSTER_WRITE_FENCE_O = $(top_builddir)/src/backend/cluster/cluster_write_fence.o
# PGRAC: real publisher with a deterministic pause; no hook in installed code.
cluster_write_fence_renewal_unit.o: $(top_srcdir)/src/backend/cluster/cluster_write_fence.c
	$(CC) $(CFLAGS) $(CPPFLAGS) -DUSE_CLUSTER_UNIT -c $< -o $@

test_cluster_write_fence_cache: test_cluster_write_fence_cache.c unit_test.h \
		cluster_write_fence_renewal_unit.o $(CLUSTER_MEMBERSHIP_O) $(CLUSTER_EPOCH_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< cluster_write_fence_renewal_unit.o $(CLUSTER_MEMBERSHIP_O) \
		$(CLUSTER_EPOCH_O) -lpthread \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-5.6a D1: test_cluster_recovery_anchor links cluster_recovery_anchor.o
# and exercises the pure image classification plus a real torn-safe read/
# write round trip (with .bak fallback) against a temp dir.  The fd.c
# openers, pg_fsync, durable_rename and the ereport machinery are stubbed
# locally; CRC32C comes from libpgport, so no PG backend is needed.
CLUSTER_RECOVERY_ANCHOR_O = $(top_builddir)/src/backend/cluster/cluster_recovery_anchor.o
test_cluster_recovery_anchor: test_cluster_recovery_anchor.c unit_test.h \
		$(CLUSTER_RECOVERY_ANCHOR_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_RECOVERY_ANCHOR_O) \
		$(top_builddir)/src/common/libpgcommon.a \
		$(CLUSTER_UNIT_PORT_LIBS) $(LDFLAGS) $(filter-out -lpgcommon -lpgport,$(LIBS)) -o $@

# spec-6.14a D1: test_cluster_gcs_reqid exercises the pure request-id domain
# helpers (cluster_gcs_reqid.h, c.h-only); links libpgport for pg_printf.
test_cluster_gcs_reqid: test_cluster_gcs_reqid.c unit_test.h
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-6.14 D1: test_cluster_shared_catalog links cluster_shared_catalog.o
# (the pure vet predicate + "non-temp = shared" routing criterion).  The
# module depends only on c.h, so it links standalone with no PG backend
# symbols and no libpgport.
CLUSTER_SHARED_CATALOG_O = $(top_builddir)/src/backend/cluster/cluster_shared_catalog.o
test_cluster_shared_catalog: test_cluster_shared_catalog.c unit_test.h \
		$(CLUSTER_SHARED_CATALOG_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_SHARED_CATALOG_O) \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-6.14 D6: test_cluster_oid_lease links cluster_oid_lease.o (the pure
# lease math + torn-safe authority file I/O).  fd.c openers, pg_fsync,
# durable_rename and the ereport machinery are stubbed locally; CRC32C comes
# from libpgport.  The shmem/refill layer (cluster_oid_lease_shmem.o) needs the
# full backend and is exercised by the TAP suite, not here.
CLUSTER_OID_LEASE_O = $(top_builddir)/src/backend/cluster/cluster_oid_lease.o
test_cluster_oid_lease: test_cluster_oid_lease.c unit_test.h \
		$(CLUSTER_OID_LEASE_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_OID_LEASE_O) \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-6.15b D1/D2: test_cluster_xid_authority links cluster_xid_authority.o
# (the shared XID authority + native-era prehistory: torn-safe file I/O,
# seal/flag monotonicity, prehistory publish/adopt byte round trip).  fd.c
# openers, pg_fsync, durable_rename and the ereport machinery are stubbed
# locally; CRC32C comes from libpgport.  The startup wiring (bootstrap adopt,
# StartupXLOG horizon merge, shutdown-checkpoint publish) is TAP territory.
# GCS-race round-2 review F1: the provable_full judge widens through
# cluster_xid_widen, so cluster_xid_stripe.o joins the link (its runtime
# wrapper deps are abort-stubbed; only the pure widen path runs).
CLUSTER_XID_AUTHORITY_O = $(top_builddir)/src/backend/cluster/cluster_xid_authority.o \
	$(top_builddir)/src/backend/cluster/cluster_xid_prehistory.o \
	$(top_builddir)/src/backend/cluster/cluster_xid_stripe.o
test_cluster_xid_authority: test_cluster_xid_authority.c unit_test.h \
		$(CLUSTER_XID_AUTHORITY_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_XID_AUTHORITY_O) \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@


# spec-6.14 D5: test_cluster_relmap_authority links cluster_relmap_authority.o
# (the two-phase pending/committed authority substrate).  fd.c + ereport
# stubbed locally; CRC32C from libpgport.  The write-path activation (relmapper
# hook, publish-then-invalidate, crash arbitration) is exercised by TAP.
CLUSTER_RELMAP_AUTHORITY_O = $(top_builddir)/src/backend/cluster/cluster_relmap_authority.o
test_cluster_relmap_consumer.inc: $(top_srcdir)/src/backend/utils/cache/relmapper.c Makefile
	awk '/^cluster_read_relmap_from_authority\(/ { print "static void"; emit=1; n++ } \
	     emit { print } /^}/ { emit=0 } END { if (n != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
test_cluster_relmap_authority: test_cluster_relmap_authority.c unit_test.h \
		test_cluster_relmap_consumer.inc $(CLUSTER_RELMAP_AUTHORITY_O) \
		$(top_srcdir)/src/include/common/relmap.h $(top_builddir)/src/common/libpgcommon_srv.a
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_RELMAP_AUTHORITY_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-5.6 Da2: test_cluster_cf_storage links cluster_cf_storage.o (migration
# + symlink + storage rename-contract) plus cluster_cf_authority.o (the
# migrate path writes the shared authority).  Same local stub set as the
# authority test; CRC32C from libpgport, no PG backend.
CLUSTER_CF_STORAGE_O = $(top_builddir)/src/backend/cluster/cluster_cf_storage.o
test_cluster_cf_storage: test_cluster_cf_storage.c unit_test.h \
		$(CLUSTER_CF_STORAGE_O) $(CLUSTER_CF_AUTHORITY_O) $(top_builddir)/src/common/libpgcommon.a
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_CF_STORAGE_O) $(CLUSTER_CF_AUTHORITY_O) \
		$(top_builddir)/src/common/libpgcommon.a \
		$(CLUSTER_UNIT_PORT_LIBS) $(LDFLAGS) $(filter-out -lpgcommon -lpgport,$(LIBS)) -o $@

# spec-5.6 Db1: test_cluster_cf_enqueue links cluster_cf_enqueue.o (the pure
# resid encoder).  No PG backend deps beyond the Assert hook.
CLUSTER_CF_ENQUEUE_O = $(top_builddir)/src/backend/cluster/cluster_cf_enqueue.o
CLUSTER_LOCK_OWNER_O = $(top_builddir)/src/backend/cluster/cluster_lock_owner.o
# PGRAC: standalone test object rules do not generate backend header dependencies.
# Keep copyable-owner/registry layouts consistent across all linked objects.
# Author: SqlRush <sqlrush@gmail.com>
$(CLUSTER_LOCK_OWNER_O) $(CLUSTER_CF_ENQUEUE_O) $(CLUSTER_CONTROL_REQUEST_O) $(CLUSTER_CONTROL_RETIRE_O): \
		$(top_srcdir)/src/include/cluster/cluster_lock_owner.h \
		$(top_srcdir)/src/include/cluster/cluster_lock_acquire.h \
		$(top_srcdir)/src/include/cluster/cluster_control_request.h
test_cluster_cf_enqueue: test_cluster_cf_enqueue.c unit_test.h \
		$(CLUSTER_CF_ENQUEUE_O) $(CLUSTER_LOCK_OWNER_O) $(top_builddir)/src/backend/cluster/cluster_control_request.o \
		$(CLUSTER_LMD_WAIT_STATE_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_CF_ENQUEUE_O) $(CLUSTER_LOCK_OWNER_O) $(top_builddir)/src/backend/cluster/cluster_control_request.o \
		$(CLUSTER_LMD_WAIT_STATE_O) $(CLUSTER_UNIT_PORT_LIBS) -o $@

# PGRAC: test the actual WALR caller through the stable control owner.
# Author: SqlRush <sqlrush@gmail.com>
test_cluster_control_walr.inc: $(top_srcdir)/src/backend/cluster/cluster_wal_retention.c Makefile
	awk '/^#define CLUSTER_WALR_NATIVE_TAG_MAGIC/ { print } \
	     /^(walr_native_locktag_init|walr_request_has_native_lock|walr_native_lock_release_or_fatal|walr_request_finish_native|walr_request_acquire_actual|walr_convert_finish_native|walr_request_convert_actual|walr_request_release_actual)\(/ { print prev; emit=1; count++ } \
	     emit { print } /^}/ { emit=0 } { prev=$$0 } \
	     END { if (count != 8) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

# PGRAC: actual copyable IR callers use production ownership/registry objects.
# Author: SqlRush <sqlrush@gmail.com>
test_cluster_control_ir_plan.inc: $(top_srcdir)/src/backend/cluster/cluster_recovery_merge.c Makefile
	awk '/^#define CLUSTER_RECOVERY_FENCE_PLAN_MAGIC/ { print; constants++ } \
	     /^typedef struct ClusterRecoveryFenceOrigin \{/ || /^struct ClusterRecoveryFencePlan \{/ { emit=1; types++ } \
	     /^(recovery_fence_plan_valid|recovery_fence_plan_release_members|recovery_fence_plan_find_origin|cluster_recovery_merge_fence_plan_acquire_serial|cluster_recovery_merge_fence_plan_revalidate_nowait|cluster_recovery_merge_fence_plan_authority|cluster_recovery_merge_fence_plan_release_serial|cluster_recovery_merge_fence_plan_destroy)\(/ { print prev; emit=1; count++ } \
	     emit { print } /^}/ { emit=0 } { prev=$$0 } \
	     END { if (constants != 1 || types != 2 || count != 8) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_control_ir: test_cluster_control_ir.c test_cluster_cf_enqueue.c unit_test.h \
		test_cluster_control_ir_plan.inc \
		cluster_thread_recovery_authority_test.o \
		$(CLUSTER_IR_O) $(CLUSTER_IR_LOCK_O) $(CLUSTER_CF_ENQUEUE_O) \
		$(CLUSTER_LOCK_OWNER_O) $(CLUSTER_CONTROL_REQUEST_O) $(CLUSTER_LMD_WAIT_STATE_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		cluster_thread_recovery_authority_test.o \
		$(CLUSTER_IR_O) $(CLUSTER_IR_LOCK_O) $(CLUSTER_CF_ENQUEUE_O) \
		$(CLUSTER_LOCK_OWNER_O) $(CLUSTER_CONTROL_REQUEST_O) $(CLUSTER_LMD_WAIT_STATE_O) \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

test_cluster_bgwriter_before_sleep.inc: $(top_srcdir)/src/backend/postmaster/bgwriter.c Makefile
	awk '/A nested WALR release can consume/ { emit=1; next } \
	     emit && /^#endif/ { emit=0; end++ } emit { print; if (/SetLatch\(MyLatch\)/) wakes++ } \
	     END { if (end != 1 || wakes != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_bgwriter_retire_ack.inc: $(top_srcdir)/src/backend/cluster/cluster_control_retire.c Makefile
	awk '/^(cluster_control_retire_cut|control_cut_current|control_receive_ack)\(/ { print previous; emit=1; n++ } \
	     emit { print } emit && /^}/ { emit=0 } { previous=$$0 } \
	     END { if (n != 3 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

clean distclean maintainer-clean: clean-bgwriter-before-sleep
.PHONY: clean-bgwriter-before-sleep
clean-bgwriter-before-sleep:
	rm -f test_cluster_bgwriter_before_sleep.inc test_cluster_bgwriter_before_sleep.inc.tmp \
		test_cluster_bgwriter_retire_ack.inc test_cluster_bgwriter_retire_ack.inc.tmp

test_cluster_control_walr: test_cluster_control_walr.c test_cluster_cf_enqueue.c \
		test_cluster_control_walr.inc test_cluster_bgwriter_before_sleep.inc test_cluster_bgwriter_retire_ack.inc unit_test.h \
		$(CLUSTER_CF_ENQUEUE_O) $(CLUSTER_LOCK_OWNER_O) $(CLUSTER_CONTROL_REQUEST_O) $(CLUSTER_LMD_WAIT_STATE_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_CF_ENQUEUE_O) $(CLUSTER_LOCK_OWNER_O) $(CLUSTER_CONTROL_REQUEST_O) \
		$(CLUSTER_LMD_WAIT_STATE_O) $(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-5.6 Dc4: test_cluster_cf_stats links cluster_cf_stats.o (the CF
# observability counters); ShmemInitStruct + region register stubbed locally.
CLUSTER_CF_STATS_O = $(top_builddir)/src/backend/cluster/cluster_cf_stats.o
test_cluster_cf_stats: test_cluster_cf_stats.c unit_test.h \
		$(CLUSTER_CF_STATS_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_CF_STATS_O) \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-5.6 increment (iii): test_cluster_cf_phase2 links cluster_cf_phase2.o
# (the cross-node rename-contract rendezvous).  The probe/ack file I/O and the
# rendezvous decision are exercised against a temp dir; ereport / fd.c openers /
# GetCurrentTimestamp / the verify_or_fail deps are stubbed locally; CRC32C +
# pg_usleep from libpgport, no PG backend.
CLUSTER_CF_PHASE2_O = $(top_builddir)/src/backend/cluster/cluster_cf_phase2.o
test_cluster_cf_phase2: test_cluster_cf_phase2.c unit_test.h \
		$(CLUSTER_CF_PHASE2_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_CF_PHASE2_O) \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-6.2 D0: test_cluster_terminal_authority links the pure Smart Fusion
# terminal-authority decision layer.  It has no backend dependencies beyond the
# Assert hook.
CLUSTER_TERMINAL_AUTHORITY_O = $(top_builddir)/src/backend/cluster/cluster_terminal_authority.o
test_cluster_terminal_authority: test_cluster_terminal_authority.c unit_test.h \
		$(CLUSTER_TERMINAL_AUTHORITY_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_TERMINAL_AUTHORITY_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-3.12 D6: test_cluster_retention links cluster_undo_retention.o (the two
# pure retention predicates) standalone.  cluster_undo_retention.c references
# only scn_time_cmp(), which the test stubs locally, so no PG backend is needed.
CLUSTER_UNDO_RETENTION_O = $(top_builddir)/src/backend/cluster/cluster_undo_retention.o

# spec-3.14 D1/§2.2: test_cluster_visibility_variants links the resolver
# object (pure verdict functions). cluster_visibility_resolve.c references
# only ITL/TT/subtrans helpers behind the verdict layer; the verdict
# functions themselves need no PG backend, so we stub nothing.
CLUSTER_VIS_VERDICT_O = $(top_builddir)/src/backend/cluster/cluster_visibility_verdict.o

# spec-3.15 D1: pure 2PC record serialize/parse (CRC32C from libpgport).
CLUSTER_TT_2PC_RECORD_O = $(top_builddir)/src/backend/cluster/cluster_tt_2pc_record.o
test_cluster_tt_2pc: test_cluster_tt_2pc.c unit_test.h \
		$(CLUSTER_TT_2PC_RECORD_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-DTT_2PC_SOURCE_PATH='"$(abspath $(top_srcdir))/src/backend/cluster/cluster_tt_2pc.c"' \
		-DTWOPHASE_SOURCE_PATH='"$(abspath $(top_srcdir))/src/backend/access/transam/twophase.c"' \
		$< \
		$(CLUSTER_TT_2PC_RECORD_O) \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@
# F-D-31: the staged two-phase TT finish, linked as the product object.
test_cluster_tt_2pc_finish: test_cluster_tt_2pc_finish.c unit_test.h \
		$(top_builddir)/src/backend/cluster/cluster_tt_2pc.o $(CLUSTER_TT_2PC_RECORD_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(top_builddir)/src/backend/cluster/cluster_tt_2pc.o \
		$(CLUSTER_TT_2PC_RECORD_O) $(CLUSTER_UNIT_PORT_LIBS) $(LDFLAGS) -o $@
test_cluster_visibility_variants: test_cluster_visibility_variants.c unit_test.h \
		$(CLUSTER_VIS_VERDICT_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VIS_VERDICT_O) \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-5.22f D6-1: test_cluster_vis_undo_verdict_map links the same pure
# verdict object (cluster_visibility_verdict.o) for the two D6 fresh-ref
# consumer helpers (cluster_vis_from_undo_verdict + cluster_vis_freshref_
# origin_decision).  Both are dependency-free (no PG backend), so nothing is
# stubbed -- identical link recipe to test_cluster_visibility_variants.
test_cluster_vis_undo_verdict_map: test_cluster_vis_undo_verdict_map.c unit_test.h \
		$(CLUSTER_VIS_VERDICT_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VIS_VERDICT_O) \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-7.1a D0/U0: test_cluster_writer_chain links the pure terminal-writer
# outcome -> TM_Result mapping standalone (no buffer / no page / no backend).
CLUSTER_WRITER_CHAIN_O = $(top_builddir)/src/backend/cluster/cluster_writer_chain.o
test_cluster_writer_chain: test_cluster_writer_chain.c unit_test.h \
		$(CLUSTER_WRITER_CHAIN_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_WRITER_CHAIN_O) \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@
test_cluster_retention: test_cluster_retention.c unit_test.h \
		$(CLUSTER_UNDO_RETENTION_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_UNDO_RETENTION_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-3.17 D6: test_cluster_stage3_acceptance — 8 static contract tests
# (L1-L8) pinning the Stage 3 MVCC final surface (catversion / undo opcodes
# + XLR_INFO_MASK / dump categories / SQLSTATE / wait-events count / TT
# enums / BIND reserved).  L7 makes a real call into cluster_tt_slot_recyclable
# so it links cluster_undo_retention.o (scn_time_cmp stubbed locally, same as
# test_cluster_retention).  Header-only otherwise.
test_cluster_stage3_acceptance: test_cluster_stage3_acceptance.c unit_test.h ../../../src/include/cluster/cluster_views.h \
		$(CLUSTER_UNDO_RETENTION_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_UNDO_RETENTION_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-4.14 D6: test_cluster_stage4_acceptance — 10 static contract tests
# (L1-L10) pinning the Stage 4 WAL + recovery + fence final surface
# (catversion / undo opcodes + XLR_INFO_MASK / recovery+fence dump categories /
# recovery+fence SQLSTATE / wait-events count / fence marker_kind + enforcement
# enums / thread-recovery scope enum / undo writeback-boundary enum / dead-bitmap
# width invariant + bit convention).  Header-only — pure enum/macro/computation,
# no external calls, no extra object linked.
test_cluster_stage4_acceptance: test_cluster_stage4_acceptance.c unit_test.h ../../../src/include/cluster/cluster_views.h \
		../../../src/include/cluster/cluster_write_fence.h \
		../../../src/include/cluster/cluster_thread_recovery.h
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-5.19 D8: test_cluster_stage5_integrated_acceptance — 6 static contract
# tests (L1-L6) pinning the Stage 5 (through 5.19) integrated-acceptance
# surface (catversion / undo opcodes + XLR_INFO_MASK / multi-node write-path
# dump categories / acceptance SQLSTATE / wait-events count + multi-node wait
# set / heap-ITL WAL delta 48B width invariant).  Header-only — pure enum/
# macro/struct/computation, no external calls, no extra object linked.
test_cluster_stage5_integrated_acceptance: test_cluster_stage5_integrated_acceptance.c unit_test.h \
		../../../src/include/cluster/cluster_views.h \
		../../../src/include/access/heapam_xlog.h
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-5.21 D3: test_cluster_stage5_beta_acceptance — 6 static contract tests
# (L1-L6) pinning the Stage 5 (through 5.21) beta close-out release surface
# (catversion floor / undo opcodes + XLR_INFO_MASK / reconfig + write-path wait
# roster / beta-acceptance SQLSTATE / wait-events count / 7 RAC core presence
# sentinels).  Header-only — pure enum/macro/struct/computation, no external
# calls, no extra object linked.
test_cluster_stage5_beta_acceptance: test_cluster_stage5_beta_acceptance.c unit_test.h \
		../../../src/include/cluster/cluster_views.h \
		../../../src/include/cluster/cluster_reconfig.h \
		../../../src/include/cluster/cluster_gcs_block.h
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-5.58 D8: test_cluster_stage5_5_cr_acceptance — 6 static contract tests
# (L1-L6) pinning the Stage 5.5 CR read-path band (5.51-5.57) final surface
# (catversion / CR SQLSTATE 53R9F+53R9G / cr+cr_pool+resolver_cache+cr_coord dump
# category roster / admission-policy enum / cross-instance coordinator mode+counter
# enums / wait-events count).  Header-only — pure enum/macro/computation, no
# external calls, no extra object linked.
test_cluster_stage5_5_cr_acceptance: test_cluster_stage5_5_cr_acceptance.c unit_test.h \
		../../../src/include/cluster/cluster_views.h \
		../../../src/include/cluster/cluster_cr_admit.h \
		../../../src/include/cluster/cluster_cr_coordinator_stat.h
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-3.18 D1:  test_cluster_undo_buf links the real undo buffer pool object
# and stubs ShmemInitStruct / LWLock* / cluster_undo_smgr_{read,write}_block
# locally (single-threaded pool-logic test).
CLUSTER_UNDO_BUF_O = $(top_builddir)/src/backend/cluster/storage/cluster_undo_buf.o
test_cluster_undo_buf: test_cluster_undo_buf.c unit_test.h $(CLUSTER_UNDO_BUF_O) \
		$(CLUSTER_UNDO_ROOT_DESCRIPTOR_O) \
		$(top_builddir)/src/backend/cluster/storage/cluster_undo_block0.o \
		$(top_builddir)/src/backend/cluster/storage/cluster_undo_block0_resident.o
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_UNDO_BUF_O) \
		$(CLUSTER_UNDO_ROOT_DESCRIPTOR_O) \
		$(top_builddir)/src/backend/cluster/storage/cluster_undo_block0.o \
		$(top_builddir)/src/backend/cluster/storage/cluster_undo_block0_resident.o \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-4.10 D3a: test_cluster_block_apply links the real single-block
# redo-apply framework object and stubs RestoreBlockImage + the
# merged-recovery window externs (read by the inline PageSetLSN hook) +
# ExceptionalCondition locally.  Exercises cluster_block_apply_decide
# (pure routing truth table) + cluster_block_apply_one dispatch
# (NOOP / UNSUPPORTED empty starter matrix / FPI restore) with fabricated
# decoded records.  The byte-for-byte differential against PG real redo
# (real WAL + heap delta handlers) lands as a cluster_tap in D3b/D6.
test_cluster_block_apply_btree_product.o: $(top_srcdir)/src/backend/cluster/cluster_block_apply_btree.c
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections -c $< -o $@
test_cluster_block_apply: test_cluster_block_apply.c unit_test.h $(CLUSTER_BLOCK_APPLY_O) \
		test_cluster_space_bufpage_product.o
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_BLOCK_APPLY_O) test_cluster_space_bufpage_product.o \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) $(R4_RUNTIME_VIS_TEST_DEAD_STRIP) -o $@

# spec-4.11 D1: test_cluster_thread_apply links the real online thread-recovery
# apply wrapper object and stubs cluster_block_apply_one (its byte-for-byte
# correctness is t/256's job) + the merged-recovery window externs (read by the
# inline PageGetLSN/PageSetLSN hook) + ExceptionalCondition locally.  Exercises
# cluster_thread_apply_decide (pure LSN-gate truth table) + the wrapper's
# NOOP / DONE(idempotent skip) / APPLY / BLOCKED(fail-closed) result mapping
# with fabricated decoded records.  The byte-for-byte differential against PG
# real redo lands as a cluster_tap in t/258 (D6).
CLUSTER_THREAD_APPLY_O = $(top_builddir)/src/backend/cluster/cluster_thread_recovery_apply.o
test_cluster_thread_apply: test_cluster_thread_apply.c unit_test.h $(CLUSTER_THREAD_APPLY_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_THREAD_APPLY_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-4.11 D1 contract: test_cluster_thread_replay exercises the PURE
# block-classification gate (cluster_thread_replay_classify_block, a header
# inline) -- the corruption-critical TARGET / OUT_OF_SCOPE / BLOCKED decision
# the RMW replay engine makes before touching any page.  No cluster object is
# needed (the gate is inline); only libpgcommon/libpgport for the unit harness.
# The engine's byte-for-byte streaming behaviour lands as cluster_tap t/259.
test_cluster_thread_replay_pi.inc: $(top_srcdir)/src/backend/cluster/cluster_thread_recovery_replay.c Makefile
	awk '/^replay_one_block\(/ { print prev; emit=1; count++ } \
	     emit { print } /^}/ { emit=0 } { prev=$$0 } \
	     END { if (count != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_thread_replay_pi: test_cluster_thread_replay_pi.c unit_test.h \
		test_cluster_thread_replay_pi.inc test_cluster_thread_replay_missing.inc \
		test_cluster_thread_replay_stream.inc $(SIDE_XACT_XACTDESC_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(SIDE_XACT_XACTDESC_O) \
		$(CLUSTER_UNIT_PORT_LIBS) $(LDFLAGS) $(R4_RUNTIME_VIS_TEST_DEAD_STRIP) -o $@

test_cluster_thread_replay_missing.inc: $(top_srcdir)/src/backend/cluster/cluster_thread_recovery_replay.c Makefile
	awk '/^typedef struct ClusterThreadMissingRels/ { emit=1; count++ } \
	     /^missing_add\(/ || /^missing_forget_dropped\(/ { print prev; emit=1; count++ } \
	     emit { print } /^}/ { emit=0 } { prev=$$0 } \
	     END { if (count != 3) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_thread_replay_stream.inc: $(top_srcdir)/src/backend/cluster/cluster_thread_recovery_replay.c Makefile
	awk '/^cluster_thread_recovery_replay_stream_ex\(/ { print prev; emit=1; count++ } \
	     emit { print } /^}/ { emit=0 } { prev=$$0 } \
	     END { if (count != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_thread_replay: test_cluster_thread_replay.c unit_test.h
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-4.11 D1 contract: test_cluster_thread_driver exercises the driver's
# PURE decision helpers -- cluster_thread_recovery_should_rethrow (the R13 elevel
# rethrow boundary, amend 1) and cluster_thread_recovery_decide_scope (the
# capability/scope gate).  Both are header inlines, so no cluster object is
# needed; only libpgcommon/libpgport for the unit harness.  The driver's I/O
# behaviour (foreign reader + R13 demotion + fail-closed) lands as cluster_tap
# t/260.
test_cluster_thread_driver: test_cluster_thread_driver.c unit_test.h
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-4.11 D1 contract: test_cluster_thread_orchestrator exercises the
# orchestrator's PURE on_unrecoverable escalation gate
# (cluster_thread_recovery_decide_on_blocked, Q5).  A header inline, so no
# cluster object is needed; only libpgcommon/libpgport.  The orchestrator's I/O
# behaviour (combined visibility pass + durability barrier + 3-way authority +
# partial-apply + R13) lands as cluster_tap t/261.
test_cluster_thread_orchestrator: test_cluster_thread_orchestrator.c unit_test.h
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-4.12 D3: test_cluster_write_fence exercises the PURE cooperative write-fence
# judge cluster_write_fence_decide (a header inline -- no cluster object needed;
# only libpgcommon/libpgport for the unit harness).  The token region + qvotec
# refresh + hot-path gating land as cluster_tap (D8).
test_cluster_write_fence: test_cluster_write_fence.c unit_test.h
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

$(filter-out test_cluster_abort_writer test_cluster_storage_abort_writeback test_cluster_postmaster_lwlock test_cluster_phase_publication test_cluster_checkpoint_cleanup test_cluster_checkpoint_wait_budget test_cluster_checkpoint_error test_cluster_sync_error test_cluster_initdb_wal test_cluster_initdb_base test_cluster_initdb_side test_cluster_initdb_relmap test_cluster_initdb_config test_cluster_initdb_origin test_cluster_initdb_common test_cluster_initdb_tree test_cluster_initdb_cohort test_cluster_cr_dependency test_cluster_lms_native_probe test_cluster_bufmgr_stop test_cluster_r4_itl_capacity test_cluster_ctrc_itl_reuse,$(SIMPLE_TESTS)): %: %.c unit_test.h $(CLUSTER_VERSION_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_VERSION_O) -o $@

# Native CR metadata checks are inline in the shared descriptor definition.
test_cluster_buffer_desc: $(top_srcdir)/src/include/storage/buf_internals.h

# The wire behavior is inline; an updated decoder must rebuild this binary.
test_cluster_r4_wire_codec: test_cluster_r4_wire_codec.c \
		$(top_srcdir)/src/include/cluster/cluster_gcs_block.h

# M7: execute the production insert-end accessor against the exact WAL page
# boundary mappings.  A function-sectioned xlog object lets dead stripping
# retain only the accessor and its unit-only shared-state fixture.
CLUSTER_XLOG_INSERT_END_TEST_O = test_cluster_xlog_insert_end_product.o
$(CLUSTER_XLOG_INSERT_END_TEST_O): $(top_srcdir)/src/backend/access/transam/xlog.c
	$(CC) $(CFLAGS) $(CPPFLAGS) -DUSE_CLUSTER_UNIT -ffunction-sections -fdata-sections \
		-c $< -o $@

test_cluster_xlog_insert_end: test_cluster_xlog_insert_end.c unit_test.h \
		$(CLUSTER_XLOG_INSERT_END_TEST_O)
	$(CC) $(CFLAGS) $(PTHREAD_CFLAGS) $(CPPFLAGS) \
		-DBUFMGR_SOURCE_PATH='"$(abspath $(top_srcdir))/src/backend/storage/buffer/bufmgr.c"' \
		$< $(CLUSTER_XLOG_INSERT_END_TEST_O) $(R4_RUNTIME_VIS_TEST_DEAD_STRIP) \
		$(PTHREAD_LIBS) -o $@

# PGRAC: shared predicates also change the native-body test binaries.
# Author: SqlRush <sqlrush@gmail.com>
test_cluster_clog_startup test_cluster_subtrans_startup test_cluster_multixact_startup \
test_cluster_commit_ts_startup: $(top_srcdir)/src/include/cluster/cluster_native_startup.h

# PGRAC: actual native startup body; SLRU/locks are explicit test boundaries.
# Author: SqlRush <sqlrush@gmail.com>
test_cluster_subtrans_startup: test_cluster_subtrans_startup.c unit_test.h \
		$(top_srcdir)/src/backend/access/transam/subtrans.c \
		$(top_srcdir)/src/include/storage/sync.h $(top_srcdir)/src/include/access/subtrans.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections \
		$< $(R4_RUNTIME_VIS_TEST_DEAD_STRIP) -o $@

# PGRAC: actual SLRU physical write and sync against disposable files.
# Author: SqlRush <sqlrush@gmail.com>
test_cluster_subtrans_durability: test_cluster_subtrans_durability.c unit_test.h \
		$(top_srcdir)/src/backend/access/transam/subtrans.c \
		$(top_srcdir)/src/backend/access/transam/slru.c \
		$(top_srcdir)/src/include/storage/sync.h $(top_srcdir)/src/include/access/subtrans.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections \
		$< $(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(CLUSTER_UNIT_PORT_LIBS) $(LDFLAGS) -o $@

# PGRAC: retain the original configurable fsync error severity.
test_cluster_subtrans_sync_elevel.inc: $(top_srcdir)/src/backend/storage/file/fd.c Makefile
	awk '/^data_sync_elevel\(/ { print "int"; emit=1; count++ } \
	     emit { print } /^}/ { emit=0 } END { if (count != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

# PGRAC: native queue, pending hash and SLRU with forked file writers.
# Author: SqlRush <sqlrush@gmail.com>
test_cluster_subtrans_order: test_cluster_subtrans_order.c unit_test.h test_cluster_subtrans_sync_elevel.inc \
		test_cluster_subtrans_order_fixture.h \
		$(top_srcdir)/src/backend/access/transam/slru.c \
		$(top_srcdir)/src/backend/access/transam/subtrans.c \
		$(top_srcdir)/src/backend/storage/sync/sync.c \
		$(top_srcdir)/src/backend/postmaster/checkpointer.c \
		$(top_srcdir)/src/backend/utils/hash/dynahash.c \
		$(top_srcdir)/src/backend/nodes/list.c $(top_srcdir)/src/common/hashfn.c
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections \
		$< $(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(CLUSTER_UNIT_PORT_LIBS) $(LDFLAGS) -o $@

# PGRAC: actual native startup/trim, explicit memory SLRU boundaries.
# Author: SqlRush <sqlrush@gmail.com>
test_cluster_clog_startup: test_cluster_clog_startup.c unit_test.h \
		$(top_srcdir)/src/backend/access/transam/clog.c
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections \
		$< $(R4_RUNTIME_VIS_TEST_DEAD_STRIP) -o $@

# PGRAC: retained native side startup; memory SLRU/lock boundaries only.
# Author: SqlRush <sqlrush@gmail.com>
test_cluster_multixact_startup: test_cluster_multixact_startup.c unit_test.h \
		$(top_srcdir)/src/backend/access/transam/multixact.c \
		$(top_srcdir)/src/backend/cluster/cluster_mxid_stripe.c
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections \
		$< $(R4_RUNTIME_VIS_TEST_DEAD_STRIP) -o $@

# PGRAC: actual allocation/maintenance bodies with explicit I/O boundaries.
# Author: SqlRush <sqlrush@gmail.com>
test_cluster_multixact_limits: test_cluster_multixact_limits.c unit_test.h \
		$(top_srcdir)/src/backend/access/transam/multixact.c \
		$(top_srcdir)/src/backend/cluster/cluster_mxid_stripe.c
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections \
		$< $(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(CLUSTER_UNIT_PORT_LIBS) $(LDFLAGS) -o $@

# PGRAC: actual MultiXact and SLRU recovery against disposable origin files.
# Author: SqlRush <sqlrush@gmail.com>
test_cluster_multixact_recovery test_cluster_multixact_limits_io: %: %.c unit_test.h \
		$(top_srcdir)/src/backend/access/transam/multixact.c \
		$(top_srcdir)/src/backend/access/transam/slru.c \
		$(top_srcdir)/src/backend/cluster/cluster_mxid_stripe.c \
		$(top_srcdir)/src/backend/cluster/cluster_xid_authority.c
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections \
		$< $(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(CLUSTER_UNIT_PORT_LIBS) $(LDFLAGS) -o $@

test_cluster_commit_ts_startup: test_cluster_commit_ts_startup.c unit_test.h \
		$(top_srcdir)/src/backend/access/transam/commit_ts.c
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections \
		$< $(R4_RUNTIME_VIS_TEST_DEAD_STRIP) -o $@

# test_cluster_guc additionally links cluster_guc.o + cluster_elog.o
# (the test stubs DefineCustomIntVariable so no PG backend is needed).
test_cluster_guc: test_cluster_guc.c unit_test.h $(CLUSTER_VERSION_O) \
		$(CLUSTER_GUC_O) $(CLUSTER_ELOG_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) $(CLUSTER_GUC_O) $(CLUSTER_ELOG_O) -o $@

# test_cluster_shmem additionally links cluster_shmem.o + cluster_guc.o +
# cluster_elog.o (the test stubs RequestAddinShmemSpace, ShmemInitStruct,
# GetCurrentTimestamp, and elog so no PG backend is needed).
test_cluster_shmem: test_cluster_shmem.c unit_test.h $(CLUSTER_VERSION_O) \
		$(CLUSTER_SHMEM_O) $(CLUSTER_GUC_O) $(CLUSTER_ELOG_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) $(CLUSTER_SHMEM_O) $(CLUSTER_GUC_O) $(CLUSTER_ELOG_O) -o $@

# test_cluster_signal links cluster_signal.o.  cluster_signal.c calls
# SetLatch(MyLatch) which needs PG backend; the test stubs both.
test_cluster_signal: test_cluster_signal.c unit_test.h $(CLUSTER_VERSION_O) \
		$(CLUSTER_SIGNAL_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) $(CLUSTER_SIGNAL_O) -o $@

# test_cluster_views links cluster_views.o.  cluster_views.c calls
# fmgr / tuplestore / wait event lookup machinery; the test stubs all
# of them since the unit test only takes the SRF address (never invokes).
test_cluster_views: test_cluster_views.c unit_test.h ../../../src/include/cluster/cluster_views.h $(CLUSTER_VERSION_O) \
		$(CLUSTER_VIEWS_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) $(CLUSTER_VIEWS_O) -o $@

# test_cluster_gviews shares cluster_views.o with test_cluster_views.
# It additionally provides a local cluster_node_id symbol (real backend
# gets it from cluster_guc.o; unit test stubs it as a plain int).
test_cluster_gviews: test_cluster_gviews.c unit_test.h $(CLUSTER_VERSION_O) \
		$(CLUSTER_VIEWS_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) $(CLUSTER_VIEWS_O) -o $@

# test_cluster_ic links cluster_ic.o standalone.  cluster_ic.c references
# pg_crc32c hardware functions and the ereport machinery (errstart /
# errcode / errmsg / errfinish) plus cluster_node_id; the test stubs all
# of them since the unit test only takes function addresses (never
# invokes a path that triggers ereport or CRC computation).
test_cluster_ic: test_cluster_ic.c unit_test.h $(CLUSTER_VERSION_O) \
		$(CLUSTER_IC_O) cluster_unit_port_stubs.o \
		$(top_srcdir)/src/include/cluster/cluster_ic.h
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) $(CLUSTER_IC_O) cluster_unit_port_stubs.o -o $@

# spec-2.3 D8: test_cluster_ic_envelope links cluster_ic_envelope.o
# standalone + the libpgport_srv archive (for the real pg_crc32c
# dispatch that cluster_ic_envelope.c uses).  ExceptionalCondition
# is stubbed in the test source (Assert-on-fail abort).
test_cluster_ic_envelope: test_cluster_ic_envelope.c unit_test.h \
		$(CLUSTER_VERSION_O) $(CLUSTER_IC_ENVELOPE_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) $(CLUSTER_IC_ENVELOPE_O) \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-2.3 D4: test_cluster_ic_router links cluster_ic_router.o +
# cluster_ic_envelope.o (envelope_build called inside send_envelope) +
# libpgport_srv.a for CRC32C.  Stubs ereport family + cluster_ic_send_bytes
# + MyBackendType + MemoryContext + cluster_node_id locally.  Tests
# register_msg_type / get_msg_type_info / count_registered;send + dispatch
# behavior probed only at the validation layer (no actual wire send because
# the vtable stub is short-circuited via dest=self).
test_cluster_ic_router: test_cluster_ic_router.c unit_test.h \
		$(CLUSTER_VERSION_O) $(CLUSTER_IC_ROUTER_O) $(CLUSTER_IC_ENVELOPE_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) $(CLUSTER_IC_ROUTER_O) $(CLUSTER_IC_ENVELOPE_O) \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# test_cluster_conf links cluster_conf.o standalone.  cluster_conf.c
# references ereport / ShmemInitStruct / AllocateFile / FreeFile /
# cluster_node_id / cluster_config_file / fmgr glue; all stubbed in
# test_cluster_conf.c since the unit test only takes addresses and
# reads constants (never invokes the parser body or SRF body).
test_cluster_conf: test_cluster_conf.c unit_test.h $(CLUSTER_VERSION_O) \
		$(top_srcdir)/src/include/cluster/cluster_conf.h $(CLUSTER_CONF_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) $(CLUSTER_CONF_O) $(CLUSTER_UNIT_PORT_LIBS) -o $@

# test_cluster_ic_mock links cluster_ic.o standalone (same as
# test_cluster_ic but exercises the mock vtable additions and the four
# cluster_ic_mock_* SRF entry points shipped at stage 0.26).  The unit
# test only takes addresses and reads constants -- the SRF bodies and
# any ereport / palloc / tuplestore paths are not invoked, so the
# stubs in test_cluster_ic_mock.c suffice.
test_cluster_ic_mock: test_cluster_ic_mock.c unit_test.h $(CLUSTER_VERSION_O) \
		$(CLUSTER_IC_O) cluster_unit_port_stubs.o
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) $(CLUSTER_IC_O) cluster_unit_port_stubs.o -o $@

# Drive the production dispatcher with a controllable wall clock. Keep clock
# substitution local to the test executable.
test_cluster_inject: test_cluster_inject.c unit_test.h $(CLUSTER_VERSION_O) \
		$(top_srcdir)/src/backend/cluster/cluster_inject.c
	$(CC) $(CFLAGS) $(CPPFLAGS) -Dgettimeofday=inject_test_gettimeofday $< \
		$(top_srcdir)/src/backend/cluster/cluster_inject.c $(CLUSTER_VERSION_O) -o $@

# test_cluster_pgstat links cluster_pgstat.o standalone.  cluster_pgstat.c
# references cluster_injection_armed_count (mirror sync) + ereport +
# fmgr / tuplestore machinery; all stubbed locally.  Tests pin the
# helper API (lookup / inc / set / read), lazy-init idempotency,
# sequential atomic accumulation, NULL safety, and SRF entry-point
# linkability.  End-to-end SQL behaviour is covered by cluster_tap
# t/016_perfmon.pl.
test_cluster_pgstat: test_cluster_pgstat.c unit_test.h $(CLUSTER_VERSION_O) \
		$(CLUSTER_PGSTAT_O) $(top_srcdir)/src/backend/utils/activity/pgstat_io.c
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $< $(top_srcdir)/src/backend/utils/activity/pgstat_io.c \
		$(CLUSTER_VERSION_O) $(CLUSTER_PGSTAT_O) -o $@

# test_cluster_debug links cluster_debug.o standalone.  cluster_debug.c
# is a cross-module aggregator that reads from seven other cluster_*.o
# files; the test stubs every public symbol it references (the SRF
# body itself is never invoked, so the stubs return inert defaults).
# Tests pin SRF entry-point linkability and the iterator API contracts
# (out-of-range index returns false; NULL out-pointers do not crash).
# End-to-end behaviour is covered by cluster_tap t/017_debug.pl.
test_cluster_debug: test_cluster_debug.c unit_test.h $(CLUSTER_VERSION_O) \
		$(CLUSTER_DEBUG_O) $(CLUSTER_STARTUP_PHASE_O) \
		$(CLUSTER_RESOURCE_X_IDENTITY_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) $(CLUSTER_DEBUG_O) $(CLUSTER_STARTUP_PHASE_O) \
		$(CLUSTER_RESOURCE_X_IDENTITY_O) \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# test_cluster_xnode_profile links cluster_xnode_profile.o standalone (spec-5.59
# D10).  The test defines the GUC variable itself (cluster_guc.o is not
# linked) and stubs ShmemInitStruct / cluster_shmem_register_region; the
# real shmem registration is exercised by cluster_tap t/020.
CLUSTER_XNODE_PROFILE_O = $(top_builddir)/src/backend/cluster/cluster_xnode_profile.o
test_cluster_tx_identity_trace: test_cluster_tx_identity_trace.c \
		$(top_srcdir)/src/include/cluster/cluster_tx_identity_trace.h \
		$(top_srcdir)/src/include/cluster/cluster_wait_trace.h \
		$(top_builddir)/src/backend/cluster/cluster_tx_identity_trace.o
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(top_builddir)/src/backend/cluster/cluster_tx_identity_trace.o -o $@

test_cluster_update_trace: test_cluster_update_trace.c $(top_builddir)/src/backend/cluster/cluster_update_trace.o
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(top_builddir)/src/backend/cluster/cluster_update_trace.o -o $@

test_cluster_xnode_profile: test_cluster_xnode_profile.c unit_test.h $(CLUSTER_XNODE_PROFILE_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_XNODE_PROFILE_O) -o $@

# test_cluster_xnode_lever links cluster_xnode_lever.o standalone (spec-6.12
# U-c).  The test defines the two GUC gate variables + MyProc itself and
# stubs ShmemInitStruct / cluster_shmem_register_region; the real shmem
# registration is exercised by cluster_tap t/020.
CLUSTER_XNODE_LEVER_O = $(top_builddir)/src/backend/cluster/cluster_xnode_lever.o
test_cluster_xnode_lever: test_cluster_xnode_lever.c unit_test.h $(CLUSTER_XNODE_LEVER_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_XNODE_LEVER_O) -o $@

# test_cluster_reverse_key links cluster_reverse_key.o standalone (spec-6.12
# U-f): locks the byte-reversal math (involution / known patterns / width
# gate / order-not-preserved).  The ereport / lsyscache / fmgr externs used
# by the scankey transform are stubbed locally and never fire; the transform
# + planner contract are exercised end-to-end by cluster_regress reverse_key.
CLUSTER_REVERSE_KEY_O = $(top_builddir)/src/backend/cluster/cluster_reverse_key.o
test_cluster_reverse_key: test_cluster_reverse_key.c unit_test.h $(CLUSTER_REVERSE_KEY_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_REVERSE_KEY_O) -o $@

# test_cluster_hw_lease links cluster_hw_lease.o standalone (spec-6.12d
# U-d): locks the slot-table bookkeeping (install/consume roundtrip, pair
# isolation, replacement/LRU orphan accounting).  LWLock/shmem stubbed
# (single-threaded); the real cross-node path is cluster_tap t/353.
CLUSTER_HW_LEASE_O = test_cluster_unit_gc_cluster_hw_lease.o
test_cluster_hw_lease: test_cluster_hw_lease.c unit_test.h $(CLUSTER_HW_LEASE_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_HW_LEASE_O) -o $@

# test_cluster_pi_shadow links cluster_pi_shadow.o standalone (spec-6.12h
# D-h3a U-h): locks the ship-SCN recovery-boundary gate truth table
# (UNUSABLE / lineage / post-ship / cross-node ties / raw-compare traps)
# + the shadow slot lifecycle.  Shmem stubbed (malloc-backed); the
# byte-equivalence recovery leg is the D-h3b TAP work.
CLUSTER_PI_SHADOW_O = $(top_builddir)/src/backend/cluster/cluster_pi_shadow.o
test_cluster_pi_shadow: test_cluster_pi_shadow.c unit_test.h $(CLUSTER_PI_SHADOW_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_PI_SHADOW_O) -o $@

# test_cluster_ges_handoff links the pure verifier (spec-6.12e1) + the frozen
# GES mode matrix (cluster_ges_mode.o) so the compatibility rule is the real
# one.  Neither object needs shmem / runtime symbols.
CLUSTER_GES_HANDOFF_POLICY_O = $(top_builddir)/src/backend/cluster/cluster_ges_handoff_policy.o
$(CLUSTER_GES_HANDOFF_POLICY_O): $(top_srcdir)/src/backend/cluster/cluster_ges_handoff_policy.c $(top_srcdir)/src/include/cluster/cluster_ges_handoff.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -c $< -o $@
test_cluster_ges_handoff: test_cluster_ges_handoff.c unit_test.h \
		$(CLUSTER_GES_HANDOFF_POLICY_O) $(CLUSTER_GES_MODE_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_GES_HANDOFF_POLICY_O) $(CLUSTER_GES_MODE_O) \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# test_cluster_shared_fs links the three storage/ objects standalone:
# cluster_shared_fs.o (registry + dispatch), cluster_shared_fs_stub.o
# (placeholder vtable), cluster_shared_fs_local.o (single-node
# passthrough vtable).  The test stubs every PG backend symbol those
# objects reference (ereport, palloc, fd.c VFD layer, before_shmem_exit,
# GetRelationPath) because the unit test only takes addresses and reads
# static vtable contents.  End-to-end runtime behaviour is verified by
# cluster_tap t/018_shared_fs.pl.
test_cluster_shared_fs: test_cluster_shared_fs.c test_cluster_drop_work_unavailable.h unit_test.h \
		$(CLUSTER_VERSION_O) $(CLUSTER_SHARED_FS_O) \
		$(CLUSTER_SHARED_FS_STUB_O) $(CLUSTER_SHARED_FS_LOCAL_O) \
		$(CLUSTER_SHARED_FS_SHAREDFS_O) $(CLUSTER_SHARED_CATALOG_O) $(top_builddir)/src/common/libpgcommon_srv.a
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) $(CLUSTER_SHARED_FS_O) \
		$(CLUSTER_SHARED_FS_STUB_O) $(CLUSTER_SHARED_FS_LOCAL_O) \
		$(CLUSTER_SHARED_FS_SHAREDFS_O) $(CLUSTER_SHARED_CATALOG_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-4.5a D12: runtime unit for the shared_fs backend + shared-root
# sentinel.  Links ONLY cluster_shared_fs_sharedfs.o with functional
# stubs (real open/pread/pwrite/software-crc32c), no server needed.
test_cluster_shared_fs_sharedfs: test_cluster_shared_fs_sharedfs.c test_cluster_drop_work_unavailable.h unit_test.h \
		$(CLUSTER_VERSION_O) $(CLUSTER_SHARED_FS_SHAREDFS_O) $(top_builddir)/src/common/libpgcommon_srv.a
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) $(CLUSTER_SHARED_FS_SHAREDFS_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) -o $@

# Exact DROP physical result; real backend and codec, injected POSIX faults.
test_cluster_shared_fs_drop: test_cluster_shared_fs_drop.c test_cluster_drop_work_unavailable.h test_cluster_shared_fs_sharedfs.c unit_test.h \
		$(top_srcdir)/src/backend/cluster/storage/cluster_shared_fs_sharedfs.c $(CLUSTER_VERSION_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_VERSION_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-6.0a: runtime unit for the raw block_device backend over a
# temporary regular file that stands in for a block device.  Links only
# the provider object; WAL/GES entry points are stubbed by the test.
test_cluster_shared_fs_block_device: test_cluster_shared_fs_block_device.c unit_test.h \
		$(CLUSTER_SHARED_FS_BLOCK_DEVICE_O) $(CLUSTER_PR_SCSI_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_SHARED_FS_BLOCK_DEVICE_O) $(CLUSTER_PR_SCSI_O) $(CLUSTER_UNIT_PORT_LIBS) -o $@

# M5: compile the production capacity path into one focused syscall-boundary
# unit.  Dead stripping keeps unrelated provider/backend duties out.
test_cluster_raw_device_capacity: test_cluster_raw_device_capacity.c unit_test.h \
		$(top_srcdir)/src/backend/cluster/storage/cluster_shared_fs_block_device.c
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections $< \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) -o $@

# test_cluster_smgr links cluster_smgr.o + the three cluster_shared_fs
# objects standalone.  cluster_smgr.c references HTAB / md.c / fd.c /
# TablespaceCreateDbspace / ereport; the test stubs each one.  Besides
# address-taking the f_smgr callback surface and exercising the four
# short-circuit branches of cluster_smgr_which_for(), the sync fixture
# executes the raw writeback gate before its provider callback.  End-to-end
# runtime behaviour (PG 219 GUC=on) is verified by cluster_tap
# t/019_smgr_cluster.pl + make check --temp-config.
test_cluster_smgr: test_cluster_smgr.c test_cluster_drop_work_unavailable.h unit_test.h \
		$(CLUSTER_VERSION_O) $(CLUSTER_SMGR_O) \
		$(CLUSTER_SHARED_FS_O) $(CLUSTER_SHARED_FS_STUB_O) \
		$(CLUSTER_SHARED_FS_LOCAL_O) \
		$(CLUSTER_SHARED_FS_SHAREDFS_O) $(CLUSTER_SHARED_CATALOG_O) $(top_builddir)/src/common/libpgcommon_srv.a
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) $(CLUSTER_SMGR_O) $(CLUSTER_SHARED_CATALOG_O) \
		$(CLUSTER_SHARED_FS_O) $(CLUSTER_SHARED_FS_STUB_O) \
		$(CLUSTER_SHARED_FS_LOCAL_O) \
		$(CLUSTER_SHARED_FS_SHAREDFS_O) $(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) -o $@

# Original pending-delete caller; standalone owner/I/O dependency boundaries.
test_cluster_smgr_drop: test_cluster_smgr_drop.c unit_test.h \
		$(top_srcdir)/src/backend/cluster/storage/cluster_smgr.c \
		$(top_builddir)/src/common/libpgcommon_srv.a
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections $< \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) -o $@

# test_cluster_startup_phase links cluster_startup_phase.o standalone.
# cluster_startup_phase.c references ereport / GetCurrentTimestamp /
# timestamptz_to_str / cluster_phase legacy mirror / IsUnderPostmaster
# / cluster_inject.  The test stubs every one because the unit test
# only takes function addresses + exercises pure-function string
# lookups; behavior tests (transition rejection, Postmaster-once
# Assert) live in TAP t/060_postmaster_phases.pl where postmaster
# orchestration is real.
# PGRAC: exercise the actual CF caller and GES admission with real startup
# readiness, so a passing configuration consumer cannot hide a closed producer.
# Author: SqlRush <sqlrush@gmail.com>
test_cluster_config_s1_native.inc: $(top_srcdir)/src/backend/cluster/cluster_lock_acquire.c Makefile
	awk '/^cluster_lock_acquire_s1_entry\(/ { print "ClusterLockAcquireResult"; emit=1; count++ } \
	     emit { print } /^}/ { emit=0 } END { if (count != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_config_ges_native.inc: $(top_srcdir)/src/backend/cluster/cluster_ges.c Makefile
	awk '/^ges_(recovery_release_resid_allowed|readiness_allows_(early_opcode|redeclare|protocol_request|grant|local_origin|local_release_origin))\(/ { print "static bool"; emit=1; count++ } \
	     emit { print } /^}/ { emit=0 } END { if (count != 7) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_startup_walr_native.inc: $(top_srcdir)/src/backend/cluster/cluster_wal_retention.c Makefile
	awk '/^cluster_wal_retention_resid_encode\(/ { print "bool"; emit=1; count++ } \
	     /^walr_share_request_init\(/ { print "static bool"; emit=1; count++ } \
	     emit { print } /^}/ { emit=0 } END { if (count != 2) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_startup_snapshot_native.inc: $(top_srcdir)/src/backend/cluster/cluster_recovery_duty.c Makefile
	awk '/^cluster_formation_snapshot_matches_v1\(/ { print "bool"; emit=1; count++ } \
	     emit { print } /^}/ { emit=0 } END { if (count != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

# PGRAC: schedule overlapping publication without a product injection point.
test_cluster_phase_publication.o: $(top_srcdir)/src/backend/cluster/cluster_startup_phase.c test_cluster_phase_barriers.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -include $(srcdir)/test_cluster_phase_barriers.h -c $< -o $@

test_cluster_phase_anchor_native.inc: $(top_srcdir)/src/backend/cluster/cluster_recovery_anchor.c Makefile
	awk '/^checkpoint_(phase4_publisher_is_current|publisher_is_current)\(/ { print "static bool"; emit=1; count++ } \
	     /^cluster_recovery_anchor_publish_checkpoint\(/ { print "void"; emit=1; count++ } \
	     emit { print } /^}/ { emit=0 } END { if (count != 3) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_phase_publication: test_cluster_phase_publication.c test_cluster_startup_phase.c unit_test.h \
		test_cluster_config_s1_native.inc test_cluster_config_ges_native.inc test_cluster_startup_walr_native.inc \
		test_cluster_startup_snapshot_native.inc test_cluster_phase_anchor_native.inc \
		test_cluster_phase_publication.o $(CLUSTER_VERSION_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		-DSTARTUP_PHASE_SOURCE_PATH='"$(abspath $(top_srcdir))/src/backend/cluster/cluster_startup_phase.c"' \
		test_cluster_phase_publication.o $(CLUSTER_VERSION_O) -o $@

test_cluster_startup_phase: test_cluster_startup_phase.c unit_test.h test_cluster_config_s1_native.inc test_cluster_config_ges_native.inc test_cluster_startup_walr_native.inc test_cluster_startup_snapshot_native.inc \
		$(CLUSTER_VERSION_O) $(CLUSTER_STARTUP_PHASE_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		-DSTARTUP_PHASE_SOURCE_PATH='"$(abspath $(top_srcdir))/src/backend/cluster/cluster_startup_phase.c"' \
		$(CLUSTER_VERSION_O) $(CLUSTER_STARTUP_PHASE_O) -o $@

# Real storage publication at authority lifetime and CF S1 boundaries.
test_cluster_authority_storage: test_cluster_authority_storage.c test_cluster_startup_phase.c \
		unit_test.h test_cluster_config_s1_native.inc test_cluster_config_ges_native.inc \
		test_cluster_startup_walr_native.inc test_cluster_startup_snapshot_native.inc \
		test_cluster_gcs_serving_gate.inc \
		$(top_srcdir)/src/backend/cluster/cluster_storage_quorum.c \
		$(CLUSTER_VERSION_O) $(CLUSTER_STARTUP_PHASE_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		-DSTARTUP_PHASE_SOURCE_PATH='"$(abspath $(top_srcdir))/src/backend/cluster/cluster_startup_phase.c"' \
		-DSTORAGE_QUORUM_SOURCE_PATH='"$(abspath $(top_srcdir))/src/backend/cluster/cluster_storage_quorum.c"' \
		$(CLUSTER_VERSION_O) $(CLUSTER_STARTUP_PHASE_O) -o $@

# Compose the original admission/formation/GRD bodies without success stubs.
test_cluster_serving_sample.inc: $(top_srcdir)/src/backend/cluster/cluster_qvotec.c \
		$(top_srcdir)/src/backend/cluster/cluster_reconfig.c \
		$(top_srcdir)/src/backend/cluster/cluster_grd.c \
		$(top_srcdir)/src/backend/cluster/cluster_replacement_episode.c Makefile
	awk '/^typedef struct ClusterQvotecShmem / { emit=1 } \
	     /^static ClusterQvotecShmem \*QvotecShmem =/ || /^static volatile sig_atomic_t cluster_writes_frozen =/ { print } \
	     /^qvotec_admission_denied\(/ || /^qvotec_storage_admission_denied\(/ || /^qvotec_admission_sample\(/ || /^qvotec_check_admission_once\(/ { print "static bool"; emit=1; n++ } \
	     /^cluster_qvotec_check_admission\(/ || /^cluster_qvotec_in_quorum\(/ { n++; if (n > 6) exit 0; print "bool"; emit=1 } \
	     emit { print } /^}/ { emit=0 } END { if (n != 7) exit 1 }' $< > $@.tmp
	awk '/^cluster_replacement_episode_is_empty\(/ { print "bool"; emit=1; n++ } \
	     emit { print } /^}/ { emit=0 } END { if (n != 1) exit 1 }' \
	     $(top_srcdir)/src/backend/cluster/cluster_replacement_episode.c >> $@.tmp
	awk '/^cluster_reconfig_capture_formation_locked\(/ { print "static void"; emit=1; n++ } \
	     /^cluster_reconfig_has_replacement_episode\(/ { print "static bool"; emit=1; n++ } \
	     /^cluster_reconfig_startup_cohort_identity_at_epoch\(/ { print "static const char *"; emit=1; n++ } \
	     /^cluster_reconfig_serving_admission_result\(/ { print "static ClusterServingFormationResult"; emit=1; n++ } \
	     /^cluster_reconfig_capture_serving_formation_v1\(/ { n++; if (n > 5) exit 0; print "ClusterServingFormationResult"; emit=1 } \
	     emit { print } /^}/ { emit=0 } END { if (n != 6) exit 1 }' \
	     $(top_srcdir)/src/backend/cluster/cluster_reconfig.c >> $@.tmp
	awk '/^cluster_grd_authority_member\(/ || /^cluster_grd_authority_map_is_current\(/ || /^cluster_grd_recovery_authority_current_internal\(/ { print "static bool"; emit=1; n++ } \
	     /^cluster_grd_recovery_authority_is_current\(/ || /^cluster_grd_recovery_authority_for_admission\(/ { print "bool"; emit=1; n++ } \
	     emit { print } /^}/ { emit=0 } END { if (n != 5) exit 1 }' \
	     $(top_srcdir)/src/backend/cluster/cluster_grd.c >> $@.tmp
	mv $@.tmp $@

# Exercise the complete original send gates with the real serving sampler.
test_cluster_serving_root.inc: $(top_srcdir)/src/backend/cluster/cluster_control_root.c \
		$(top_srcdir)/src/backend/access/transam/xlog.c Makefile
	awk '/^runtime_v2_owner_check\(/ { print "static ClusterControlRootResult"; emit=1; n++ } \
	     /^(ClusterCfConsumerWaitSlice|ClusterCfRetirementPending)\(/ { print "static bool"; emit=1; n++ } \
	     /^ClusterCheckpointYieldForShutdown\(/ { print "static void"; emit=1; n++ } \
	     /^ClusterCheckpointV3Prepare\(/ { print "static void"; emit=1; n++ } \
	     emit { print } /^}/ { emit=0 } END { if (n != 5 || emit) exit 1 }' $(filter %.c,$^) > $@.tmp
	mv $@.tmp $@

test_cluster_serving_send.inc: $(top_srcdir)/src/backend/cluster/cluster_ic_router.c \
		$(top_srcdir)/src/backend/cluster/cluster_ic_rdma.c \
		$(top_srcdir)/src/backend/cluster/cluster_ic_chunk.c Makefile
	awk '/^static const ClusterICEnvelope \*data_dispatch_envelope;/ { print; scope++ } \
	     /^cluster_ic_data_send_admission\(/ { print "bool"; emit=1; n++ } \
	     /^#define CLUSTER_IC_RDMA_MAX_SGE / { print; limit++ } \
	     /^rdma_sum_sge_lengths\(/ { print "static uint32"; emit=1; n++ } \
	     /^rdma_release_sge_callbacks\(/ { print "static void"; emit=1; n++ } \
	     /^cluster_ic_rdma_send_envelope_sge\(/ { print "ClusterICSendResult"; emit=1; n++ } \
	     /^cluster_ic_send_envelope_chunked\(/ { print "bool"; emit=1; n++ } \
	     emit { print } /^}/ { emit=0 } END { if (n != 5 || limit != 1 || scope != 1 || emit) exit 1 }' $(filter %.c,$^) > $@.tmp
	mv $@.tmp $@

test_cluster_serving_sample: test_cluster_serving_sample.c test_cluster_serving_sample.inc \
		test_cluster_serving_send.inc test_cluster_serving_root.inc \
		test_cluster_startup_phase.c unit_test.h test_cluster_config_s1_native.inc \
		test_cluster_config_ges_native.inc test_cluster_startup_walr_native.inc \
		test_cluster_startup_snapshot_native.inc \
		$(top_srcdir)/src/backend/cluster/cluster_storage_quorum.c \
		$(CLUSTER_VERSION_O) $(CLUSTER_STARTUP_PHASE_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		-DSTARTUP_PHASE_SOURCE_PATH='"$(abspath $(top_srcdir))/src/backend/cluster/cluster_startup_phase.c"' \
		-DSTORAGE_QUORUM_SOURCE_PATH='"$(abspath $(top_srcdir))/src/backend/cluster/cluster_storage_quorum.c"' \
		$(CLUSTER_VERSION_O) $(CLUSTER_STARTUP_PHASE_O) -o $@

# Exercise the actual pre-send gate with the real authority/storage consumer.
test_cluster_gcs_serving_gate.inc: $(top_srcdir)/src/backend/cluster/cluster_gcs_block.c Makefile
	awk '/^gcs_send_block_request_and_wait\(/ { requester=1 } \
	     requester && /^\tif \(cluster_authority_readiness_managed\(\)/ { emit=1; begin++ } \
	     emit && /^\t\/\*$$/ { emit=0; requester=0; end++ } \
	     emit { print } /^}/ { requester=0 } \
	     END { if (begin != 1 || end != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

# test_cluster_lmon links cluster_lmon.o standalone (spec-1.11 Sprint A).
# cluster_lmon.c references shmem / lwlock / pqsignal / latch / proc /
# procsignal / interrupt / timestamp / memutils / ps_status helpers.
# Stubs in test_cluster_lmon.c cover every external; behavior tests
# (LMON spawn, phase 1 ready, kill -9 crash recovery) live in TAP
# t/061_lmon_skeleton.pl where postmaster orchestration is real.
test_cluster_lmon_stop_service.inc: $(top_srcdir)/src/backend/cluster/cluster_clean_leave.c \
		$(top_srcdir)/src/include/cluster/cluster_clean_leave.h
	awk '/^cluster_normal_stop_requested\(/ || /^cluster_normal_stop_protocol_closed\(/ || /^cluster_normal_stop_service_(enter|leave|new_work|data_sealed)\(/ { print "bool"; emit=1; count++ } \
	     /^cl_normal_stop_service_mask_valid\(/ { print "static bool"; emit=1; count++ } \
	     /^cluster_normal_stop_fail\(/ { print "void"; emit=1; count++ } \
	     /^cluster_normal_stop_failure\(/ { print "ClusterNormalStopFailure"; emit=1; count++ } \
	     /^cl_normal_stop_actor_bit\(/ || /^cl_normal_stop_member_mask\(/ { print "static uint32"; emit=1; count++ } \
	     /^cluster_normal_stop_service_(idle|seal)\(/ { print "ClusterNormalStopPollResult"; emit=1; count++ } \
	     emit { print } /^}/ { emit=0 } END { if (count != 13) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_lmon: test_cluster_lmon.c unit_test.h test_cluster_lmon_stop_service.inc \
		$(top_builddir)/src/backend/cluster/cluster_service_observe.o cluster_unit_service_stubs.o \
		$(top_srcdir)/src/backend/cluster/cluster_grd_outbound.c \
		$(CLUSTER_VERSION_O) $(CLUSTER_LMON_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) $(CLUSTER_LMON_O) \
		$(top_builddir)/src/backend/cluster/cluster_service_observe.o cluster_unit_service_stubs.o -o $@

# test_cluster_lck links cluster_lck.o standalone (spec-1.12 Sprint A).
# Mirrors test_cluster_lmon pattern: cluster_lck.c references shmem /
# lwlock / pqsignal / latch / proc / procsignal / interrupt / timestamp
# / memutils / ps_status helpers; stubs in test_cluster_lck.c cover
# every external; behavior tests (LCK spawn, phase 2 ready, kill -9
# crash recovery) live in TAP t/062_lck_skeleton.pl where postmaster
# orchestration is real.
test_cluster_lck: test_cluster_lck.c unit_test.h \
		$(CLUSTER_VERSION_O) $(CLUSTER_LCK_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) $(CLUSTER_LCK_O) -o $@


# ----------
# Run all tests sequentially
# ----------
check: all check_cluster_undo_segment_half_page_oversized \
	check_pcm_x_write_gate_ast check_pcm_x_write_gate_coverage \
	check_resource_x_send_c1_unit \
	check_r11_predecessor_product_manifest_unit \
	check_r11_predecessor_product_manifest \
	check_r11_legacy_source_removed \
	check_r11_source_removal_census_unit \
	check_r11_source_removal_census
	@echo "# pgrac cluster unit tests"
	@total=0; failed=0; \
	for t in $(TESTS); do \
		echo "# Running $$t"; \
		./$$t || { rc=$$?; failed=$$((failed + 1)); echo "# FAILED-BINARY: $$t (exit $$rc)"; }; \
		total=$$((total + 1)); \
	done; \
	if [ $$failed -ne 0 ]; then \
		echo "# $$failed of $$total binaries failed"; \
		exit 1; \
	else \
		echo "# All $$total binaries passed"; \
	fi

check: check_cf_consumer_census

check_cf_consumer_census:
	PYTHONDONTWRITEBYTECODE=1 python3 \
		$(top_srcdir)/src/test/cluster_unit/test_cluster_cf_consumer_census.py

check_pcm_x_write_gate_ast:
	PYTHONDONTWRITEBYTECODE=1 python3 \
		$(top_srcdir)/src/test/cluster_unit/test_pcm_x_write_gate_ast.py

check_pcm_x_write_gate_coverage:
	PYTHONDONTWRITEBYTECODE=1 python3 \
		$(top_srcdir)/src/tools/check_pcm_x_write_gate_ast.py \
		--source-root "$(top_srcdir)" --compile-directory "$(CURDIR)" \
		--clang "$(CLUSTER_UNIT_CLANG)" --cflags '$(CFLAGS)' --cppflags '$(CPPFLAGS)'

check_resource_x_send_c1_unit:
	PYTHONDONTWRITEBYTECODE=1 python3 \
		$(top_srcdir)/src/test/cluster_unit/test_resource_x_send_c1.py

# This gate executes and mutates these binaries. Listing it beside TESTS in
# all does not impose an order, especially in a clean parallel build.
check_resource_x_send_c1: test_cluster_pcm_lock test_cluster_lms_outbound test_cluster_gcs_block
	PYTHONDONTWRITEBYTECODE=1 python3 \
		$(top_srcdir)/src/tools/check_resource_x_send_c1.py \
		--source-root "$(top_srcdir)" \
		--manifest "$(top_srcdir)/src/test/cluster_unit/data/resource-x-send-c1.tsv" \
		--artifact "$(top_srcdir)/src/test/cluster_unit/data/send-c1-9-plus-2.json" \
		--unit-directory "$(CURDIR)" --cc "$(CC)" \
		--cflags '$(CFLAGS)' --cppflags '$(CPPFLAGS)' \
		--pthread-cflags '$(PTHREAD_CFLAGS)' --pthread-libs '$(PTHREAD_LIBS)'

check_r11_predecessor_product_manifest_unit:
	PYTHONDONTWRITEBYTECODE=1 python3 \
		$(top_srcdir)/src/test/cluster_unit/test_r11_predecessor_product_manifest.py

check_r11_predecessor_product_manifest:
	PYTHONDONTWRITEBYTECODE=1 python3 \
		$(top_srcdir)/src/tools/check_r11_predecessor_product_manifest.py \
		--source-root "$(top_srcdir)" \
		--manifest "$(top_srcdir)/src/test/cluster_unit/data/r11-predecessor-product-manifest-v1.json"

check_r11_legacy_source_removed:
	PYTHONDONTWRITEBYTECODE=1 python3 \
		$(top_srcdir)/src/test/cluster_unit/test_r11_legacy_source_removed.py

check_r11_source_removal_census_unit:
	PYTHONDONTWRITEBYTECODE=1 python3 \
		$(top_srcdir)/src/test/cluster_unit/test_r11_source_removal_census.py

check_r11_source_removal_census:
	PYTHONDONTWRITEBYTECODE=1 python3 \
		$(top_srcdir)/src/tools/check_r11_source_removal_census.py \
		--source-root "$(top_srcdir)" \
		--manifest "$(top_srcdir)/src/test/cluster_unit/data/r11-source-removal-census-v1.json"


# ----------
# Standard PG targets
# ----------
clean distclean maintainer-clean:
	rm -f test_cluster_writeback_retained_sources.inc test_cluster_writeback_retained_sources.inc.tmp
	rm -f test_cluster_qvotec_observation.inc test_cluster_qvotec_observation.inc.tmp
	rm -f test_cluster_scn_finish.inc test_cluster_scn_finish.inc.tmp
	rm -f test_cluster_relation_size.inc
	rm -f test_cluster_pcm_master_receipt.inc test_cluster_pcm_master_receipt.inc.tmp
	rm -f test_cluster_first_fill_hot_block.inc test_cluster_first_fill_hot_block.inc.tmp
	rm -f test_cluster_first_fill_request.inc test_cluster_first_fill_request.inc.tmp
	rm -f test_cluster_first_fill_reply.inc test_cluster_first_fill_reply.inc.tmp
	rm -f test_cluster_first_fill_send.inc test_cluster_first_fill_send.inc.tmp
	rm -f test_cluster_first_fill_retire.inc test_cluster_first_fill_retire.inc.tmp
	rm -f test_cluster_first_fill_retire_types.inc test_cluster_first_fill_retire_types.inc.tmp
	rm -f test_cluster_first_fill_bufmgr.inc test_cluster_first_fill_bufmgr.inc.tmp \
		test_cluster_first_fill_holder.inc test_cluster_first_fill_holder.inc.tmp \
		test_cluster_pcm_first_fill_master.inc test_cluster_pcm_first_fill_master.inc.tmp
	rm -f test_cluster_pcm_read_source_owner.inc test_cluster_pcm_read_source_owner.inc.tmp
	rm -f test_cluster_pcm_read_source_stop.inc test_cluster_pcm_read_source_stop.inc.tmp \
		test_cluster_pcm_failed_read_eviction.inc test_cluster_pcm_failed_read_eviction.inc.tmp
	rm -f test_cluster_ko_writeback_io.inc test_cluster_ko_writeback_io.inc.tmp \
		test_cluster_ko_writeback_smgr.inc test_cluster_ko_writeback_smgr.inc.tmp
	rm -f test_cluster_ko_sync_io.inc test_cluster_ko_sync_io.inc.tmp \
		test_cluster_ko_provider_io.inc test_cluster_ko_provider_io.inc.tmp
	rm -f test_cluster_space_lazy_fork.inc test_cluster_space_lazy_fork.inc.tmp
	rm -f test_cluster_space_copy_index.inc test_cluster_space_copy_index.inc.tmp \
		test_cluster_space_copy_heap.inc test_cluster_space_copy_heap.inc.tmp
	rm -f test_cluster_space_copy_create.inc test_cluster_space_copy_create.inc.tmp
	rm -f test_cluster_data_sync_policy.inc test_cluster_sync_providers.inc \
		test_cluster_sync_dispatch.inc test_cluster_sync_smgr.inc
	rm -f test_cluster_tt_rollback_entry.inc
	rm -f test_cluster_tt_terminal_route.inc test_cluster_tt_terminal_route.inc.tmp
	rm -f test_cluster_typed_redo_reader.inc test_cluster_typed_redo_fpi.inc test_cluster_cold_init_native.inc
	rm -f test_cluster_current_mx_local_sample.inc test_cluster_current_mx_reply_builder.inc
	rm -f test_cluster_page_cold_redo_product.o
	rm -f $(CLUSTER_COLD_PLAN_O) $(CLUSTER_COLD_DECODE_O) $(CLUSTER_COLD_STARTUP_O) test_cluster_cold_recovery_io_core.o
	rm -f $(D_COLD_REFAIL_O) $(D_COLD_REPLAY_O)
	rm -f test_cluster_block_redeclare_scan.inc
	rm -f test_cluster_space_recovery_flush.inc
	rm -f test_cluster_page_data.inc
	rm -f test_cluster_page_data_scn.inc
	rm -f test_cluster_page_wal_insert.inc
	rm -f test_cluster_hw_remaster_native.inc
	rm -f test_cluster_hw_authority_gate.inc
	rm -f test_cluster_page_wal_pregrant.inc
	rm -f test_cluster_page_wal_image.inc
	rm -f test_cluster_page_flush.inc
	rm -f test_cluster_abort_writer_flush.inc
	rm -f test_cluster_bufmgr_pcm_identity.inc test_cluster_bufmgr_pcm_identity.inc.tmp
	rm -f test_cluster_bufmgr_pcm_product.o
	rm -f test_cluster_pcm_s_prepare.inc
	rm -f test_cluster_pcm_s_capture_consumer.inc
	rm -f test_cluster_ko_source_io.inc
	rm -f test_cluster_pcm_page_identity.inc test_cluster_pcm_page_identity.inc.tmp
	rm -f test_cluster_space_commit.inc test_cluster_space_commit_redo.inc test_cluster_space_commit_emit.inc
	rm -f test_cluster_ko_postcommit.inc test_cluster_ko_drop_buffers.inc test_cluster_ko_unlink.inc
	rm -f test_cluster_ko_raw_io.inc test_cluster_ko_raw_consumers.inc
	rm -f test_cluster_space_extend_g6.inc test_cluster_space_extend.inc test_cluster_space_extend_finish.inc test_cluster_space_extend_resize.inc test_cluster_space_extend_zero.inc test_cluster_space_extend_handoff.inc
	rm -f test_cluster_undo_producer_owner.inc test_cluster_undo_block_native.inc
	rm -f test_cluster_undo_lifecycle_native.inc test_cluster_undo_header_identity.inc
	rm -f test_cluster_undo_bind_native.inc test_cluster_undo_tt_transition.inc
	rm -f test_cluster_undo_path_native.inc test_cluster_undo_fd_native.inc test_cluster_undo_dir_native.inc
	rm -f test_cluster_heap_lock_vm_needed.inc
	rm -f test_cluster_btree_structure_helpers.inc test_cluster_btree_structure_alloc.inc \
		test_cluster_btree_structure_root.inc \
		test_cluster_btree_structure_delete.inc \
		test_cluster_btree_structure_add.inc test_cluster_btree_structure_split.inc \
		test_cluster_btree_structure_newlevel.inc test_cluster_btree_structure_insert.inc
	rm -f test_cluster_btree_hw_owner.inc test_cluster_btree_hw_needed.inc \
		test_cluster_btree_hw_insert_paths.inc test_cluster_btree_hw_search_paths.inc
	rm -f test_cluster_sequence_version_helpers.inc test_cluster_sequence_version_native.inc test_cluster_sequence_hint.inc
	rm -f test_cluster_relation_wal_types.inc test_cluster_relation_wal_native.inc
	rm -f test_cluster_heap_small_native.inc test_cluster_heap_small_scn.inc
	rm -f test_cluster_btree_redo_native.inc test_cluster_btree_pageinit.inc
	rm -f test_cluster_btree_copytuple.inc test_cluster_btree_posting.inc
	rm -f test_cluster_heap_maintenance_native.inc
	rm -f test_cluster_heap_multi_version.inc test_cluster_heap_multi_capture.inc
	rm -f test_cluster_vm_visible_body.inc test_cluster_vm_visible_log.inc
	rm -f test_cluster_vm_visible_wrapper.inc test_cluster_vm_visible_empty.inc
	rm -f test_cluster_vm_repair_versioned.inc
	rm -f test_cluster_vm_repair_clear.inc test_cluster_vm_repair_missing_heap.inc test_cluster_vm_repair_lpdead.inc
	rm -f test_cluster_btree_build_writer.inc test_cluster_btree_build_state.inc \
		test_cluster_btree_build_finish.inc test_cluster_btree_build_leaf.inc
	rm -f test_cluster_btree_leaf_meta.inc test_cluster_btree_leaf_vacuum.inc test_cluster_btree_leaf_delete.inc test_cluster_btree_leaf_dedup.inc test_cluster_btree_leaf_cycle.inc
	rm -f test_cluster_btree_unique_hint.inc test_cluster_btree_scan_hint.inc
	rm -f test_cluster_btree_leaf_helpers.inc test_cluster_btree_leaf_dedup_helpers.inc
	rm -f test_cluster_btree_build_identity.inc
	rm -f test_cluster_heap_maintenance_identity.inc
	rm -f test_cluster_heap_prune_version.inc test_cluster_heap_prune_helpers.inc \
		test_cluster_heap_freeze_body.inc test_cluster_heap_freeze_helpers.inc test_cluster_heap_vacuum_version.inc
	rm -f test_cluster_space_cache_insert.inc test_cluster_space_cache_delete.inc test_cluster_space_cache_allocation.inc test_cluster_space_cache_update.inc
	rm -f test_cluster_space_hint_owners.inc test_cluster_space_census_types.inc test_cluster_space_census_mutation.inc test_cluster_space_cleanout_product.o
	rm -f test_cluster_space_fsm_hint.inc test_handoff_atomic_lsn.inc
	rm -f test_cluster_space_fsm_truncate.inc test_cluster_space_fsm_product.o
	rm -f test_cluster_space_xmax_hint.inc
	rm -f test_cluster_page_dependency_base.o
	rm -f test_cluster_fresh_control.inc test_cluster_fresh_startup.inc test_cluster_fresh_read.inc \
		test_cluster_fresh_boolean.inc test_cluster_fresh_index.inc test_cluster_fresh_utility.inc \
		test_cluster_fresh_catalog_index.inc test_cluster_shared_utility.inc
	rm -f test_handoff_wal.o test_thread_window_product.o test_thread_window_env.o
	rm -f $(TESTS) pgrac_fenced_live_rejoin_client probe_pgrac_fenced_cib \
		test_cluster_heap_inplace_version.inc test_cluster_heap_inplace_legacy_version.inc \
		test_cluster_heap_confirm_version.inc test_cluster_heap_spec_abort_version.inc \
		test_cluster_heap_confirm_capture.inc test_cluster_heap_spec_abort_capture.inc \
		test_cluster_vm_version.inc test_cluster_vm_redo_consumers.inc test_cluster_heap_update_temp_version.inc \
		test_cluster_heap_update_version.inc test_cluster_heap_update_log.inc \
		test_cluster_heap_update_temp_capture.inc test_cluster_heap_update_capture.inc \
		test_cluster_heap_lock_version.inc test_cluster_heap_chain_lock_version.inc \
		test_cluster_heap_lock_capture.inc test_cluster_heap_chain_capture.inc test_cluster_heap_chain_no_itl_capture.inc \
		test_cluster_heap_insert_version.inc test_cluster_heap_put_tuple.inc \
		test_cluster_heap_delete_version.inc test_cluster_heap_infobits.inc test_cluster_space_xid_precedes.inc \
		test_cluster_control_root_worker.inc \
		test_cluster_ges_recovery_modes.inc \
		test_cluster_cr_mvcc_gate.inc \
		test_cluster_heap_epq_consumer.inc test_cluster_heap_fetch_consumer.inc \
		test_cluster_heap_lock_output.inc test_cluster_heap_lock_reacquire.inc \
		test_cluster_heap_lock_rebind.inc test_cluster_heap_lock_self.inc \
		test_cluster_heap_update_reacquire.inc test_cluster_heap_delete_owned.inc \
		test_cluster_heap_update_owned.inc test_cluster_heap_toast_capture.inc \
		test_cluster_heap_toast_consume.inc \
		test_cluster_heap_lock_strength.inc test_cluster_heap_scan_lifetime.inc \
		test_cluster_heap_scan_consumers.inc test_cluster_heap_snapshot_consumer.inc \
		test_cluster_heap_index_recheck.inc test_cluster_heap_index_recapture.inc \
		test_cluster_heap_copy_entry.inc test_cluster_heap_copy_exit.inc \
		test_cluster_heap_lock_dispatch.inc test_cluster_heap_vm_lock_entry.inc \
		test_cluster_heap_vm_insert.inc test_cluster_heap_vm_tuple_lock.inc \
		test_cluster_heap_vm_update.inc test_cluster_heap_vm_unwind_helpers.inc \
		test_cluster_heap_vm_delete.inc test_cluster_heap_vm_pretoast.inc \
		test_cluster_pcm_snapshot_owner.inc \
		test_cluster_pcm_transition_owner.inc \
		test_cluster_pcm_abort_read_image.inc \
		test_cluster_pcm_failed_read_eviction.inc \
		test_cluster_pcm_gcs_drop.inc test_cluster_pcm_downgrade.inc test_cluster_pcm_eviction_gate.inc \
		test_cluster_pcm_flush_owner.inc \
		test_cluster_pcm_barrier_proof.inc \
		test_cluster_pcm_preassert_owner.inc test_cluster_pcm_preassert_consumer.inc \
		test_cluster_pcm_pending_consumer.inc \
		test_cluster_pcm_n_predecessor_consumer.inc \
		test_cluster_pcm_source_replay.inc \
		test_cluster_resource_x_terminal_owner.inc \
		test_cluster_resource_x_terminal_gate_consumer.inc \
		test_cluster_resource_x_session_observation.inc \
		test_cluster_resource_x_remote_s_types.inc \
		test_cluster_resource_x_remote_s_staged_gate.inc \
		test_cluster_resource_x_source_final_gate.inc \
		test_cluster_resource_x_source_entry_gate.inc \
		test_cluster_resource_x_source_prepare_gate.inc \
		test_cluster_resource_x_source_first_cleanup.inc \
		test_cluster_resource_x_retained_wait_gate.inc \
		test_cluster_resource_x_predecessor_wait_gate.inc \
		test_cluster_resource_x_dispatch_observation.inc \
		test_cluster_pcm_source_finish_tick.inc \
		test_cluster_pcm_eviction_owner.inc test_cluster_pcm_clock_sweep.inc \
		test_cluster_resource_x_eviction_owner.inc \
		test_cluster_resource_x_failed_round_observation.inc \
		test_cluster_pcm_aux_pass_decision.inc test_cluster_pcm_aux_pass_decision.inc.tmp test_cluster_pcm_aux_consumer.inc test_cluster_pcm_aux_vm_init.inc test_cluster_pcm_aux_ledger.inc test_cluster_pcm_writer_prepare.inc \
		test_cluster_ctrc_dispatch.inc \
		test_cluster_ctrc_run_pass.inc \
		test_cluster_ctrc_read_scope.inc \
		test_cluster_undo_cleaner_holds.inc \
		test_cluster_undo_extent_types.inc test_cluster_undo_extent_claim.inc \
		$(CLUSTER_UNDO_RECORD_TEST_O) $(CLUSTER_UNDO_ALLOC_TEST_O) \
		$(CLUSTER_QVOTEC_PGSA_TEST_O) $(CLUSTER_R4_RUNTIME_VIS_TEST_O) \
		$(CLUSTER_XLOG_INSERT_END_TEST_O) \
		$(CLUSTER_R4_ROUTE_DEDUP_TEST_O) $(CLUSTER_R4_HOT_HEAPAM_TEST_O) \
		$(CLUSTER_R4_HOT_HANDLER_TEST_O) $(CLUSTER_R4_EXEC_TUPLES_TEST_O) \
		$(CLUSTER_R4_HEAPTUPLE_TEST_O) $(CLUSTER_R4_HOT_VIS_TEST_O) \
		$(CLUSTER_R4_SCRATCH_RESOLVER_TEST_O)

install installdirs uninstall installcheck:
	@:

.PHONY: all check check_cluster_undo_segment_half_page_oversized \
	check_pcm_x_write_gate_ast check_pcm_x_write_gate_coverage clean distclean \
	check_resource_x_send_c1 check_resource_x_send_c1_unit \
	check_r11_predecessor_product_manifest \
	check_r11_predecessor_product_manifest_unit \
	check_r11_legacy_source_removed \
	check_r11_source_removal_census \
	check_r11_source_removal_census_unit \
	maintainer-clean install installdirs uninstall installcheck

# Spec 8.4A U9: this deliberately oversized fixture must be rejected by the
# compile-time first-half-page layout guard.  Accept only the named assertion;
# an unrelated compiler failure is not evidence for the invariant.
check_cluster_undo_segment_half_page_oversized: \
		test_cluster_undo_segment_half_page_oversized.c
	@output="$$($(CC) $(CFLAGS) $(CPPFLAGS) -fsyntax-only $< 2>&1)"; status=$$?; \
	if [ "$$status" -eq 0 ]; then \
		echo "# oversized TT fixture unexpectedly compiled"; \
		exit 1; \
	fi; \
	case "$$output" in \
	  *"spec-8.4A U9 oversized TT fixture must fail"*) \
		echo "# oversized TT fixture rejected by U9 half-page assertion" ;; \
	  *) printf '%s\n' "$$output"; exit 1 ;; \
	esac

# test_cluster_diag links cluster_diag.o standalone (spec-1.13 Sprint A).
test_cluster_diag: test_cluster_diag.c unit_test.h \
		$(CLUSTER_VERSION_O) $(CLUSTER_DIAG_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) $(CLUSTER_DIAG_O) -o $@

# test_cluster_stats links cluster_stats.o standalone (spec-1.14 Sprint A).
test_cluster_stats: test_cluster_stats.c unit_test.h \
		$(CLUSTER_VERSION_O) $(CLUSTER_STATS_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) $(CLUSTER_STATS_O) -o $@

# test_cluster_cssd links cluster_cssd.o standalone (spec-2.5 Sprint A
# Step 2).  cluster_cssd.c references shmem / lwlock / proc_exit /
# GetCurrentTimestamp;all stubbed in test_cluster_cssd.c since the
# unit test exercises status_to_string / payload byte-layout / shmem
# init idempotency / handler 4-硬约束 source-grep / deadband factor
# math.  Runtime CssdMain integration tests live in TAP 065 + 085
# (Step 7).
test_cluster_cssd: test_cluster_cssd.c unit_test.h \
		$(CLUSTER_VERSION_O) $(CLUSTER_CSSD_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) $(CLUSTER_CSSD_O) -o $@

# R4 pair-CAS compiles the same QVOTEC source into a test-only object.  The
# macro exposes only the fd-parameterized wrapper; the normal product object
# retains no test symbol or fd setter.
$(CLUSTER_QVOTEC_PGSA_TEST_O): $(top_srcdir)/src/backend/cluster/cluster_qvotec.c
	$(CC) $(CFLAGS) $(CPPFLAGS) -DCLUSTER_QVOTEC_PGSA_UNIT_TEST -c $< -o $@

cluster_qvotec_poll_test.o: cluster_qvotec_poll_test.c $(top_srcdir)/src/backend/cluster/cluster_qvotec.c \
		$(top_srcdir)/src/include/cluster/cluster_qvotec.h \
		$(top_srcdir)/src/include/cluster/cluster_storage_quorum.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -DCLUSTER_QVOTEC_PGSA_UNIT_TEST \
		-Dclock_gettime=cluster_qvotec_test_instr_clock_gettime \
		-DQVOTEC_SOURCE_PATH='"$(abspath $(top_srcdir))/src/backend/cluster/cluster_qvotec.c"' \
		-c $< -o $@

cluster_qvotec_io_test.o: cluster_qvotec_io_test.c $(top_srcdir)/src/backend/cluster/cluster_voting_disk_io.c
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-DVOTING_DISK_IO_SOURCE_PATH='"$(abspath $(top_srcdir))/src/backend/cluster/cluster_voting_disk_io.c"' \
		-c $< -o $@

# Retain the actual functions reached by the voting fixture, not unrelated
# startup-directory and postmaster entry points from the same source file.
# The leave fixture supplies these semantic-owner leaves for its ordinary cases.
test_cluster_stop_activation_product.o: test_cluster_qvotec_activation_product.c Makefile \
		$(top_srcdir)/src/backend/cluster/cluster_semantic_activation.c
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections \
		-Dcluster_semantic_activation_phase1_pristine=test_stop_product_phase1_pristine \
		-Dcluster_semantic_normal_stop_match=test_stop_product_match \
		-Dcluster_semantic_normal_stop_poll=test_stop_product_poll \
		-Dcluster_semantic_normal_stop_current_epoch=test_stop_product_epoch \
		-Dcluster_semantic_normal_stop_read_identity=test_stop_product_read -c $< -o $@

test_cluster_qvotec_activation_product.o: test_cluster_qvotec_activation_product.c \
		$(top_srcdir)/src/backend/cluster/cluster_semantic_activation.c
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections -c $< -o $@

test_cluster_storage_quorum_product.o: $(top_srcdir)/src/backend/cluster/cluster_storage_quorum.c \
		$(top_srcdir)/src/include/cluster/cluster_storage_quorum.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -Dclock_gettime=cluster_qvotec_test_clock_gettime \
		-ffunction-sections -fdata-sections -c $< -o $@

# Build the four-member voting fixture against the actual shared observation
# functions. Only their local shared-memory attachment is supplied by the test.
test_cluster_qvotec_observation.inc: $(top_srcdir)/src/backend/cluster/cluster_reconfig.c Makefile
	awk '/^#else \/\* !USE_PGRAC_CLUSTER/ { exit } \
	     /^cluster_reconfig_(record_observed_slot|get_observed_slot|get_observed_epoch|bootstrap_publish_begin|bootstrap_publish_end|publish_alive_cleared|observed_exit_matches|stop_observation_sequence)\(/ { print prev; emit=1; n++ } \
	     emit { print } /^}/ { emit=0 } { prev=$$0 } \
	     END { if (n != 8 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_qvotec: test_cluster_qvotec.c unit_test.h test_cluster_qvotec_observation.inc \
		$(top_srcdir)/src/include/cluster/cluster_reconfig.h \
		$(top_srcdir)/src/include/cluster/cluster_qvotec.h \
		$(top_srcdir)/src/include/cluster/cluster_storage_quorum.h \
		cluster_unit_no_normal_stop.h \
		$(CLUSTER_VERSION_O) cluster_qvotec_poll_test.o $(CLUSTER_QUORUM_DECISION_O) \
		$(CLUSTER_NODE_REMOVE_POLICY_O) \
		$(CLUSTER_EPOCH_BALLOT_O) $(CLUSTER_REPLACEMENT_REQUEST_O) \
		$(CLUSTER_MEMBERSHIP_O) \
		cluster_qvotec_io_test.o $(CLUSTER_UNDO_BLOCK0_O) \
		$(CLUSTER_UNDO_ROOT_DESCRIPTOR_O) \
		test_cluster_qvotec_activation_product.o test_cluster_storage_quorum_product.o
	$(CC) $(CFLAGS) $(CPPFLAGS) -DCLUSTER_QVOTEC_PGSA_UNIT_TEST \
		-DQVOTEC_SOURCE_PATH='"$(abspath $(top_srcdir))/src/backend/cluster/cluster_qvotec.c"' \
		-DLMON_SOURCE_PATH='"$(abspath $(top_srcdir))/src/backend/cluster/cluster_lmon.c"' \
		-DSHMEM_SOURCE_PATH='"$(abspath $(top_srcdir))/src/backend/cluster/cluster_shmem.c"' \
		-DSEMANTIC_SOURCE_PATH='"$(abspath $(top_srcdir))/src/backend/cluster/cluster_semantic_activation.c"' \
		-DSEMANTIC_HEADER_PATH='"$(abspath $(top_srcdir))/src/include/cluster/cluster_semantic_activation.h"' \
		-DCLUSTER_MAKEFILE_PATH='"$(abspath $(top_srcdir))/src/backend/cluster/Makefile"' $< \
		$(CLUSTER_VERSION_O) cluster_qvotec_poll_test.o $(CLUSTER_QUORUM_DECISION_O) \
		$(CLUSTER_NODE_REMOVE_POLICY_O) \
		$(CLUSTER_EPOCH_BALLOT_O) $(CLUSTER_REPLACEMENT_REQUEST_O) \
		$(CLUSTER_MEMBERSHIP_O) \
		cluster_qvotec_io_test.o $(CLUSTER_UNDO_BLOCK0_O) \
		$(CLUSTER_UNDO_ROOT_DESCRIPTOR_O) \
		test_cluster_qvotec_activation_product.o test_cluster_storage_quorum_product.o \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) \
		$(top_builddir)/src/common/libpgcommon.a \
		$(CLUSTER_UNIT_PORT_LIBS) $(LDFLAGS) -lssl -lcrypto -o $@

# spec-2.28 Sprint A Step 1 — cluster_fence.o standalone link.  Stubs all
# PG runtime deps (shmem / lwlock / timestamp / errlog).  T-fence-1 verifies
# GUC default + shmem layout init + flag default + 6 API survival.  Real
# ProcSignal handler / postgres.c hook / LMON broadcast / postmaster
# trigger land Steps 2-3.
test_cluster_fence: test_cluster_fence.c unit_test.h \
		$(CLUSTER_VERSION_O) $(CLUSTER_FENCE_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) $(CLUSTER_FENCE_O) -o $@

# spec-2.29 Sprint A Step 1: test_cluster_reconfig links cluster_reconfig.o
# + cluster_epoch.o standalone.  Foundation layer — shmem layout + sizeof
# bounds (P2.8) + observe_remote CAS-loop semantics (D18b) +
# advance_for_reconfig pre/post snapshot (D18) + CLUSTER_EPOCH_OBSERVE_MAX_JUMP
# constant.  Real LMON tick body / ProcessInterrupts wiring land Step 2.
# spec-5.15 D2: cluster_reconfig.o now references cluster_membership_attach (and
# the membership-state accessors in the tick), so the standalone test links
# cluster_membership.o too; cluster_qvotec_in_quorum is stubbed in the test.
test_cluster_qvotec_baseline.inc: $(top_srcdir)/src/backend/cluster/cluster_qvotec.c Makefile
	awk '/^qvotec_build_baseline_marker\(/ { emit=1; count++; print "static void" } \
	     emit { print } emit && /^}/ { emit=0 } \
	     END { if (count != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_reconfig: test_cluster_reconfig.c unit_test.h test_cluster_qvotec_baseline.inc \
		$(CLUSTER_VERSION_O) $(CLUSTER_RECONFIG_O) $(CLUSTER_EPOCH_O) \
		$(CLUSTER_EPOCH_BALLOT_O) \
		$(CLUSTER_TOUCHED_PEERS_O) $(CLUSTER_MEMBERSHIP_O) \
		$(CLUSTER_REPLACEMENT_EPISODE_O) $(CLUSTER_REPLACEMENT_WIRE_O) \
		$(CLUSTER_FORMATION_MARKER_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) $(CLUSTER_RECONFIG_O) $(CLUSTER_EPOCH_O) \
		$(CLUSTER_EPOCH_BALLOT_O) \
		$(CLUSTER_TOUCHED_PEERS_O) $(CLUSTER_MEMBERSHIP_O) \
		$(CLUSTER_REPLACEMENT_EPISODE_O) $(CLUSTER_REPLACEMENT_WIRE_O) \
		$(CLUSTER_FORMATION_MARKER_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-2.6 Sprint A Step 2 D3: cluster_voting_disk_io.o standalone test.
# Real syscalls (open / pread / pwrite / fdatasync) on a temp file —
# no PG runtime needed.  CRC32C symbols (pg_comp_crc32c hardware
# pointer + slow / sb8 / armv8 / sse42 backends) come from
# libpgport_srv.a which selects the correct backend per platform
# at configure time (was: hardcoded pg_crc32c_armv8_srv.o which
# only exists on aarch64 — fast-gate Linux x86 broke).
test_cluster_voting_disk_io: test_cluster_voting_disk_io.c unit_test.h \
		$(CLUSTER_VERSION_O) $(CLUSTER_VOTING_DISK_IO_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) $(CLUSTER_VOTING_DISK_IO_O) \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-2.6 Sprint A Step 2 D4: cluster_quorum_decision.o standalone test.
# Pure logic — no shmem, no I/O, no logging.  Synthetic slot matrix
# tests majority math + collision direction (Q6 v0.2 newer-self-FATAL).
# Original process-local diagnostic context for the bootstrap publication slice.
test_cluster_qvotec_initial_trace.inc: $(top_srcdir)/src/backend/cluster/cluster_qvotec.c Makefile
	awk '/^static struct \{/ { capture=1 } \
	     capture { body=body $$0 "\n" } \
	     capture && /^}.*;/ { if ($$0 == "} qvotec_initial_trace;") { printf "%s", body; found++ } capture=0; body="" } \
	     END { if (found != 1 || capture) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_qvotec_slot_progress.inc: $(top_srcdir)/src/backend/cluster/cluster_qvotec.c Makefile
	awk '/^#define QVOTEC_SLOT_HISTORY_SIZE / { emit=1; types++ } \
	     /^qvotec_observe_slot\(/ { observe=1; observers++ } \
	     emit { print } observe && /^}$$/ { emit=0; observe=0 } \
	     END { if (types != 1 || observers != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_qvotec_bootstrap_publish.inc: $(top_srcdir)/src/backend/cluster/cluster_qvotec.c Makefile
	awk '/cluster_reconfig_bootstrap_publish_begin\(\);/ { emit=1; begin++ } \
	     emit { print } /cluster_reconfig_bootstrap_publish_end\(\);/ { emit=0; end++ } \
	     END { if (begin != 1 || end != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_quorum_decision: test_cluster_quorum_decision.c unit_test.h \
		test_cluster_qvotec_bootstrap_publish.inc test_cluster_qvotec_initial_trace.inc \
		test_cluster_qvotec_slot_progress.inc \
		$(CLUSTER_VERSION_O) $(CLUSTER_QUORUM_DECISION_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) $(CLUSTER_QUORUM_DECISION_O) -o $@

# Exercise the original Startup finish and private input layouts against the SCN clock.
test_cluster_scn_finish.inc: $(top_srcdir)/src/backend/access/transam/xlogrecovery.c Makefile
	awk '/^typedef struct (XLogRecoveryCtlData|ClusterColdTypedReplay)$$/ { emit=1; types++ } \
	     /^cluster_typed_replay_finish\(/ { print "static void"; emit=1; funcs++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (types != 2 || funcs != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_scn: test_cluster_scn.c unit_test.h test_cluster_scn_finish.inc \
		$(CLUSTER_VERSION_O) $(CLUSTER_SCN_O) $(CLUSTER_PAGE_PRODUCER_O) cluster_unit_port_stubs.o
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) $(CLUSTER_SCN_O) $(CLUSTER_PAGE_PRODUCER_O) $(CLUSTER_COLD_PLAN_O) $(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-7.4 D1: test_cluster_scn_frontier links cluster_scn.o standalone
# (same stub model as test_cluster_scn) and exercises the durable
# pending registry real-behavior paths via the in-process shmem buffer.
test_cluster_scn_frontier: test_cluster_scn_frontier.c unit_test.h \
		$(CLUSTER_VERSION_O) $(CLUSTER_SCN_O) cluster_unit_port_stubs.o
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) $(CLUSTER_SCN_O) cluster_unit_port_stubs.o -o $@

# spec-6.4 D1: test_cluster_adg links the dependency-light ADG pure
# primitives.  SCN comparators are stubbed locally so this binary does not pull
# cluster_scn.o's backend/shmem dependencies.
test_cluster_adg: test_cluster_adg.c unit_test.h \
		$(CLUSTER_VERSION_O) $(CLUSTER_ADG_O) $(CLUSTER_LNS_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) $(CLUSTER_ADG_O) $(CLUSTER_LNS_O) \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-2.13 D6: test_cluster_ges links cluster_ges.o standalone.
# cluster_ges.c references ShmemInitStruct + cluster_shmem_register_region
# + pg_atomic_*; test stubs all of these (union force-align for shmem
# buffer per L105) and exercises the 2 handler stubs + 2 accessors real
# behavior (T-ges-1 a/b/c/d/e).
# spec-5.1b D1: cluster_ges.o now references ges_modes_compatible (frozen
# matrix), so link the pure cluster_ges_mode.o (standalone-linkable, no new deps).
test_cluster_ges_recovery_modes.inc: $(top_srcdir)/src/backend/cluster/cluster_startup_phase.c Makefile
	awk '/^cluster_recovery_authority_resid_mode_allowed\(/ { print "bool"; emit=1; count++ } \
	     emit { print } /^}/ { emit=0 } END { if (count != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_ges test_cluster_ges_release: %: %.c test_cluster_ges.c unit_test.h test_cluster_ges_recovery_modes.inc \
		$(CLUSTER_VERSION_O) $(CLUSTER_GES_O) $(CLUSTER_GES_MODE_O) \
		$(CLUSTER_REPLACEMENT_WIRE_O) $(CLUSTER_UNIT_PORT_LIBS)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) $(CLUSTER_GES_O) $(CLUSTER_GES_MODE_O) \
		$(CLUSTER_REPLACEMENT_WIRE_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# Spec 8.4A D1: exact-key cooperative poll snapshots and consumes a
# delivered reply under the reply-table lock without waiting on the CV.
test_cluster_ges_reply_wait: test_cluster_ges_reply_wait.c unit_test.h \
		$(CLUSTER_GES_REPLY_WAIT_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_GES_REPLY_WAIT_O) \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# Use the original cross-process wake contract, including its self-PID guard.
test_cluster_grd_work_wakeup.inc: $(top_srcdir)/src/backend/cluster/cluster_lmon.c Makefile
	awk '/^cluster_lmon_wakeup\(/ { print "void"; emit=1; count++ } \
	     emit { print } /^}/ { emit=0 } END { if (count != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

# P0#3: fixed-capacity, no-overwrite GES cleanup deferred-retry queue.
test_cluster_grd_outbound: test_cluster_grd_outbound.c unit_test.h test_cluster_grd_work_wakeup.inc \
		$(CLUSTER_VERSION_O) $(top_srcdir)/src/backend/cluster/cluster_grd_outbound.c \
		$(top_srcdir)/src/backend/cluster/cluster_grd_work_queue.c \
		hw_handoff_cluster_control_request.o hw_handoff_cluster_control_retire.o
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections $< \
		$(CLUSTER_VERSION_O) hw_handoff_cluster_control_request.o \
		hw_handoff_cluster_control_retire.o $(R4_RUNTIME_VIS_TEST_DEAD_STRIP) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-2.14 D11: test_cluster_grd links cluster_grd.o standalone.
# cluster_grd.c references ShmemInitStruct + cluster_shmem_register_region
# + cluster_conf_lookup_node + pg_atomic_*; test stubs all of these
# (union force-align L105 + mock declared list) and exercises ClusterResId
# encode/decode + hash distribution + sparse-node master mapping + 4-class
# is_cluster_aware classifier (T-grd-1 a/b/c/d/e/f).
test_cluster_grd_stop_types.inc: $(top_srcdir)/src/backend/cluster/cluster_grd.c $(srcdir)/Makefile
	awk '/^#define PGRAC_GRD_MAX_(HOLDERS|WAITERS|CONVERTS) / { print; constants++ } \
	     /^typedef struct ClusterGrd(Holder|Waiter|Reservation) \{/ || /^typedef (struct GrdVector|enum GrdVectorKind) \{/ || /^struct ClusterGrdEntry \{/ { emit=1; count++ } \
	     emit { print } /^}/ { emit=0 } END { if (count != 6 || constants != 3) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_grd_routing.inc: $(top_srcdir)/src/backend/cluster/cluster_gcs.c $(srcdir)/Makefile
	awk '/^typedef struct ClusterGcsShared \{/ { emit=1; types++ } \
	     /^cluster_gcs_lookup_master(_static)?\(/ { print "static int"; emit=1; functions++ } \
	     emit { print } /^}/ { emit=0 } \
	     /^static ClusterGcsShared \*ClusterGcs =/ { print; pointers++ } \
	     END { if (types != 1 || functions != 2 || pointers != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_grd test_cluster_grd_ko_cancel: %: %.c test_cluster_grd.c test_cluster_grd_pool.inc unit_test.h test_cluster_grd_stop_types.inc \
		test_cluster_grd_routing.inc \
		test_cluster_hw_authority_gate.inc \
		$(CLUSTER_VERSION_O) $(CLUSTER_GRD_O) $(CLUSTER_GES_MODE_O) $(CLUSTER_UNIT_PORT_LIBS)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) $(CLUSTER_GRD_O) $(CLUSTER_GES_MODE_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-5.10 D9: test_cluster_grd_starvation links cluster_grd.o standalone
# (same stub surface as test_cluster_grd; the spec-5.8 LMD wait-edge API is
# modelled by the in-file ut_wfg spy).
test_cluster_grd_starvation: test_cluster_grd_starvation.c test_cluster_grd_pool.inc unit_test.h \
		$(CLUSTER_VERSION_O) $(CLUSTER_GRD_O) $(CLUSTER_GES_MODE_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) $(CLUSTER_GRD_O) $(CLUSTER_GES_MODE_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-2.19 D13: test_cluster_lmd links cluster_lmd.o standalone.
# cluster_lmd.c references ShmemInitStruct + cluster_shmem_register_region
# + LWLock + ConditionVariable + pg_atomic_* + GetCurrentTimestamp; test
# stubs all of these (union force-align for shmem buffer per L105) and
# exercises HC4 exact-predicate (T-lmd-5 critical — `>= LMD_READY` false-
# positive regression防御 / L124 NEW lesson) + HC2 4-state semantic split
# + HC3 producer wake + HC6 skeleton "no graph maintenance" + L122
# alphabetic ordering.
test_cluster_lmd_pending.inc: $(top_srcdir)/src/backend/cluster/cluster_lmd_tarjan.c Makefile
	awk '/^lmd_probe_wait\(/ { print "static void"; helper=1; waiters++ } \
	     /^cluster_lmd_victim_exclude_init\(/ { print "void"; helper=1 } \
	     /^cluster_lmd_victim_exclude_contains\(/ || /^cluster_lmd_victim_exclude_add\(/ { print "bool"; helper=1 } \
	     helper { print } /^}/ { helper=0 } \
	     /^#define CLUSTER_LMD_PENDING_CANCEL_MAX / { emit=1; count++ } \
	     /^cluster_lmd_pending_cancel_tick\(/ { last=1 } \
	     emit { print } /^}/ && last { emit=0; last=0; end++ } \
	     END { if (count != 1 || end != 1 || waiters != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_lmd: test_cluster_lmd.c test_cluster_lmd_pending.inc test_cluster_lmon_stop_service.inc unit_test.h \
		$(top_builddir)/src/backend/cluster/cluster_service_observe.o cluster_unit_service_stubs.o \
		$(CLUSTER_VERSION_O) $(top_srcdir)/src/backend/cluster/cluster_lmd.c
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) \
		$(top_builddir)/src/backend/cluster/cluster_service_observe.o cluster_unit_service_stubs.o \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

test_cluster_lmd_groups: test_cluster_lmd_groups.c unit_test.h \
		$(top_srcdir)/src/backend/cluster/cluster_lmd_tarjan.c \
		$(top_srcdir)/src/include/cluster/cluster_lmd.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections $< \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-5.8 D1a: test_cluster_lmd_graph links cluster_lmd_graph.o standalone.
# cluster_lmd_graph.c references ShmemInitStruct + ShmemInitHash + hash_search
# + hash_seq_* + LWLock + pg_atomic_* + add_size + hash_estimate_size; the test
# stubs all of these (a faithful fake HTAB keyed on infoP->keysize) and pins
# the multi-edge schema: same waiter + multiple distinct blockers keeps every
# edge, remove-by-waiter deletes all of them.
test_cluster_lmd_graph: test_cluster_lmd_graph.c unit_test.h \
		$(CLUSTER_VERSION_O) $(top_srcdir)/src/backend/cluster/cluster_lmd_graph.c
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-5.8 D1d: test_cluster_lmd_wait_state links cluster_lmd_wait_state.o
# standalone.  The wait-state object depends only on pg_atomic (libpgport);
# the test exercises publish / clear / read / reset + wait_seq ABA on a
# ClusterLmdProcWaitState directly (no PGPROC / shmem needed).
$(CLUSTER_LMD_WAIT_STATE_O): $(top_srcdir)/src/include/cluster/cluster_lmd_wait_state.h

test_cluster_lmd_wait_state: test_cluster_lmd_wait_state.c unit_test.h \
		$(top_srcdir)/src/include/cluster/cluster_lmd_wait_state.h \
		$(CLUSTER_VERSION_O) $(CLUSTER_LMD_WAIT_STATE_O)
	$(CC) $(CFLAGS) $(PTHREAD_CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) $(CLUSTER_LMD_WAIT_STATE_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) $(PTHREAD_LIBS) -o $@

# spec-5.9 D3: test_cluster_cancel_token links cluster_cancel_token.o
# standalone.  The match logic (consume_against) only needs the spinlock +
# the counter-inc stubs; the consume() wrapper's globals (MyProc / flag /
# wait-state read / epoch) are stubbed locally and never exercised here.
test_cluster_cancel_token: test_cluster_cancel_token.c unit_test.h \
		$(CLUSTER_VERSION_O) $(CLUSTER_CANCEL_TOKEN_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) $(CLUSTER_CANCEL_TOKEN_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# The collector test includes the real source to exercise private malformed
# state without a duplicated layout. The ordinary product object is built
# separately. The shmem REPORT collector depends on ShmemInitStruct + LWLock +
# pg_atomic + a member-admit helper; the test stubs all of these (fake region +
# faithful local member_admit copy) and pins the complete / duplicate / stale /
# unexpected / overflow / multi-node / reset contract (Rule 8.A).
test_cluster_lmd_probe_collector: test_cluster_lmd_probe_collector.c unit_test.h \
		$(CLUSTER_VERSION_O) $(top_srcdir)/src/backend/cluster/cluster_lmd_probe_collector.c
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-2.20 D13: test_cluster_lock_acquire links cluster_lock_acquire.o
# standalone.  cluster_lock_acquire.c references cluster_lms_is_ready /
# cluster_lms_enabled / cluster_grd / pg_atomic_*; test stubs all PG
# backend symbols locally and exercises S1-S7 individual step API + top-
# level dispatch + HC1 fail-closed + I1 monotonic forward transition.
test_cluster_lock_acquire test_cluster_acquire_ko_cancel test_cluster_ax_binding: %: %.c test_cluster_lock_acquire.c unit_test.h \
		$(CLUSTER_VERSION_O) $(CLUSTER_LOCK_ACQUIRE_O) $(CLUSTER_GES_MODE_O) $(CLUSTER_LOCK_OWNER_O) $(CLUSTER_CONTROL_REQUEST_O) $(CLUSTER_UNIT_PORT_LIBS)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) $(CLUSTER_LOCK_ACQUIRE_O) $(CLUSTER_GES_MODE_O) $(CLUSTER_LOCK_OWNER_O) \
		$(CLUSTER_CONTROL_REQUEST_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# Native in-place allocator boundary: no DSA/free-page substitutes.
test_cluster_grd_dsa: test_cluster_grd_dsa.c unit_test.h \
        $(top_builddir)/src/backend/utils/mmgr/dsa.o \
        $(top_builddir)/src/backend/utils/mmgr/freepage.o
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(top_builddir)/src/backend/utils/mmgr/dsa.o \
		$(top_builddir)/src/backend/utils/mmgr/freepage.o \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) -o $@

# HW handoff uses production objects in two independent address spaces.
# Section splitting removes unrelated backend entry points, not tested code.
HW_HANDOFF_OBJECTS = $(addprefix hw_handoff_,cluster_grd.o cluster_ges.o \
    cluster_ges_reply_wait.o cluster_lock_acquire.o cluster_lock_owner.o cluster_ges_mode.o cluster_lmd_wait_state.o \
    cluster_control_request.o cluster_control_retire.o)
$(HW_HANDOFF_OBJECTS): hw_handoff_%.o: $(top_srcdir)/src/backend/cluster/%.c \
        $(top_srcdir)/src/include/cluster/cluster_content_trace.h \
        $(top_srcdir)/src/include/cluster/cluster_grd.h \
        $(top_srcdir)/src/include/cluster/cluster_ges_handoff.h \
        $(top_srcdir)/src/include/cluster/cluster_ges.h \
        $(top_srcdir)/src/include/cluster/cluster_lock_acquire.h \
        $(top_srcdir)/src/include/cluster/cluster_lock_owner.h \
        $(top_srcdir)/src/include/cluster/cluster_control_request.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections -c $< -o $@

test_cluster_hw_handoff: test_cluster_hw_handoff.c test_cluster_grd.c test_cluster_grd_pool.inc unit_test.h \
        test_cluster_grd_stop_types.inc \
        test_cluster_grd_routing.inc test_cluster_hw_authority_gate.inc \
        $(HW_HANDOFF_OBJECTS)
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections $< \
		$(HW_HANDOFF_OBJECTS) $(R4_RUNTIME_VIS_TEST_DEAD_STRIP) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

test_cluster_grd_capacity: test_cluster_grd_capacity.c test_cluster_hw_handoff.c test_cluster_grd.c \
        $(top_srcdir)/src/backend/cluster/cluster_ges_holder.c \
        $(top_srcdir)/src/include/cluster/cluster_ges_holder.h \
        test_cluster_grd_pool.inc test_cluster_grd_stop_types.inc test_cluster_startup_interrupt.inc \
        test_cluster_grd_routing.inc test_cluster_hw_authority_gate.inc $(HW_HANDOFF_OBJECTS)
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections $< \
		$(HW_HANDOFF_OBJECTS) $(R4_RUNTIME_VIS_TEST_DEAD_STRIP) \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-5.5 D3/D8: test_cluster_advisory links cluster_advisory.o standalone.
# PGRAC: exact control retirement uses the same production GRD/GES objects.
# Author: SqlRush <sqlrush@gmail.com>
test_cluster_control_retire_master: test_cluster_control_retire_master.c test_cluster_hw_handoff.c test_cluster_grd.c test_cluster_grd_pool.inc unit_test.h \
        test_cluster_grd_stop_types.inc \
        test_cluster_grd_routing.inc test_cluster_hw_authority_gate.inc \
		$(HW_HANDOFF_OBJECTS)
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections $< \
		$(HW_HANDOFF_OBJECTS) $(R4_RUNTIME_VIS_TEST_DEAD_STRIP) \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) -o $@

test_cluster_control_cf_poll: test_cluster_control_cf_poll.c test_cluster_hw_handoff.c test_cluster_grd.c test_cluster_grd_pool.inc unit_test.h \
        test_cluster_grd_stop_types.inc \
        test_cluster_grd_routing.inc test_cluster_hw_authority_gate.inc \
		$(HW_HANDOFF_OBJECTS)
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections $< \
		$(HW_HANDOFF_OBJECTS) $(R4_RUNTIME_VIS_TEST_DEAD_STRIP) \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) -o $@

# cluster_advisory.c references ShmemInitStruct + cluster_shmem_register_region
# + pg_atomic_* ; the test stubs the shmem allocator (L105 union force-align)
# and exercises the session-scope predicate + observability counters.  Release-
# path / backend-exit drain behaviour is covered by cluster_tap t/286.
CLUSTER_ADVISORY_O = $(top_builddir)/src/backend/cluster/cluster_advisory.o
test_cluster_advisory: test_cluster_advisory.c unit_test.h \
		$(CLUSTER_VERSION_O) $(CLUSTER_ADVISORY_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) $(CLUSTER_ADVISORY_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-2.30 D9: test_cluster_pcm_lock links cluster_pcm_lock.o standalone.
# cluster_pcm_lock.c references 20 PG-runtime symbols (ShmemInit* / LWLock* /
# hash_* / GetCurrentTimestamp / ereport / NBuffers / pg_atomic_* /
# cluster_node_id / cluster_shmem_register_region / cluster_injection_*).
# Test stubs all of these and drives a tiny fake shared HTAB so the real
# acquire/release/upgrade/downgrade/query paths are exercised standalone.
# Compile the unchanged product source with only its clock dependency redirected.
# No test clock or test-only branch enters the production object.
test_cluster_pcm_lock_clock_product.o: \
		$(top_srcdir)/src/backend/cluster/cluster_pcm_lock.c \
		$(top_srcdir)/src/include/cluster/cluster_pi_write.h \
		$(top_srcdir)/src/include/cluster/cluster_pcm_x_bufmgr.h \
		$(top_srcdir)/src/include/cluster/cluster_pcm_lock.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections \
		-Dclock_gettime=cluster_test_pcm_clock_gettime -c $< -o $@

test_cluster_pcm_wait_consumer.inc: $(top_srcdir)/src/backend/cluster/cluster_gcs_block.c Makefile
	awk '/if \(action != RESOURCE_X_BOOTSTRAP_ROUND_WAIT\)/ { emit=1; begin++ } \
	     emit && /diagnostic_wait_failure = cluster_pcm_rx_take_wait_failure/ { emit=0; end++ } \
	     emit { print } \
	     END { if (begin != 1 || end != 1 || emit) exit 1 }' $< > $@

test_cluster_pcm_predecessor_consumer.inc: $(top_srcdir)/src/backend/cluster/cluster_gcs_block.c Makefile
	awk '/diagnostic_stage = "retained-release-wait";/ { emit=1; begin++ } \
	     emit && /^\t\t\t\t}$$/ { emit=0; end++ } \
	     emit { print } \
	     END { if (begin != 1 || end != 1 || emit) exit 1 }' $< > $@

test_cluster_pcm_ready_scheduler.inc: $(top_srcdir)/src/backend/cluster/cluster_gcs_block.c Makefile
	awk '/^gcs_block_resource_x_stage_ready_tag\(/ { print "static void"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (found != 1 || emit) exit 1 }' $< > $@

test_cluster_pcm_source_replay.inc: $(top_srcdir)/src/backend/cluster/cluster_gcs_block.c Makefile
	awk '/^gcs_block_resource_x_retained_pair_replay\(/ { print "static ResourceXApplyResult"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (found != 1 || emit) exit 1 }' $< > $@

test_cluster_pcm_source_replay_consumer.inc: $(top_srcdir)/src/backend/cluster/cluster_gcs_block.c Makefile
	awk '/^\t\t\t\treplay_result([[:space:]]*=|$$)/ { emit=1; begin++ } \
	     emit && /^\t\t\t}/ { emit=0; end++ } \
	     emit { print } \
	     END { if (begin != 1 || end != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_pcm_source_owner_layout.inc: $(top_srcdir)/src/backend/cluster/cluster_pcm_lock.c Makefile
	awk '/^typedef struct ClusterPcmResourceXLocalHandoff / { emit=1; handoff++ } \
	     /^typedef struct ClusterPcmResourceXLocalOwner / { emit=1; owner++ } \
	     emit { print } /^} ClusterPcmResourceXLocal/ { emit=0 } \
	     END { if (handoff != 1 || owner != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

# Keep the byte-empty canonical guard and its private layouts production-exact.
test_cluster_pcm_master_receipt.inc: $(top_srcdir)/src/backend/cluster/cluster_pcm_lock.c Makefile
	awk '/^#define RESOURCE_X_BOOTSTRAP_RECEIPT_/ { print; constants++ } \
	     /^typedef struct ClusterPcmResourceX(MasterRequest|BootstrapReceipt) / { emit=1; types++ } \
	     /^pcm_resource_x_bootstrap_receipt_(valid|supersedable)\(/ && !/;$$/ { print "static bool"; emit=1; funcs++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (constants != 3 || types != 2 || funcs != 2 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_pcm_stop_fields.inc: $(top_srcdir)/src/backend/cluster/cluster_pcm_lock.c Makefile
	awk '/^typedef struct PcmConvertQueue PcmConvertQueue;/ { print; forward++ } \
	     /^typedef struct ClusterPcmResourceXRequesterSend / { emit=1; send++ } \
	     /^typedef struct ClusterPcmResourceXBootstrapRound / { emit=1; round++ } \
	     /^struct GrdEntry \{/ { print "struct StopPcmEntryLayout {"; emit=1; entry++; next } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (forward != 1 || send != 1 || round != 1 || entry != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

# Use the actual bounded pump and its limits with the real PCM fixture.
test_cluster_pcm_lms_intent_pump.inc: $(top_srcdir)/src/backend/cluster/cluster_lms_outbound.c Makefile
	awk '/^#define PGRAC_LMS_RESOURCE_X_PROBE_BUDGET / { print; probe++ } \
	     /^#define PGRAC_LMS_RESOURCE_X_CALLS_PER_TICK / { print; calls++ } \
	     /^cluster_lms_outbound_resource_x_intent_pump\(/ { print "int"; emit=1; pump++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (probe != 1 || calls != 1 || pump != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_pcm_master_durable.inc: $(top_srcdir)/src/backend/cluster/cluster_gcs_block.c Makefile
	awk '/^gcs_block_resource_x_put_u(32|64)\(/ { print "static void"; emit=1; count++ } \
	     /^gcs_block_(compute_checksum|pcm_x_resource_x_durable_proof_crc)\(/ { print "static uint32"; emit=1; count++ } \
	     /^cluster_gcs_block_compute_checksum\(/ { print "uint32"; emit=1; count++ } \
	     /^gcs_block_resource_x_master_durable_(read|admitted)\(/ { print "static bool"; emit=1; count++ } \
	     /^gcs_block_pcm_x_resource_x_master_durable_try\(/ { print "static ResourceXApplyResult"; emit=1; count++ } \
	     /^cluster_gcs_block_resource_x_master_durable_tick\(/ { print "ResourceXApplyResult"; emit=1; count++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (count != 9 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

# Exercise the actual master queue callback and its peer/ACK path.
test_cluster_pcm_bootstrap_tick.inc: $(top_srcdir)/src/backend/cluster/cluster_gcs_block.c Makefile
	awk '/^\/\* Begin ordinary acquire STALE observation/ { observation=1 } \
	     observation { print } /^\/\* End ordinary acquire STALE observation/ { observation=0 } \
	     /^gcs_block_resource_x_target_peer_(capture|result)_exact\(/ { \
	       sig=$$0; last=$$0; while (last !~ /[;{}]$$/ && (getline nxt) > 0) { sig = sig "\n" nxt; last = nxt } \
	       if (last !~ /;$$/) { print "static ResourceXApplyResult"; print sig; emit=1; count++ }; next } \
	     /^gcs_block_resource_x_bootstrap_ack_stage_exact\(/ { print "static bool"; emit=1; count++ } \
	     /^gcs_block_resource_x_bootstrap_admitted\(/ { print "static ResourceXApplyResult"; emit=1; count++ } \
	     /^cluster_gcs_block_resource_x_bootstrap_tick\(/ { print "ResourceXApplyResult"; emit=1; count++ } \
	     /^gcs_block_resource_x_gate_session_recheck_result\(/ { print "static ResourceXApplyResult"; emit=1; count++ } \
	     /^typedef struct GcsAcquireDataCheck / { emit=1 } \
	     /^gcs_block_resource_x_acquire_context_result\(/ { print "static ResourceXApplyResult"; emit=1; count++ } \
	     /^\/\* Resolve the boot session used by the PCM-X frontier/ { auth_section=1 } \
	     auth_section && /^gcs_block_pcm_x_authenticated_session_result\(/ { print "static PcmXSessionAuthResult"; emit=1; count++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (count != 8 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

# Exercise the actual final LMS0 wait adjustment with the real PCM fixture.
test_cluster_pcm_lms_intent_wait.inc: $(top_srcdir)/src/backend/cluster/cluster_lms.c Makefile
	awk '/DATA tick owns separate management\/dispatch brackets/ { wait_section=1; begin++ } \
	     wait_section && /if \(cluster_lms_data_plane_enabled\(\)\)/ { data=1 } \
	     data && /lms_wait_timeout_ms[ \t]*=[ \t]*cluster_pcm_lock_resource_x_outbound_wait_timeout\(/ { print; adjusted++ } \
	     data && /^[ \t]*lms_wait_timeout_ms[ \t]*$$/ { \
	       line=$$0; \
	       if ((getline nxt) > 0 && nxt ~ /^[ \t]*=[ \t]*cluster_pcm_lock_resource_x_outbound_wait_timeout\(/) { \
	         print line; print nxt; adjusted++; next } } \
	     data && /cluster_lms_data_plane_tick\(lms_wait_timeout_ms\)/ { data=0; wait_section=0; end++ } \
	     END { if (begin != 1 || adjusted != 1 || end != 1 || data || wait_section) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_pcm_settlement_ingress.inc: $(top_srcdir)/src/backend/cluster/cluster_gcs_block.c Makefile
	awk '/^gcs_block_resource_x_source_settlement_(run|ingress|ingress_owned)\(/ { print "static ResourceXApplyResult"; emit=1; count++ } \
	     /^cluster_gcs_block_resource_x_source_settlement_tick\(/ { print "ResourceXApplyResult"; emit=1; count++ } \
	     /^gcs_block_resource_x_control_s_release\(/ { print "static ClusterPcmOwnResult"; emit=1; count++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (count != 5 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

TESTS += test_cluster_g5_refs test_cluster_g5_holders
all: test_cluster_g5_refs test_cluster_g5_holders

test_cluster_g5_refs test_cluster_g5_holders: test_cluster_pcm_lock.c
test_cluster_g5_holders: test_cluster_g5_holder_protocol.inc

test_cluster_g5_holder_protocol.inc: $(top_srcdir)/src/backend/cluster/cluster_gcs_block.c Makefile
	awk '/^typedef enum GcsInvalRoundOutcome / { emit=1; types++ } \
	     /^#define GCS_INVAL_BUSY_(MAX_RETRIES|BACKOFF_BASE_US) / { print; defs++ } \
	     /^gcs_block_compute_invalidate(_ack)?_checksum\(/ { print "static uint32"; emit=1; funcs++ } \
	     /^gcs_(invalidate_wait_epoch_changed|block_broadcast_invalidate_and_wait_ext)\(/ { print "static bool"; emit=1; funcs++ } \
	     /^gcs_block_local_x_upgrade_attempt\(/ { print "static bool"; emit=1; funcs++ } \
	     /^cluster_gcs_block_local_x_upgrade_until\(/ { print "#define TEST_G5_HAS_UPGRADE_UNTIL 1" } \
	     /^cluster_gcs_block_local_x_upgrade(_ext|_until)?\(/ { print "bool"; emit=1; funcs++ } \
	     /^cluster_gcs_handle_block_invalidate_ack_envelope\(/ { print "static void"; emit=1; funcs++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (types != 1 || defs != 2 || funcs != 9 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

RESOURCE_X_PCM_TEST_O = test_cluster_pcm_lock_clock_product.o
RESOURCE_X_PCM_TEST_COMMON_LIB = $(top_builddir)/src/common/libpgcommon_srv.a
test_cluster_pcm_lock test_cluster_g5_refs test_cluster_g5_holders test_cluster_pcm_object_retire test_cluster_pcm_stop_cv test_cluster_pcm_wait_exit test_cluster_pcm_read_grant test_cluster_resource_x_acquire_ingress test_cluster_resource_x_acquire_stale test_cluster_resource_x_decision_send test_cluster_resource_x_decision_publish test_cluster_resource_x_holder_send test_cluster_resource_x_master_ack test_cluster_resource_x_master_done test_cluster_resource_x_master_consumed test_cluster_resource_x_master_quiet test_cluster_resource_x_master_unarmed test_cluster_resource_x_disk_x_done test_cluster_resource_x_source_ack test_cluster_resource_x_s_source test_cluster_resource_x_source_done test_cluster_resource_x_local_done test_cluster_resource_x_clean_settlement test_cluster_resource_x_pi_carrier test_cluster_resource_x_x_source_carrier test_cluster_resource_x_pi_handoff test_cluster_resource_x_write_settlement test_cluster_resource_x_pi_replace test_cluster_resource_x_source_prepare: %: %.c test_cluster_pcm_lock.c unit_test.h test_cluster_pcm_wait_consumer.inc \
		test_cluster_pcm_master_durable.inc \
		test_cluster_pcm_bootstrap_tick.inc \
		test_cluster_pcm_settlement_ingress.inc \
		test_cluster_page_wal_product.o test_cluster_page_data_stable.o \
		$(top_srcdir)/src/include/cluster/cluster_pi_write.h \
		test_cluster_pcm_stop_fields.inc \
		test_cluster_pcm_master_receipt.inc \
		test_cluster_pcm_predecessor_consumer.inc \
		test_cluster_pcm_source_owner_layout.inc \
		test_cluster_pcm_source_replay.inc \
		test_cluster_pcm_source_replay_consumer.inc \
		test_cluster_pcm_ready_scheduler.inc \
		test_cluster_pcm_lms_intent_pump.inc \
		test_cluster_pcm_lms_intent_wait.inc \
		$(CLUSTER_VERSION_O) $(RESOURCE_X_PCM_TEST_O) $(CLUSTER_RESOURCE_X_IDENTITY_O) \
		$(CLUSTER_RESOURCE_X_NODE_WIRE_O) $(CLUSTER_UNIT_PORT_LIBS)
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-DGCS_BLOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_gcs_block.c"' \
		-DPCM_LOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_pcm_lock.c"' \
		$< \
		test_cluster_page_wal_product.o test_cluster_page_data_stable.o \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) \
		$(CLUSTER_VERSION_O) $(RESOURCE_X_PCM_TEST_O) $(CLUSTER_RESOURCE_X_IDENTITY_O) \
		$(CLUSTER_RESOURCE_X_NODE_WIRE_O) \
		$(LDFLAGS) $(RESOURCE_X_PCM_TEST_COMMON_LIB) $(filter -lcrypto,$(LIBS)) \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

test_cluster_pcm_stop_cv: $(top_srcdir)/src/backend/storage/lmgr/condition_variable.c
test_cluster_pcm_wait_exit test_cluster_native_resident_request: test_cluster_pcm_wait_foreign_pin.h

# spec-2.36a C1/D5a: the real cluster_pcm_own object is linked against a
# fake shmem region.  The test also reads the production bufmgr source through
# an explicit build-time path so the D5a lock-order contract is paired with
# the shared decision helpers instead of being represented by a fake bufmgr.
# Compile the two actual bufmgr snapshot owners, verbatim, into this fixture.
# Column-zero definitions/closing braces delimit these two dependency-light
# functions.  Counts fail closed if either definition is moved or duplicated.
test_cluster_pcm_snapshot_owner.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^cluster_pcm_own_snapshot_post_state_locked\(/ { print "static inline void"; emit=1; post++ } \
	     /^cluster_pcm_own_snapshot_locked\(/ { print "static inline void"; emit=1; capture++ } \
	     /^cluster_pcm_own_fence_matches_locked\(/ { print "static inline bool"; emit=1; matches++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (post != 1 || capture != 1 || matches != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_pcm_barrier_proof.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^typedef struct ClusterBufmgrBarrierUnwindContext/ { emit=1; context++ } \
	     /^cluster_bufmgr_barrier_prove_empty\(/ { print "static bool"; emit=1; proof++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (context != 1 || proof != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_pcm_transition_owner.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^cluster_pcm_own_bump_failure\(/ { print "static ClusterPcmOwnResult"; emit=1; bump_failure++ } \
	     /^cluster_bufmgr_pcm_own_wake_waiters\(/ { print "void"; emit=1; wake++ } \
	     /^cluster_bufmgr_pcm_own_snapshot\(/ { print "ClusterPcmOwnResult"; emit=1; ordinary_snapshot++ } \
	     /^cluster_bufmgr_pcm_own_n_assertion_candidate_exact\(/ { print "ClusterPcmOwnResult"; emit=1; n_candidate++ } \
	     /^cluster_bufmgr_pcm_own_s_holder_candidate_exact\(/ { print "ClusterPcmOwnResult"; emit=1; s_candidate++ } \
	     /^cluster_bufmgr_pcm_own_n_retained_release_inflight_exact\(/ { print "bool"; emit=1; retained_candidate++ } \
	     /^cluster_bufmgr_pcm_own_n_storage_candidate_exact\(/ { print "ClusterPcmOwnResult"; emit=1; storage_candidate++ } \
	     /^cluster_bufmgr_pcm_own_n_predecessor_observe_exact\(/ { print "ClusterPcmOwnResult"; emit=1; predecessor_observe++ } \
	     /^cluster_pcm_own_bump_locked\(/ { print "static inline ClusterPcmOwnResult"; emit=1; bump++ } \
	     /^cluster_pcm_own_eviction_commit_locked\(/ { print "static ClusterPcmOwnResult"; emit=1; evict++ } \
	     /^cluster_bufmgr_pcm_current_image_locked\(/ { print "static inline bool"; emit=1; shape++ } \
	     /^cluster_bufmgr_gcs_copy_defer_data\(/ { print "static bool"; emit=1; defer_data++ } \
	     /^cluster_bufmgr_copy_block_for_gcs\(/ { print "bool"; emit=1; wal_copy++ } \
	     /^cluster_bufmgr_pcm_direct_init_known_new_locked\(/ { print "static bool"; emit=1; known_new++ } \
	     /^cluster_bufmgr_pcm_own_snapshot_by_tag\(/ { print "ClusterPcmOwnResult"; emit=1; ordinary_lookup++ } \
	     /^cluster_bufmgr_pcm_own_direct_init_snapshot_by_tag_exact\(/ { print "ClusterPcmOwnResult"; emit=1; direct_lookup++ } \
	     /^cluster_bufmgr_pcm_own_direct_init_sidecar_by_tag_exact\(/ { print "static ResourceXBufferActivationResult"; emit=1; sidecar++ } \
	     /^cluster_bufmgr_pcm_own_activate_x_by_tag\(/ { print "ResourceXBufferActivationResult"; emit=1; activate++ } \
	     /^cluster_bufmgr_pcm_own_writer_activation_clear_by_tag_exact\(/ { print "ResourceXBufferActivationResult"; emit=1; clear++ } \
	     /^cluster_bufmgr_pcm_own_copy_source_image_exact\(/ { print "static ClusterPcmOwnResult"; emit=1; copy++ } \
	     /^cluster_bufmgr_pcm_own_held_x_revoke_valid\(/ { print "static bool"; emit=1; held_valid++ } \
	     /^cluster_bufmgr_pcm_own_validate_held_x_revoke\(/ { print "ClusterPcmOwnResult"; emit=1; held_validate++ } \
	     /^cluster_bufmgr_pcm_own_adopt_held_x_revoke\(/ { print "ClusterPcmOwnResult"; emit=1; held_adopt++ } \
	     /^cluster_bufmgr_pcm_own_begin_x_revoke_held_by_tag\(/ { print "ClusterPcmOwnResult"; emit=1; held_begin++ } \
	     /^cluster_bufmgr_pcm_own_try_drain_held_x_revoke\(/ { print "ClusterPcmOwnResult"; emit=1; held_drain++ } \
	     /^cluster_bufmgr_pcm_own_try_drain_held_x_revoke_observed\(/ { print "ClusterPcmOwnResult"; emit=1; held_drain_observed++ } \
	     /^cluster_bufmgr_pcm_own_abort_held_x_revoke\(/ { print "ClusterPcmOwnResult"; emit=1; held_abort++ } \
	     /^cluster_bufmgr_pcm_own_finish_held_x_revoke_retain\(/ { print "ClusterPcmOwnResult"; emit=1; held_finish++ } \
	     /^cluster_bufmgr_pcm_own_abandon_held_x_revoke_after_fail_closed\(/ { print "ClusterPcmOwnResult"; emit=1; held_abandon++ } \
	     /^cluster_bufmgr_revoke_wal_retained_locked\(/ { print "static bool"; emit=1; retained_wal++ } \
	     /^cluster_bufmgr_pcm_own_finish_revoke_drop_unpinned\(/ { print "static ClusterPcmOwnResult"; emit=1; drop++ } \
	     /^cluster_bufmgr_pcm_own_finish_revoke_retain_internal\(/ { print "static ClusterPcmOwnResult"; emit=1; finish_internal++ } \
	     /^cluster_bufmgr_pcm_own_finish_s_holder_revoke\(/ { print "ClusterPcmOwnResult"; emit=1; holder_finish++ } \
	     /^cluster_bufmgr_pcm_own_pi_release_matches\(/ { print "static bool"; emit=1 } \
	     /^cluster_bufmgr_pcm_own_release_pi_carrier_rearm_exact\(/ { print "ClusterPcmOwnResult"; emit=1 } \
	     /^cluster_bufmgr_pcm_own_release_pi_carrier_exact\(/ { print "ClusterPcmOwnResult"; emit=1; pi_handoff++ } \
	     /^cluster_bufmgr_pcm_own_finish_revoke_retain\(/ { print "ClusterPcmOwnResult"; emit=1; finish++ } \
	     /^cluster_bufmgr_pcm_own_delivery_hold_begin_exact\(/ { print "ClusterPcmOwnResult"; emit=1; delivery_begin++ } \
	     /^cluster_bufmgr_pcm_own_begin_x_reservation\(/ { print "ClusterPcmOwnResult"; emit=1; normal_reserve++ } \
	     /^cluster_bufmgr_pcm_own_delivery_begin_x_reservation\(/ { print "ClusterPcmOwnResult"; emit=1; delivery_reserve++ } \
	     /^cluster_bufmgr_pcm_own_delivery_snapshot_exact\(/ { print "ClusterPcmOwnResult"; emit=1; delivery_snapshot++ } \
	     /^cluster_bufmgr_pcm_own_delivery_hold_release_exact\(/ { print "ClusterPcmOwnResult"; emit=1; delivery_release++ } \
	     /^cluster_pcm_own_publish_read_image_exact\(/ { print "ClusterPcmOwnResult"; emit=1; read_publish++ } \
	     /^cluster_pcm_own_clear_read_image_exact\(/ { print "static ClusterPcmOwnResult"; emit=1; read_clear++ } \
	     /^cluster_pcm_own_release_read_image_exact\(/ { print "ClusterPcmOwnResult"; emit=1; read_release++ } \
	     /^cluster_pcm_own_reclaim_read_image_exact\(/ { print "ClusterPcmOwnResult"; emit=1; read_reclaim++ } \
	     /^cluster_bufmgr_pcm_own_reclaim_read_image_for_delivery_exact\(/ { print "ClusterPcmOwnResult"; emit=1; read_delivery++ } \
	     /^cluster_pcm_own_abort_grant_reservation\(/ { print "static ClusterPcmOwnResult"; emit=1; grant_abort++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (retained_wal != 1 || defer_data != 1 || s_candidate != 1 || retained_candidate != 1 || storage_candidate != 1 || predecessor_observe != 1 || read_reclaim != 1 || read_delivery != 1 || held_begin != 1 || held_drain != 1 || held_drain_observed != 1 || held_abort != 1) exit 1 } \
	     END { if (wake != 1 || ordinary_snapshot != 1 || n_candidate != 1 || bump_failure != 1 || bump != 1 || evict != 1 || shape != 1 || wal_copy != 1 || known_new != 1 || ordinary_lookup != 1 || direct_lookup != 1 || sidecar != 1 || activate != 1 || clear != 1 || copy != 1 || held_valid != 1 || held_validate != 1 || held_adopt != 1 || held_finish != 1 || held_abandon != 1 || drop != 1 || finish_internal != 1 || holder_finish != 1 || finish != 1 || pi_handoff != 1 || delivery_begin != 1 || delivery_snapshot != 1 || delivery_release != 1 || normal_reserve != 1 || delivery_reserve != 1 || read_publish != 1 || read_clear != 1 || read_release != 1 || grant_abort != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_pcm_abort_read_image.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^cluster_bufmgr_pcm_read_image_last_pin\(/ { print "static void"; emit=1; retire++ } \
	     /^cluster_bufmgr_failed_read_held_lock\(/ { print "static void"; emit=1; held++ } \
	     /^cluster_bufmgr_failed_read_unpin_lock\(/ { print "static LWLock *"; emit=1; lock++ } \
	     /^cluster_bufmgr_failed_read_unpin_finish\(/ { print "static void"; emit=1; finish++ } \
	     /^UnpinBuffer\(/ { print "static void"; emit=1; unpin++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (unpin != 1 || retire != 1 || held != 1 || lock != 1 || finish != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_pcm_failed_read_eviction.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^InvalidateBufferCommitLocked\(/ { print "static bool"; emit=1; commit++ } \
	     /^InvalidateBufferUnmapLocked\(/ { print "static uint32"; emit=1 } \
	     /^InvalidateBufferCommitTailLocked\(/ { print "static void"; emit=1; tail++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (commit != 1 || tail != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_pcm_target_prepare.inc: $(top_srcdir)/src/backend/cluster/cluster_gcs_block.c Makefile
	awk '/^[[:space:]]gcs_block_pcm_x_resource_x_prepare_target_x\(/ { print "static ResourceXBufferActivationResult"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (found != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

# Extract the real retained-drain refusal and common unwind blocks.
test_cluster_pcm_retained_drain_consumer.inc: $(top_srcdir)/src/backend/cluster/cluster_gcs_block.c Makefile
	awk '/^\tif \(tagless_target_x && target_x_retain && !semantic_retained\)/ { emit=1; found++ } \
	     /^\tif \(tagless_target_x && target_x_drop && !semantic_retained\)/ { emit=0 } \
	     emit { print } END { if (found != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_pcm_pre_retained_cleanup.inc: $(top_srcdir)/src/backend/cluster/cluster_gcs_block.c Makefile
	awk '/^pre_retained_failure:/ { emit=1; found++ } \
	     /^}/ { emit=0 } emit { print } \
	     END { if (found != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_pcm_source_finish_consumer.inc: $(top_srcdir)/src/backend/cluster/cluster_gcs_block.c Makefile
	awk '/^gcs_block_pcm_trace_guard_capture\(/ { print "static void"; emit=1; capture++ } \
	     /^gcs_block_pcm_trace_guard\(/ { print "static void"; emit=1; guard++ } \
	     /^gcs_block_pcm_trace_refusal\(/ { print "static ClusterWaitTraceGuard"; emit=1; refusal++ } \
	     /^gcs_block_resource_x_acquire_s_native_handoff_owned\(/ { print "static ResourceXApplyResult"; emit=1; pi_handoff++ } \
	     /^gcs_block_resource_x_acquire_s_read_finish_owned\(/ { print "static ResourceXApplyResult"; emit=1; read_source++ } \
	     /^gcs_block_resource_x_acquire_s_source_finish_owned\(/ { print "static ResourceXApplyResult"; emit=1; acquire++ } \
	     /^gcs_block_resource_x_source_finish_owned\(/ { print "static ResourceXApplyResult"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (found != 1 || acquire != 1 || read_source != 1 || pi_handoff != 1 || capture != 1 || guard != 1 || refusal != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

# PGRAC: real bounded discard/PI owners, not copies of their decisions.
# Author: SqlRush <sqlrush@gmail.com>
test_cluster_pcm_s_capture_consumer.inc: $(top_srcdir)/src/backend/cluster/cluster_gcs_block.c Makefile
	awk '/^\/\* BEGIN holder source diagnostics \*\//,/^\/\* END holder source diagnostics \*\// { print; next } \
	     /^gcs_block_resource_x_acquire_s_source_capture_(owned|with_plan)\(/ { print "static ResourceXApplyResult"; emit=1; capture++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (capture != 2 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_pcm_s_prepare.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^typedef enum ClusterPcmOwnSSourceHardFailureReason/ { emit=1; types++ } \
	     /^cluster_bufmgr_pcm_own_(prepare_s_source_image_internal|prepare_x_source_image_internal|capture_x_source_locked)\(/ { print "static ClusterPcmOwnResult"; emit=1 } \
	     /^cluster_bufmgr_pcm_own_(begin_s_revoke|prepare_s_source_image|abort_s_revoke|finish_s_source|prepare_x_source_image|finish_x_source)\(/ \
	       { print "ClusterPcmOwnResult"; emit=1; funcs++ } \
	     /^cluster_bufmgr_pcm_own_s_conversion_exact\(/ { print "static bool"; emit=1 } \
	     /^cluster_bufmgr_pcm_own_(prepare_preempted_s_source_image|finish_preempted_s_source|restore_s_conversion)\(/ { print "ClusterPcmOwnResult"; emit=1 } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (types != 1 || funcs != 6 || emit) exit 1 }' $< > $@

test_cluster_pcm_flush_owner.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^FlushBuffer\(/ { print "static void"; emit=1; flush++ } \
	     /^FlushBufferWithAttempt\(/ { print "static void"; emit=1; attempt++ } \
	     /^FlushBufferWithRecovery\(/ { print "static void"; emit=1; recovery++ } \
	     /^StartBufferIO\(/ { print "static bool"; emit=1; start++ } \
	     /^TerminateBufferIO\(/ { print "static void"; emit=1; finish++ } \
	     /^AbortBufferIO\(/ { print "static void"; emit=1; abort_io++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (flush != 1 || attempt != 1 || recovery != 1 || start != 1 || finish != 1 || abort_io != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

# Real local/remote S-cache prepare and ownership transitions.
test_cluster_pcm_downgrade.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^cluster_bufmgr_downgrade_record_pi\(/ { print "static bool"; emit=1; record_pi++ } \
	     /^cluster_bufmgr_downgrade_x_to_s_(remote_)?for_gcs_prepare_image_internal\(/ { print "static ClusterBufmgrGcsDowngradeOutcome"; emit=1; core++ } \
	     /^cluster_bufmgr_(downgrade_x_to_s_(remote_)?for_gcs_prepare_image|first_fill_s_prepare_image)\(/ { print "ClusterBufmgrGcsDowngradeOutcome"; emit=1; prepare++ } \
	     /^cluster_bufmgr_pcm_own_(begin_x_revoke|abort_x_revoke)\(/ { print "ClusterPcmOwnResult"; emit=1; revoke++ } \
	     /^cluster_bufmgr_pcm_own_finish_x_to_s_downgrade\(/ { print "static ClusterPcmOwnResult"; emit=1; finish++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (record_pi != 1 || core != 2 || prepare != 3 || revoke != 2 || finish != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_pcm_eviction_gate.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^cluster_pcm_own_eviction_capture_locked\(/ { print "static inline void"; emit=1; capture++ } \
	     /^cluster_bufmgr_s_eviction_ready_locked\(/ { print "static bool"; emit=1 } \
	     /^(InvalidateBufferCommitLocked|InvalidateVictimBuffer)\(/ { print "static bool"; emit=1; gate++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (gate != 2 || capture != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_pcm_gcs_drop.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^InvalidateBufferTry\(/ { print "static bool"; emit=1; bounded++ } \
	     /^cluster_bufmgr_convert_to_pi_locked\(/ { print "static bool"; emit=1; pi++ } \
	     /^cluster_bufmgr_invalidate_block_for_gcs\(/ { print "ClusterBufmgrGcsDropResult"; emit=1; invalidate++ } \
	     /^cluster_bufmgr_drop_block_for_gcs_no_wire\(/ { print "ClusterBufmgrGcsDropResult"; emit=1; drop++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (bounded != 1 || pi != 1 || invalidate != 1 || drop != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_pcm_source_finish_tick.inc: $(top_srcdir)/src/backend/cluster/cluster_gcs_block.c Makefile
	awk '/^cluster_gcs_block_resource_x_source_finish_tick\(/ { print "ResourceXApplyResult"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (found != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_pcm_eviction_owner.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^cluster_pcm_own_eviction_begin_locked\(/ { print "static ClusterPcmOwnResult"; emit=1; begin++ } \
	     /^cluster_pcm_own_eviction_finish_locked\(/ { print "static ClusterPcmOwnResult"; emit=1; finish++ } \
	     /^cluster_pcm_own_eviction_abort_locked\(/ { print "static ClusterPcmOwnResult"; emit=1; cancel++ } \
	     /^cluster_bufmgr_resource_x_target_evict_locked\(/ { print "static bool"; emit=1; driver++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (begin != 1 || finish != 1 || cancel != 1 || driver != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

# The real clean-leave producer and shared release helper, with the original
# auxiliary-pin admission predicate. Author: SqlRush <sqlrush@gmail.com>
test_cluster_pcm_leave_owner.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^cluster_bufmgr_pcm_aux_pin_admission_locked\(/ { print "static inline bool"; emit=1; admission++ } \
	     /^cluster_bufmgr_shared_leave_release_x\(/ { print "static bool"; emit=1; shared++ } \
	     /^cluster_bufmgr_flush_and_release_x_for_leave\(/ { print "uint32"; emit=1; owner++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (admission != 1 || shared != 1 || owner != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

# The real clock-sweep loop, excluding the freelist and unrelated strategy setup.
test_cluster_pcm_clock_sweep.inc: $(top_srcdir)/src/backend/storage/buffer/freelist.c Makefile
	awk '/Nothing on the freelist, so run the "clock sweep" algorithm/ { emit=1; begin++ } \
	     emit && /^}/ { emit=0; end++ } emit { print } \
	     END { if (begin != 1 || end != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_pcm_preassert_owner.inc: $(top_srcdir)/src/backend/cluster/cluster_gcs_block.c Makefile
	awk '/^typedef enum ResourceXSourceSettlementStage/ { emit=1; stage++ } \
	     /^gcs_block_wait_native_predecessor\(/ { print "static void"; emit=1; wait_native++ } \
	     /^typedef struct ResourceXFirstFailureEvidence/ { emit=1; evidence++ } \
	     /^gcs_block_pcm_x_resource_x_remote_s_own_result\(/ { print "static ResourceXApplyResult"; emit=1; mapping++ } \
	     /^gcs_block_resource_x_pre_mutation_domain\(/ { print "static ResourceXFailureDomain"; emit=1; domain++ } \
	     /^gcs_block_resource_x_target_install_snapshot_result\(/ { print "static ResourceXApplyResult"; emit=1; snapshot++ } \
	     /^gcs_block_resource_x_target_own_observation_result\(/ { print "static ResourceXApplyResult"; emit=1; observation++ } \
	     /^gcs_block_resource_x_target_install_capture_coherent\(/ { print "static ResourceXApplyResult"; emit=1; capture++ } \
	     /^gcs_block_resource_x_aux_creation_reobserve_coherent\(/ { print "static ResourceXApplyResult"; emit=1; creation++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (stage != 1 || wait_native != 1 || evidence != 1 || mapping != 1 || domain != 1 || snapshot != 1 || observation != 1 || capture != 1 || creation != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_pcm_n_predecessor_consumer.inc: $(top_srcdir)/src/backend/cluster/cluster_gcs_block.c Makefile
	awk '/if \(\(own.flags == PCM_OWN_FLAG_REVOKING/ { emit=1; begin++ } \
	     emit && /if \(!target_retained_release_inflight\)/ { emit=0; end++ } \
	     emit { print } \
	     END { if (begin != 1 || end != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_pcm_preassert_consumer.inc: $(top_srcdir)/src/backend/cluster/cluster_gcs_block.c Makefile
	awk '/if \(!target_retained_release_inflight\)/ { emit=1; begin++ } \
	     emit && /} else if \(own.generation == 0\)/ { emit=0; end++ } \
	     emit { print } \
	     END { if (begin != 1 || end != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_pcm_pending_consumer.inc: $(top_srcdir)/src/backend/cluster/cluster_gcs_block.c Makefile
	awk '/if \(own.pcm_state == \(uint8\)PCM_STATE_N$$/ { candidate=$$0; pending=1; next } \
	     pending { if ($$0 ~ /&& own.flags == PCM_OWN_FLAG_GRANT_PENDING\) \{/) { print candidate; emit=1; begin++ } pending=0 } \
	     emit && /if \(own.pcm_state == \(uint8\)PCM_STATE_N\) \{/ { emit=0; end++ } \
	     emit { print } \
	     END { if (begin != 1 || end != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_pcm_delivery_route_owner.inc: $(top_srcdir)/src/backend/cluster/cluster_gcs_block.c Makefile
	awk '/^gcs_block_resource_x_delivery_arm_exact\(/ { print "static ResourceXApplyResult"; emit=1; arm++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (arm != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_pcm_checksum_owner.inc: $(top_srcdir)/src/backend/cluster/cluster_gcs_block.c Makefile
	awk '/^gcs_block_compute_checksum\(/ { print "static uint32"; emit=1; core++ } \
	     /^cluster_gcs_block_compute_checksum\(/ { print "uint32"; emit=1; wrapper++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (core != 1 || wrapper != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

# Compile the actual owner observer and original PI/IO completion bodies.
# Native buffer header, mapping, ResourceOwner and checkpoint IO boundaries
# are explicit fixtures; no second implementation of the stop predicate.
test_cluster_cleanup_trace.inc: $(top_srcdir)/src/backend/access/transam/xact.c Makefile
	awk '/^cluster_xact_trace_cleanup\(/ { print "static void"; emit=1; core++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (core != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_bufmgr_stop_owner.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^cluster_bufmgr_stop_held_lock\(/ { print "static void"; emit=1; held++ } \
	     /^cluster_bufmgr_trace_cleanup\(/ { print "static void"; emit=1; trace++ } \
	     /^cluster_bufmgr_stop_poll\(/ { print "static ClusterNormalStopPollResult"; emit=1; scan++ } \
	     /^cluster_bufmgr_normal_stop_(observed|poll|local_checkpoint_poll|pi_retire)\(/ { print "ClusterNormalStopPollResult"; emit=1; poll++ } \
	     /^cluster_bufmgr_convert_to_pi_locked\(/ { print "static bool"; emit=1; convert++ } \
	     /^cluster_bufmgr_discard_pi_block\(/ { print "bool"; emit=1; discard++ } \
	     /^TerminateBufferIO\(/ { print "static void"; emit=1; io++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (held != 1 || trace != 1 || scan != 1 || poll != 4 || convert != 1 || discard != 1 || io != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_bufmgr_stop: test_cluster_bufmgr_stop.c unit_test.h \
		test_cluster_pcm_snapshot_owner.inc test_cluster_bufmgr_stop_owner.inc test_cluster_cleanup_trace.inc $(CLUSTER_PCM_OWN_O) $(CLUSTER_UNIT_PORT_LIBS)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_PCM_OWN_O) \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

test_cluster_pcm_page_identity.inc: $(top_srcdir)/src/backend/cluster/cluster_page_stable_base.c \
		$(top_srcdir)/src/backend/cluster/cluster_scn.c Makefile
	awk '/^bytes_nonzero\(/ { print "static bool"; emit=1; bytes++ } \
	     /^rf_page_identity_(valid|equal)_v1\(/ { print "bool"; emit=1; identity++ } \
	     /^scn_(time|total)_cmp\(/ { print "int"; emit=1; scn++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (bytes != 1 || identity != 2 || scn != 2 || emit) exit 1 }' $(filter %.c,$^) > $@.tmp
	mv $@.tmp $@

test_cluster_pcm_own: test_cluster_pcm_own.c unit_test.h $(top_srcdir)/src/include/cluster/cluster_pcm_x_bufmgr.h \
		test_cluster_pcm_page_identity.inc \
		test_cluster_pcm_snapshot_owner.inc test_cluster_pcm_transition_owner.inc \
		test_cluster_pcm_abort_read_image.inc \
		test_cluster_pcm_failed_read_eviction.inc \
		test_cluster_pcm_flush_owner.inc \
		test_cluster_pcm_gcs_drop.inc test_cluster_pcm_downgrade.inc test_cluster_pcm_eviction_gate.inc \
		test_cluster_pcm_barrier_proof.inc \
		test_cluster_pcm_eviction_owner.inc test_cluster_pcm_clock_sweep.inc \
		test_cluster_pcm_leave_owner.inc \
		test_cluster_pcm_source_finish_consumer.inc test_cluster_pcm_s_capture_consumer.inc \
		test_cluster_pcm_retained_drain_consumer.inc test_cluster_pcm_pre_retained_cleanup.inc \
		test_cluster_pcm_target_prepare.inc \
		test_cluster_pcm_s_prepare.inc \
		test_cluster_pcm_source_finish_tick.inc \
		test_cluster_pcm_preassert_owner.inc test_cluster_pcm_preassert_consumer.inc \
		test_cluster_pcm_n_predecessor_consumer.inc \
		test_cluster_pcm_pending_consumer.inc \
		test_cluster_pcm_checksum_owner.inc test_cluster_pcm_delivery_route_owner.inc $(CLUSTER_PCM_OWN_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-DBUFMGR_SOURCE_PATH='"$(top_srcdir)/src/backend/storage/buffer/bufmgr.c"' \
		$< $(CLUSTER_PCM_OWN_O) \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# S3-core direct-init proof is a dependency-light, process-local decision
# layer.  The real bufmgr captures/revalidates the snapshots under its header
# spinlock; this test pins the byte-exact operation and rejection matrix.
test_cluster_pcm_direct_init: test_cluster_pcm_direct_init.c unit_test.h \
		$(CLUSTER_PCM_DIRECT_INIT_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-DBUFMGR_SOURCE_PATH='"$(top_srcdir)/src/backend/storage/buffer/bufmgr.c"' \
		-DVM_SOURCE_PATH='"$(top_srcdir)/src/backend/access/heap/visibilitymap.c"' \
		-DFSM_SOURCE_PATH='"$(top_srcdir)/src/backend/storage/freespace/freespace.c"' \
		-DHEAPAM_SOURCE_PATH='"$(top_srcdir)/src/backend/access/heap/heapam.c"' \
		-DHIO_SOURCE_PATH='"$(top_srcdir)/src/backend/access/heap/hio.c"' \
		-DPROBES_SOURCE_PATH='"$(top_srcdir)/src/backend/utils/probes.d"' \
		$< \
		$(CLUSTER_PCM_DIRECT_INIT_O) \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

test_cluster_pcm_aux_handoff.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^typedef struct ClusterBufmgrPcmAuxPinHandoff/ { emit=1; type++ } \
	     /^cluster_bufmgr_pcm_aux_pin_handoff_(begin|finish_exact)\(/ { print "static bool"; emit=1; functions++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (type != 1 || functions != 2) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

# Compile the production owner decision. The preserved RED compiled the old
# own-snapshot guard verbatim; GREEN now executes its extracted owner helper.
test_cluster_pcm_aux_observation.inc: $(top_srcdir)/src/backend/cluster/cluster_gcs_block.c Makefile
	awk '/^gcs_block_resource_x_target_own_observation_result\(/ { print "static ResourceXApplyResult"; emit=1; matches++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (matches != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_pcm_aux_reobserve: test_cluster_pcm_aux_reobserve.c unit_test.h \
		test_cluster_pcm_aux_handoff.inc test_cluster_pcm_aux_observation.inc \
		test_cluster_pcm_aux_reobserve_owner.inc test_cluster_pcm_aux_reobserve_context.inc \
		test_cluster_pcm_aux_prepare.inc test_cluster_heap_vm_lock_entry.inc
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

test_cluster_pcm_aux_reobserve_owner.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^typedef (enum ClusterPcmXWriterLedgerPhase|struct ClusterPcmXWriterLedgerEntry)/ { emit=1; types++ } \
	     /^static ClusterPcmXWriterLedgerEntry cluster_bufmgr_pcm_x_writer_ledger\[/ { print; array++ } \
	     /^cluster_bufmgr_pcm_x_writer_(find|free_entry)\(/ { print "static ClusterPcmXWriterLedgerEntry *"; emit=1; find++ } \
	     /^cluster_bufmgr_pcm_x_writer_clear\(/ { print "static void"; emit=1; clear++ } \
	     /^ClusterBufferAuxiliaryObservationUnowned\(/ { print "bool"; emit=1; unowned++ } \
	     /^ClusterBufferDirectInitObservationUnowned\(/ { print "bool"; emit=1; creation++ } \
	     /^ClusterLockBufferExclusiveAuxiliaryAware\(/ { print "bool"; emit=1; consumer++ } \
	     /^ClusterLockBufferExclusiveAuxiliaryAliasAware\(/ { print "bool"; emit=1; aliases++ } \
	     /^ClusterLockBufferExclusiveBarrierAware\(/ { print "bool"; emit=1; barrier++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (types != 2 || array != 1 || find != 2 || clear != 1 || unowned != 1 || creation != 1 || consumer != 1 || aliases != 1 || barrier != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_heap_vm_lock_entry.inc: $(top_srcdir)/src/backend/access/heap/heapam.c Makefile
	awk '/^cluster_heap_vm_retarget_after_repick\(/ { print "static void"; emit=1; retarget++ } \
	     /^cluster_current_mx_stamp_lock_buffer\(/ { print "static bool"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } END { if (found != 1 || retarget != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_pcm_aux_reobserve_context.inc: $(top_srcdir)/src/backend/cluster/cluster_gcs_block.c Makefile
	awk '/^cluster_gcs_resource_x_target_acquire_reobserve_exact\(/ { print "ResourceXApplyResult"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } END { if (found != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_pcm_aux_prepare.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^cluster_bufmgr_should_pcm_track\(/ { print "static inline bool"; emit=1; tracked++ } \
	     /^cluster_bufmgr_pcm_x_writer_object_sample\(/ { print "static void"; emit=1; sample++ } \
	     /^cluster_bufmgr_pcm_x_writer_prepare_target\(/ { print "static ClusterPcmXWriterLedgerEntry *"; emit=1; prepare++ } \
	     emit { print } /^}/ { emit=0 } END { if (tracked != 1 || sample != 1 || prepare != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_pcm_aux_vm_mutation.inc: $(top_srcdir)/src/backend/access/heap/visibilitymap.c Makefile
	awk '/^#define (MAPSIZE|HEAPBLOCKS_PER_|HEAPBLK_TO_)/ { print; defines++ } \
	     /^visibilitymap_(clear_retry_aware|clear_locked|pin_recent|pin_ok|set_retry_aware)\(/ { print "bool"; emit=1; boolean++ } \
	     /^visibilitymap_pin\(/ { print "void"; emit=1; pin++ } \
	     /^visibilitymap_set_locked\(/ { print "static void"; emit=1; setter++ } \
	     /^visibilitymap_get_status\(/ { print "uint8"; emit=1; status++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (defines != 6 || boolean != 5 || pin != 1 || setter != 1 || status != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_pcm_aux_heap_repin.inc: $(top_srcdir)/src/backend/access/heap/heapam.c Makefile
	awk '/^cluster_heap_lock_with_vm_repin\(/ { print "void"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } END { if (found != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_pcm_aux_fsm_mutation.inc: $(top_srcdir)/src/backend/storage/freespace/freespace.c Makefile
	awk '/^RecordPageWithFreeSpace\(/ { print "void"; emit=1; outer++ } \
	     /^fsm_set_and_search\(/ { print "static int"; emit=1; inner++ } \
	     emit { print } /^}/ { emit=0 } END { if (outer != 1 || inner != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_pcm_aux_mutation_consumer.inc: $(top_srcdir)/src/test/cluster_tap/aux_probe/test_pgrac_aux_consumer.c Makefile
	awk '/^aux_mutation_heap_proof\(/ { print "static Page"; emit=1; proof++ } \
	     /^aux_cycle_internal\(/ { print "static Datum"; emit=1; consumer++ } \
	     emit { print } /^}/ { emit=0 } END { if (proof != 1 || consumer != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_heap_vm_insert.inc: $(top_srcdir)/src/backend/access/heap/heapam.c Makefile
	awk '/^heap_insert\(/ { in_insert=1 } \
	     in_insert && !found && /^\tvm_locked = false;/ { emit=1; found++ } \
	     emit { print } emit && /^\t}/ { emit=0; complete++ } \
	     /^}/ { in_insert=0 } END { if (found != 1 || complete != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_heap_vm_tuple_lock.inc: $(top_srcdir)/src/backend/access/heap/heapam.c Makefile
	awk '/^heap_lock_tuple_internal\(/ { in_lock=1 } \
	     in_lock && !found && /^\tvm_locked = false;/ { emit=1; found++ } \
	     emit { print } emit && /^\t}/ { emit=0; complete++ } \
	     /^}/ { in_lock=0 } END { if (found != 1 || complete != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_heap_vm_update.inc: $(top_srcdir)/src/backend/access/heap/heapam.c Makefile
	awk '/pre-crit VM content locks \(both heap pages\)/ { armed=1 } \
	     armed && !found && /^\tvm_locked = false;/ { emit=1; found++ } \
	     emit { print } emit && /^\t}/ { emit=0; complete++ } \
	     END { if (found != 1 || complete != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_heap_vm_unwind_helpers.inc: $(top_srcdir)/src/backend/access/heap/heapam.c Makefile
	awk '/^cluster_heap_vm_barrier_warm\(/ { print "static void"; emit=1; warm++ } \
	     /^cluster_heap_lock_with_vm_repin\(/ { print "void"; emit=1; repin++ } \
	     emit { print } /^}/ { emit=0 } END { if (warm != 1 || repin != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_heap_vm_delete.inc: $(top_srcdir)/src/backend/access/heap/heapam.c Makefile
	awk '/^heap_delete\(/ { in_delete=1 } \
	     in_delete && !found && /^\tvm_locked = false;/ { emit=1; found++ } \
	     emit { print } emit && /^\t}/ { emit=0; complete++ } \
	     /^}/ { in_delete=0 } END { if (found != 1 || complete != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_heap_vm_pretoast.inc: $(top_srcdir)/src/backend/access/heap/heapam.c Makefile
	awk '/^heap_update\(/ { in_update=1 } \
	     in_update && !found && /^[[:space:]]*vm_locked = false;/ { emit=1; found++ } \
	     emit { print; s=$$0; opens=gsub(/\{/, "", s); s=$$0; closes=gsub(/}/, "", s); \
	            depth+=opens-closes; if(opens) opened=1; \
	            if(opened && depth==0) { emit=0; complete++ } } \
	     /^}/ { in_update=0 } END { if (found != 1 || complete != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_pcm_aux_mutation: test_cluster_pcm_aux_mutation.c test_cluster_heap_maintenance_policy.inc unit_test.h \
		test_cluster_heap_hio_vm.h test_cluster_heap_hio_vm.inc \
		test_cluster_heap_lock_vm_needed.inc \
		test_cluster_heap_hio_allocate.inc \
		test_cluster_heap_vm_insert.inc test_cluster_heap_vm_tuple_lock.inc \
		test_cluster_heap_vm_update.inc test_cluster_heap_vm_unwind_helpers.inc \
		test_cluster_heap_vm_delete.inc test_cluster_heap_vm_pretoast.inc \
		test_cluster_pcm_aux_vm_mutation.inc test_cluster_pcm_aux_heap_repin.inc \
		test_cluster_pcm_aux_fsm_mutation.inc test_cluster_pcm_aux_mutation_consumer.inc \
		test_cluster_pcm_aux_page_space.inc
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# Execute the production heap-pair scope checks; lock acquisition is controlled.
test_cluster_heap_pair_scope.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^typedef struct ClusterHeapPairLocks/ { emit=1; types++ } \
	     /^cluster_heap_pair_held_lock\(/ { print "static void"; emit=1; callbacks++ } \
	     /^ClusterLockBufferHeapPair\(/ { print "bool"; emit=1; apis++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (types != 1 || callbacks != 1 || apis != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_heap_pair_scope: test_cluster_heap_pair_scope.c unit_test.h test_cluster_heap_pair_scope.inc
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# Execute the real heap extension consumer and real page initialization.
# Only allocation/transport, lock, pin and FSM boundaries are controlled.
test_cluster_heap_extend_current.inc: $(top_srcdir)/src/backend/access/heap/hio.c Makefile
	awk '/^cluster_hio_vm_repin_enabled\(/ { print "static bool"; emit=1; mode++ } \
	     /^RelationAddBlocks\(/ { print "static Buffer"; emit=1; consumer++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (mode != 1 || consumer != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_heap_extend_page.inc: $(top_srcdir)/src/backend/storage/page/bufpage.c Makefile
	awk '/^PageInit\(/ { print "void"; emit=1; base++ } \
	     /^PageInitHeapPage\(/ { print "void"; emit=1; heap++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (base != 1 || heap != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_heap_extend_current: test_cluster_heap_extend_current.c unit_test.h \
		test_cluster_heap_extend_current.inc test_cluster_heap_extend_page.inc
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

test_cluster_heap_hio_vm.inc: $(top_srcdir)/src/backend/access/heap/hio.c Makefile
	awk '/^cluster_hio_refresh_buffer_pair\(/ { print "static void"; emit=1; refresh++ } \
	     /^cluster_hio_lock_buffer_pair\(/ { print "static void"; emit=1; pair++ } \
	     /^cluster_hio_vm_repin_enabled\(/ { print "static bool"; emit=1; mode++ } \
	     /^cluster_hio_release_vm_pins\(/ { print "static void"; emit=1; release++ } \
	     /^GetVisibilityMapPins\(/ { print "static bool"; emit=1; pins++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (refresh != 1 || pair != 1 || pins != 1 || mode != 1 || release != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_heap_hio_allocate.inc: $(top_srcdir)/src/backend/access/heap/hio.c Makefile
	awk '/^RelationGetBufferForTuple\(/ { print "Buffer"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (found != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_pcm_aux_page_space.inc: $(top_srcdir)/src/backend/storage/page/bufpage.c Makefile
	awk '/^PageGet(Heap)?FreeSpace\(/ { print "Size"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } END { if (found != 2) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

# Final vm_readbuf format probe, exclusive recheck and WAL initialization.
test_cluster_pcm_aux_vm_init.inc: $(top_srcdir)/src/backend/access/heap/visibilitymap.c Makefile
	awk '/^vm_readbuf\(/ { inside=1 } \
	     inside && /^\t\tif \(vm_page_is_new\(buf\)\)/ { emit=1; starts++ } \
	     emit { print } emit && /^\t\treturn buf;/ { emit=0; ends++ } \
	     /^}/ { inside=0 } END { if (starts != 1 || ends != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_pcm_aux_consumer.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^typedef enum ClusterBufmgrPcmDirectInitArmResult/ { emit=1; arm_enum++ } \
	     /^cluster_pcm_own_report_bump_failure\(/ { print "static void"; emit=1; report++ } \
	     /^cluster_bufmgr_pcm_direct_init_report_failure\(/ { print "static void"; emit=1; report++ } \
	     /^cluster_bufmgr_pcm_arm_direct_init\(/ { print "static ClusterBufmgrPcmDirectInitArmResult"; emit=1; arm++ } \
	     /^cluster_bufmgr_pcm_aux_installed_image_matches\(/ { print "static bool"; emit=1 } \
	     /^cluster_bufmgr_pcm_gate_direct_init\(/ { print "static bool"; emit=1; gate++ } \
	     /^LockBufferForAuxiliaryPageInit\(/ { print "static Buffer"; emit=1; consumer++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (arm_enum != 1 || arm != 1 || gate != 1 || consumer != 1 || report != 2) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_pcm_aux_ledger.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^typedef (enum ClusterPcmXWriterLedgerPhase|struct ClusterPcmXWriterLedgerEntry)/ { emit=1; types++ } \
	     /^static ClusterPcmXWriterLedgerEntry cluster_bufmgr_pcm_x_writer_ledger\[/ { print; array++ } \
	     /^cluster_bufmgr_pcm_x_writer_(find|free_entry)\(/ { print "static ClusterPcmXWriterLedgerEntry *"; emit=1; find++ } \
	     /^cluster_bufmgr_pcm_x_writer_(entry_exact|activate)\(/ { print "static bool"; emit=1; boolean++ } \
	     /^cluster_bufmgr_pcm_x_writer_(clear|object_sample|track_target_direct_init|activate_target_direct_init)\(/ { print "static void"; emit=1; action++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (types != 2 || array != 1 || find != 2 || boolean != 2 || action != 4) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_pcm_writer_prepare.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^cluster_bufmgr_pcm_x_writer_prepare_target\(/ { print "static ClusterPcmXWriterLedgerEntry *"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } END { if (found != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_pcm_aux_pass_decision.inc: $(top_srcdir)/src/backend/cluster/cluster_gcs_block.c Makefile
	awk '/^gcs_block_resource_x_defer_unjoined_pass\(/ { print "static bool"; emit=1; n++ } \
	     emit { print } /^}/ { emit=0 } END { if (n != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
test_cluster_pcm_aux_consumer: test_cluster_pcm_aux_consumer.c unit_test.h test_cluster_pcm_aux_pass_decision.inc \
		test_cluster_pcm_aux_consumer.inc test_cluster_pcm_aux_vm_init.inc test_cluster_pcm_aux_ledger.inc test_cluster_pcm_writer_prepare.inc \
		$(CLUSTER_PCM_DIRECT_INIT_O) $(CLUSTER_RESOURCE_X_IDENTITY_O) $(CLUSTER_PCM_OWN_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_PCM_DIRECT_INIT_O) \
		$(CLUSTER_RESOURCE_X_IDENTITY_O) $(CLUSTER_PCM_OWN_O) \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-8.4 W0: source-path-only static/model RED.  Prospective R4 files are
# passed as strings (not prerequisites), so their absence is observed as
# ABSENT by the test instead of becoming a compile or link failure.
test_cluster_r4_static_model: test_cluster_r4_static_model.c unit_test.h
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-DCR_SERVER_HEADER_PATH='"$(abspath $(top_srcdir))/src/include/cluster/cluster_cr_server.h"' \
		-DCR_SERVER_SOURCE_PATH='"$(abspath $(top_srcdir))/src/backend/cluster/cluster_cr_server.c"' \
		-DCR_SOURCE_PATH='"$(abspath $(top_srcdir))/src/backend/cluster/cluster_cr.c"' \
		-DGCS_HEADER_PATH='"$(abspath $(top_srcdir))/src/include/cluster/cluster_gcs_block.h"' \
		-DGCS_SOURCE_PATH='"$(abspath $(top_srcdir))/src/backend/cluster/cluster_gcs_block.c"' \
		-DPCM_HEADER_PATH='"$(abspath $(top_srcdir))/src/include/cluster/cluster_pcm_lock.h"' \
		-DPCM_SOURCE_PATH='"$(abspath $(top_srcdir))/src/backend/cluster/cluster_pcm_lock.c"' \
		-DBUFMGR_SOURCE_PATH='"$(abspath $(top_srcdir))/src/backend/storage/buffer/bufmgr.c"' \
		-DIC_HEADER_PATH='"$(abspath $(top_srcdir))/src/include/cluster/cluster_ic.h"' \
		-DITL_HEADER_PATH='"$(abspath $(top_srcdir))/src/include/cluster/cluster_itl.h"' \
		-DHEAP_VIS_SOURCE_PATH='"$(abspath $(top_srcdir))/src/backend/access/heap/heapam_visibility.c"' \
		-DHEAPAM_SOURCE_PATH='"$(abspath $(top_srcdir))/src/backend/access/heap/heapam.c"' \
		-DVIS_RESOLVE_SOURCE_PATH='"$(abspath $(top_srcdir))/src/backend/cluster/cluster_visibility_resolve.c"' \
		-DTT_STATUS_HEADER_PATH='"$(abspath $(top_srcdir))/src/include/cluster/cluster_tt_status.h"' \
		-DTT_STATUS_SOURCE_PATH='"$(abspath $(top_srcdir))/src/backend/cluster/cluster_tt_status.c"' \
		-DTT_HINT_HEADER_PATH='"$(abspath $(top_srcdir))/src/include/cluster/cluster_tt_status_hint.h"' \
		-DTT_HINT_SOURCE_PATH='"$(abspath $(top_srcdir))/src/backend/cluster/cluster_tt_status_hint.c"' \
		-DMULTIXACT_HEADER_PATH='"$(abspath $(top_srcdir))/src/include/cluster/cluster_multixact.h"' \
		-DMULTIXACT_SOURCE_PATH='"$(abspath $(top_srcdir))/src/backend/cluster/cluster_multixact.c"' \
		-DTX_RESOLVE_HEADER_PATH='"$(abspath $(top_srcdir))/src/include/cluster/cluster_tx_resolve.h"' \
		-DTX_RESOLVE_SOURCE_PATH='"$(abspath $(top_srcdir))/src/backend/cluster/cluster_tx_resolve.c"' \
		-DSEMANTIC_HEADER_PATH='"$(abspath $(top_srcdir))/src/include/cluster/cluster_semantic_activation.h"' \
		-DSEMANTIC_SOURCE_PATH='"$(abspath $(top_srcdir))/src/backend/cluster/cluster_semantic_activation.c"' \
		-DQVOTEC_SOURCE_PATH='"$(abspath $(top_srcdir))/src/backend/cluster/cluster_qvotec.c"' \
		$< \
		$(top_builddir)/src/common/libpgcommon.a \
		$(top_builddir)/src/port/libpgport.a $(LDFLAGS) -lssl -lcrypto -o $@

# spec-8.4 B1/D1: exact caller-selected locator and dormant normalized
# resolver entry points.  This links the production object directly.
CLUSTER_TX_RESOLVE_O = $(top_builddir)/src/backend/cluster/cluster_tx_resolve.o
CLUSTER_R4_TX_LOCATOR_UBA_O = $(top_builddir)/src/backend/cluster/cluster_uba.o
test_cluster_r4_tx_locator: test_cluster_r4_tx_locator.c unit_test.h \
		$(CLUSTER_TX_RESOLVE_O) $(CLUSTER_R4_TX_LOCATOR_UBA_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_TX_RESOLVE_O) $(CLUSTER_R4_TX_LOCATOR_UBA_O) \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-8.4 B1/D5: compile the real runtime-visibility provider into a
# function-sectioned test object.  Dead stripping keeps this existing R4
# target focused on the exact-origin provider without stubbing unrelated
# legacy runtime-visibility services from the same production source file.
test_cluster_retained_remote.inc: $(top_srcdir)/src/backend/cluster/cluster_runtime_visibility.c Makefile
	awk '/^cluster_runtime_visibility_resolve_terminal_census_retained_remote_exact\(/ { print "static ClusterTxOutcome"; emit=1; found++ } \
	     emit { print } emit && /^}/ { emit=0 } \
	     END { if (found != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_retained_remote: test_cluster_retained_remote.c test_cluster_retained_remote.inc unit_test.h \
		$(top_builddir)/src/backend/cluster/cluster_uba.o
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(top_builddir)/src/backend/cluster/cluster_uba.o \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

CLUSTER_R4_RUNTIME_VIS_TEST_O = test_cluster_r4_runtime_visibility_exact.o
CLUSTER_R4_RUNTIME_VIS_UBA_O = $(top_builddir)/src/backend/cluster/cluster_uba.o
$(CLUSTER_R4_RUNTIME_VIS_TEST_O): $(top_srcdir)/src/backend/cluster/cluster_runtime_visibility.c
	$(CC) $(CFLAGS) $(CPPFLAGS) -DUSE_CLUSTER_UNIT -ffunction-sections -fdata-sections -c $< -o $@

# Execute the exact local current-MX consumer with the real runtime sampler.
test_cluster_current_mx_local_sample.inc: $(top_srcdir)/src/backend/cluster/cluster_multixact_current.c Makefile
	awk '/^current_mx_local_member_sample_exact\(/ { print previous; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } { previous=$$0 } \
	     END { if (found != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_r4_tx_outcome: test_cluster_r4_tx_outcome.c unit_test.h \
		test_cluster_current_mx_local_sample.inc \
		$(CLUSTER_R4_RUNTIME_VIS_TEST_O) $(CLUSTER_R4_RUNTIME_VIS_UBA_O) \
		$(CLUSTER_CR_SERVER_POLICY_O) $(CLUSTER_RUNTIME_VIS_POLICY_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_R4_RUNTIME_VIS_TEST_O) $(CLUSTER_R4_RUNTIME_VIS_UBA_O) \
		$(CLUSTER_CR_SERVER_POLICY_O) $(CLUSTER_RUNTIME_VIS_POLICY_O) \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# Real CR shared predicate plus real stripe derivation, with only the
# process/lock/nextXid boundaries supplied by the fixture.
test_cluster_cr_native_origin: test_cluster_cr_native_origin.c unit_test.h \
		$(top_srcdir)/src/backend/cluster/cluster_cr.c \
		$(top_builddir)/src/backend/cluster/cluster_xid_stripe.o
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections \
		-DCLUSTER_CR_SOURCE_PATH='"$(abspath $(top_srcdir))/src/backend/cluster/cluster_cr.c"' \
		$< $(top_builddir)/src/backend/cluster/cluster_xid_stripe.o \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# Stage 8 R4 D3: compile the real capability store with function sections so
# this focused target executes its shared-lock sampler and existing generation
# fence without pulling unrelated Smart Fusion runtime paths into the fixture.
CLUSTER_R4_SF_DEP_TEST_O = test_cluster_r4_sf_dep_product.o
$(CLUSTER_R4_SF_DEP_TEST_O): $(top_srcdir)/src/backend/cluster/cluster_sf_dep.c \
		$(top_srcdir)/src/include/cluster/cluster_sf_dep.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections -c $< -o $@

test_cluster_sf_dep: test_cluster_sf_dep.c unit_test.h $(top_srcdir)/src/backend/cluster/cluster_sf_dep.c \
		$(top_srcdir)/src/include/cluster/cluster_sf_dep.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections $< \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# Stage 8 R4 D3: exact REQUEST80/FORWARD96 production decoder seam.  The
# USE_CLUSTER_UNIT symbols call the same static branches as the registered
# handlers; function sections keep the fixture independent of legacy GCS code.
CLUSTER_R4_GCS_BLOCK_TEST_O = test_cluster_r4_gcs_block_product.o
$(CLUSTER_R4_GCS_BLOCK_TEST_O): $(top_srcdir)/src/backend/cluster/cluster_gcs_block.c \
		$(top_srcdir)/src/include/cluster/cluster_gcs_block.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -DUSE_CLUSTER_UNIT \
		-DCLUSTER_R4_ROUTE_POLICY_UNIT -ffunction-sections -fdata-sections \
		-c $< -o $@

# Execute the existing read-rearm owners verbatim, not a mirrored test loop.
# Runtime gates/locks are bounded fixture seams; reservation transitions use
# the real cluster_pcm_own object. Fail generation on missing/duplicate owners.
test_cluster_gcs_read_rearm_owner.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^cluster_pcm_own_begin_grant_reservation\(/ { print "static ClusterPcmOwnResult"; emit=1; begin++ } \
	     /^cluster_pcm_own_abort_grant_reservation\(/ { print "static ClusterPcmOwnResult"; emit=1; cancel++ } \
	     /^cluster_pcm_own_read\(/ { print "static inline void"; emit=1; observe++ } \
	     /^cluster_bufmgr_resource_x_wait_retry\(/ { print "static bool"; emit=1; wait_owner++ } \
	     /^cluster_bufmgr_pcm_own_wake_waiters\(/ { print "static void"; emit=1; publisher++ } \
	     /^cluster_bufmgr_wait_native_slot\(/ { print "static ResourceXApplyResult"; emit=1; nativewait++ } \
	     /^cluster_bufmgr_pcm_begin_grant_reservation_wait\(/ { print "static ClusterPcmOwnResult"; emit=1; begin_wait++ } \
	     /^typedef enum ClusterBufmgrPcmRetryRearmResult/ { emit=1; result_type++ } \
	     /^cluster_bufmgr_pcm_retry_denied_rearm\(/ { print "static ClusterBufmgrPcmRetryRearmResult"; emit=1; rearm++ } \
	     /^cluster_bufmgr_pcm_abort_shared_owned\(/ { print "static ClusterPcmOwnResult"; emit=1; abort_owner++ } \
	     /^cluster_bufmgr_pcm_acquire_shared_owned\(/ { print "static bool"; emit=1; shared_owner++ } \
	     /^LockBufHdr\(/ { print "uint32"; emit=1; header_lock++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (publisher != 1 || nativewait != 1 || begin != 1 || cancel != 1 || observe != 1 || wait_owner != 1 || begin_wait != 1 || result_type != 1 || rearm != 1 || abort_owner != 1 || shared_owner != 1 || header_lock != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_current_mx_reply_builder.inc: $(top_srcdir)/src/backend/cluster/cluster_cr_server.c Makefile
	awk '/^cluster_cr_server_current_mx_build_proof_page\(/ { print "static ClusterMxResolveResult"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (found != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_r4_route_policy: test_cluster_r4_route_policy.c unit_test.h \
		test_cluster_current_mx_reply_builder.inc \
		test_cluster_pcm_snapshot_owner.inc test_cluster_gcs_read_rearm_owner.inc \
		$(CLUSTER_VERSION_O) $(CLUSTER_R4_GCS_BLOCK_TEST_O) $(CLUSTER_PCM_OWN_O) \
		$(CLUSTER_RUNTIME_VIS_POLICY_O) $(top_srcdir)/src/backend/cluster/cluster_storage_quorum.c
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections $< \
		$(top_srcdir)/src/backend/cluster/cluster_storage_quorum.c \
		$(CLUSTER_VERSION_O) $(CLUSTER_R4_GCS_BLOCK_TEST_O) $(CLUSTER_PCM_OWN_O) \
		$(CLUSTER_RUNTIME_VIS_POLICY_O) \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

TESTS += test_cluster_g5_gcs
all: test_cluster_g5_gcs

test_cluster_g5_gcs_runtime.o: test_cluster_g5_gcs.c test_cluster_g5_gcs.h test_cluster_r4_route_policy.c \
		test_cluster_current_mx_reply_builder.inc test_cluster_pcm_snapshot_owner.inc test_cluster_gcs_read_rearm_owner.inc
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections -DG5_ROUTE_RUNTIME -c $< -o $@

test_cluster_g5_gcs: test_cluster_g5_gcs.c test_cluster_g5_gcs.h test_cluster_g5_gcs_runtime.o \
		$(top_srcdir)/src/backend/cluster/cluster_gcs_block.c \
		$(CLUSTER_VERSION_O) $(CLUSTER_PCM_OWN_O) $(CLUSTER_RUNTIME_VIS_POLICY_O) \
		$(top_srcdir)/src/backend/cluster/cluster_storage_quorum.c $(CLUSTER_UNIT_PORT_LIBS)
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections -DUSE_CLUSTER_UNIT \
		-DCLUSTER_R4_ROUTE_POLICY_UNIT $< test_cluster_g5_gcs_runtime.o \
		$(top_srcdir)/src/backend/cluster/cluster_storage_quorum.c \
		$(CLUSTER_VERSION_O) $(CLUSTER_PCM_OWN_O) $(CLUSTER_RUNTIME_VIS_POLICY_O) \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# Stage 8 R4 D4-B: compile the real LMS source with function sections so the
# focused test seam executes the incarnation publication used by both DATA
# worker main entries without linking unrelated LMS duties.
CLUSTER_R4_LMS_CONTROLS_TEST_O = test_cluster_r4_lms_controls_product.o

# PGRAC: execute the postmaster-owned PID slot and its fork boundary.
test_cluster_postmaster_lwlock: test_cluster_postmaster_lwlock.c unit_test.h $(top_srcdir)/src/backend/storage/lmgr/lwlock.c
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections \
		-DLWLOCK_SOURCE_PATH='"$(abspath $(top_srcdir))/src/backend/storage/lmgr/lwlock.c"' \
		$< $(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) -o $@

test_cluster_postmaster_lms.inc: $(top_srcdir)/src/backend/postmaster/postmaster.c Makefile
	awk '/^cluster_postmaster_(start_lms|lms_pid)\(/ { print "pid_t"; emit=1; n++ } \
	     emit { print } /^}/ { emit=0 } END { if (n < 1 || n > 2 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_lms_native_probe: test_cluster_lms_native_probe.c unit_test.h test_cluster_postmaster_lms.inc \
        $(top_srcdir)/src/backend/cluster/cluster_lms.c \
        $(top_srcdir)/src/backend/cluster/cluster_ges_dedup.c
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections \
		-DLMS_NATIVE_PROBE_SOURCE_PATH='"$(abspath $(top_srcdir))/src/backend/cluster/cluster_lms.c"' \
		-DGES_DEDUP_SOURCE_PATH='"$(abspath $(top_srcdir))/src/backend/cluster/cluster_ges_dedup.c"' \
		$< $(R4_RUNTIME_VIS_TEST_DEAD_STRIP) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

$(CLUSTER_R4_LMS_CONTROLS_TEST_O): $(top_srcdir)/src/backend/cluster/cluster_lms.c \
		$(top_srcdir)/src/include/cluster/cluster_lms.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -DUSE_CLUSTER_UNIT -ffunction-sections -fdata-sections \
		-c $< -o $@

test_cluster_r4_lms_controls: test_cluster_r4_lms_controls.c unit_test.h \
		$(CLUSTER_R4_LMS_CONTROLS_TEST_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_R4_LMS_CONTROLS_TEST_O) $(R4_RUNTIME_VIS_TEST_DEAD_STRIP) -o $@

# Stage 8 R4 D4-B: execute the real common legacy reservation helper from a
# function-sectioned CR-server object and source-check all four legacy callers.
CLUSTER_R4_SLOT_RESERVATION_TEST_O = test_cluster_r4_slot_reservation_product.o

# Execute the exact inline entry, with constructor/I/O/reply and memory-context
# boundaries supplied by the test. No copied policy or product test branch.
test_cluster_cr_inline_stop.inc: $(top_srcdir)/src/backend/cluster/cluster_cr_server.c Makefile
	awk '/^cluster_gcs_block_forward_serve_inline\(/ { print "void"; emit=1; count++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (count != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_cr_inline_stop: test_cluster_cr_inline_stop.c test_cluster_cr_inline_stop.inc unit_test.h
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

$(CLUSTER_R4_SLOT_RESERVATION_TEST_O): $(top_srcdir)/src/backend/cluster/cluster_cr_server.c \
		$(top_srcdir)/src/include/cluster/cluster_cr_server.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -DUSE_CLUSTER_UNIT -ffunction-sections -fdata-sections \
		-c $< -o $@

CLUSTER_R4_LMS_DATA_PLANE_TEST_O = test_cluster_r4_lms_data_plane_product.o
$(CLUSTER_R4_LMS_DATA_PLANE_TEST_O): $(top_srcdir)/src/backend/cluster/cluster_lms_data_plane.c \
		$(top_srcdir)/src/include/cluster/cluster_lms.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -DUSE_CLUSTER_UNIT -ffunction-sections -fdata-sections \
		-c $< -o $@

CLUSTER_R4_SLOT_RESERVATION_UBA_O = $(top_builddir)/src/backend/cluster/cluster_uba.o
CLUSTER_R4_CONTINUATION_CR_O = test_cluster_r4_continuation_cr_product.o
CLUSTER_R4_CONTINUATION_PAGE_O = test_cluster_r4_continuation_page_product.o
$(CLUSTER_R4_CONTINUATION_PAGE_O): $(top_srcdir)/src/backend/storage/page/bufpage.c
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections -c $< -o $@
$(CLUSTER_R4_CONTINUATION_CR_O): $(top_srcdir)/src/backend/cluster/cluster_cr.c \
		$(top_srcdir)/src/include/cluster/cluster_cr.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections \
		-Dcluster_cr_build_on_holder_step=continuation_real_step \
		-Dcluster_cr_build_on_holder_forget=continuation_real_forget \
		-Dcluster_cr_build_on_holder_pending_locator=continuation_real_pending \
		-Dcluster_cr_r4_extract_resident_record=continuation_real_extract \
		-c $< -o $@

test_cluster_cr_dependency_drain.inc: $(top_srcdir)/src/backend/cluster/cluster_cr_server.c Makefile
	awk '/^cluster_lms_cr_drain\(/ { print "void"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } END { if (found != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_cr_dependency: test_cluster_cr_dependency.c test_cluster_cr_dependency_drain.inc \
		test_cluster_r4_slot_reservation.c unit_test.h \
		$(CLUSTER_R4_SLOT_RESERVATION_TEST_O) $(CLUSTER_R4_LMS_DATA_PLANE_TEST_O) \
		$(CLUSTER_R4_SLOT_RESERVATION_UBA_O) $(CLUSTER_R4_CONTINUATION_CR_O) \
		test_cluster_r4_multi_resolve_product.o $(CLUSTER_CR_APPLY_O) $(CLUSTER_R4_CONTINUATION_PAGE_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-DCR_SERVER_SOURCE_PATH='"$(abspath $(top_srcdir))/src/backend/cluster/cluster_cr_server.c"' \
		$< $(CLUSTER_R4_SLOT_RESERVATION_TEST_O) $(CLUSTER_R4_LMS_DATA_PLANE_TEST_O) \
		$(CLUSTER_R4_SLOT_RESERVATION_UBA_O) $(CLUSTER_R4_CONTINUATION_CR_O) \
		test_cluster_r4_multi_resolve_product.o $(CLUSTER_CR_APPLY_O) $(CLUSTER_R4_CONTINUATION_PAGE_O) \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

test_cluster_r4_slot_reservation: test_cluster_r4_slot_reservation.c unit_test.h \
		$(CLUSTER_R4_SLOT_RESERVATION_TEST_O) $(CLUSTER_R4_LMS_DATA_PLANE_TEST_O) \
		$(CLUSTER_R4_SLOT_RESERVATION_UBA_O) $(CLUSTER_R4_CONTINUATION_CR_O) \
		test_cluster_r4_multi_resolve_product.o $(CLUSTER_CR_APPLY_O) $(CLUSTER_R4_CONTINUATION_PAGE_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-DCR_SERVER_SOURCE_PATH='"$(abspath $(top_srcdir))/src/backend/cluster/cluster_cr_server.c"' \
		$< $(CLUSTER_R4_SLOT_RESERVATION_TEST_O) $(CLUSTER_R4_LMS_DATA_PLANE_TEST_O) \
		$(CLUSTER_R4_SLOT_RESERVATION_UBA_O) $(CLUSTER_R4_CONTINUATION_CR_O) \
		test_cluster_r4_multi_resolve_product.o $(CLUSTER_CR_APPLY_O) $(CLUSTER_R4_CONTINUATION_PAGE_O) \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# Stage 8 R4 D11: exercise the thin observation adapter and the real holder
# result seam.  The fixture supplies only the existing CR-copy/constructor,
# semantic-admission and ClusterCRShared counter boundaries.
CLUSTER_R4_OBSERVE_TEST_O = test_cluster_r4_observe_product.o
$(CLUSTER_R4_OBSERVE_TEST_O): $(top_srcdir)/src/backend/cluster/cluster_r4_observe.c \
		$(top_srcdir)/src/include/cluster/cluster_r4_observe.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections -c $< -o $@

test_cluster_r4_observe: test_cluster_r4_observe.c unit_test.h \
		$(CLUSTER_R4_OBSERVE_TEST_O) $(CLUSTER_R4_SLOT_RESERVATION_TEST_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_R4_OBSERVE_TEST_O) $(CLUSTER_R4_SLOT_RESERVATION_TEST_O) \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) -o $@

# Stage 8 R4 D7: execute the public MultiXact resolver from the real product
# source.  The fixture supplies only the native reader and semantic-admission
# boundaries; function sections discard the unrelated exact-xid resolver.
CLUSTER_R4_MULTI_RESOLVE_TEST_O = test_cluster_r4_multi_resolve_product.o
$(CLUSTER_R4_MULTI_RESOLVE_TEST_O): $(top_srcdir)/src/backend/cluster/cluster_tx_resolve.c \
		$(top_srcdir)/src/include/cluster/cluster_tx_resolve.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections -c $< -o $@

test_cluster_r4_multi_subx_2pc: test_cluster_r4_multi_subx_2pc.c unit_test.h \
		$(CLUSTER_R4_MULTI_RESOLVE_TEST_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_R4_MULTI_RESOLVE_TEST_O) $(R4_RUNTIME_VIS_TEST_DEAD_STRIP) -o $@

# spec-8.4 B1/D2 + D4-B worker-0 builder: transaction-head and exact
# previous-edge identity plus the real cluster_cr.c step API over a stable
# copied page.  Function sections retain only the builder entry/context;
# cluster_cr_apply.o supplies the existing pure candidate collector.
CLUSTER_R4_CR_WALK_TEST_O = test_cluster_r4_cr_walk_product.o
$(CLUSTER_R4_CR_WALK_TEST_O): test_cluster_r4_cr_walk_product.c \
		$(top_srcdir)/src/backend/cluster/cluster_cr.c \
		$(top_srcdir)/src/include/cluster/cluster_cr.h \
		$(top_srcdir)/src/include/cluster/cluster_undo_record.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections -c $< -o $@

test_cluster_r4_cr_walk: test_cluster_r4_cr_walk.c unit_test.h \
		test_cluster_hot_bufpage_product.o \
		$(CLUSTER_VERSION_O) $(CLUSTER_UBA_O) $(CLUSTER_CR_APPLY_O) \
		$(CLUSTER_R4_CR_WALK_TEST_O) $(CLUSTER_R4_MULTI_RESOLVE_TEST_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) $(CLUSTER_UBA_O) $(CLUSTER_CR_APPLY_O) \
		$(CLUSTER_HOT_BUFPAGE_TEST_O) \
		$(CLUSTER_R4_CR_WALK_TEST_O) $(CLUSTER_R4_MULTI_RESOLVE_TEST_O) \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

test_cluster_initdb_relmap: test_cluster_initdb_relmap.c unit_test.h \
		$(top_srcdir)/src/bin/initdb/pgrac_relmap.c $(top_srcdir)/src/bin/initdb/pgrac_relmap.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -DFRONTEND $< $(LDFLAGS) \
		$(top_builddir)/src/common/libpgcommon.a $(top_builddir)/src/port/libpgport.a \
		$(filter-out -lpgcommon -lpgport,$(LIBS)) -o $@

test_cluster_initdb_side: test_cluster_initdb_side.c unit_test.h \
		$(top_srcdir)/src/bin/initdb/pgrac_side.c $(top_srcdir)/src/bin/initdb/pgrac_side.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -DFRONTEND $< $(LDFLAGS) \
		$(top_builddir)/src/common/libpgcommon.a $(top_builddir)/src/port/libpgport.a \
		$(filter-out -lpgcommon -lpgport,$(LIBS)) -o $@

# Original creation I/O boundaries: real files and SHA256; only failing syscalls
# are injected. The whole successful creator is exercised by initdb TAP 004.
test_cluster_initdb_config: test_cluster_initdb_config.c unit_test.h \
		$(top_srcdir)/src/backend/cluster/cluster_initdb_config.c \
		$(top_srcdir)/src/common/file_perm.c cluster_unit_port_stubs.o
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections $< \
		$(top_srcdir)/src/common/file_perm.c \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(LDFLAGS) \
		$(CLUSTER_UNIT_PORT_LIBS) $(filter-out -lpgcommon -lpgport,$(LIBS)) -o $@

test_cluster_initdb_base: test_cluster_initdb_base.c unit_test.h \
		$(top_srcdir)/src/backend/cluster/cluster_initdb_base.c test_cluster_space_producer_product.o \
		$(top_builddir)/src/common/libpgcommon_srv.a cluster_unit_port_stubs.o
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections $< \
		test_cluster_space_producer_product.o $(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(LDFLAGS) \
		$(CLUSTER_UNIT_CRYPTOHASH_O) $(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) $(filter-out -lpgcommon -lpgport,$(LIBS)) -o $@

# Actual native checkpoint decoding, not a synthetic tail observation.
test_cluster_initdb_wal: test_cluster_initdb_wal.c unit_test.h \
		$(top_srcdir)/src/bin/initdb/pgrac_wal.c $(top_srcdir)/src/bin/initdb/pgrac_wal.h \
		$(top_srcdir)/src/backend/access/transam/xlogreader.c
	$(CC) $(CFLAGS) $(CPPFLAGS) -DFRONTEND $< \
		$(top_srcdir)/src/bin/initdb/pgrac_wal.c \
		$(top_srcdir)/src/backend/access/transam/xlogreader.c \
		$(LDFLAGS) $(top_builddir)/src/common/libpgcommon.a \
		$(top_builddir)/src/port/libpgport.a $(filter-out -lpgcommon -lpgport,$(LIBS)) -o $@

# Actual HW startup and file/authority consumer composition.
test_cluster_hw_initdb_sync_tail.inc: $(top_srcdir)/src/bin/initdb/initdb.c Makefile
	@awk '/^main\(/ { fn=1 } fn && /^\tif \(do_sync\)/ { copy=1; starts++ } \
		copy && /^\tif \(authwarning\)/ { done=1; exit } copy { print; n++ } \
		END { if (!done || starts != 1 || n < 10) exit 1 }' $< > $@

test_cluster_hw_initdb: test_cluster_hw_initdb.c test_cluster_hw_initdb_sync_tail.inc unit_test.h \
		$(top_srcdir)/src/bin/initdb/initdb.c $(top_srcdir)/src/common/file_utils.c \
		$(top_srcdir)/src/bin/initdb/pgrac_relmap.c $(top_srcdir)/src/bin/initdb/pgrac_side.c $(top_srcdir)/src/bin/initdb/pgrac_wal.c $(top_srcdir)/src/bin/initdb/pgrac_wal.h \
		$(top_srcdir)/src/backend/access/transam/xlogreader.c
	$(CC) $(CFLAGS) $(CPPFLAGS) -DFRONTEND -I$(libpq_srcdir) -I$(top_srcdir)/src/timezone \
		-ffunction-sections -fdata-sections $< $(R4_RUNTIME_VIS_TEST_DEAD_STRIP) \
		$(top_srcdir)/src/bin/initdb/pgrac_relmap.c $(top_srcdir)/src/bin/initdb/pgrac_side.c $(top_srcdir)/src/bin/initdb/pgrac_wal.c \
		$(top_srcdir)/src/backend/access/transam/xlogreader.c \
		$(LDFLAGS) $(top_builddir)/src/common/libpgcommon.a $(top_builddir)/src/port/libpgport.a \
		$(filter-out -lpgcommon -lpgport,$(LIBS)) -o $@

# PGRAC: the real shared-mode recorded-parameter check and XLogReportParameters, from xlog.c.
test_cluster_shared_parameters.inc: $(top_srcdir)/src/backend/access/transam/xlog.c Makefile
	@awk 'prev ~ /^#ifdef USE_PGRAC_CLUSTER$$/ && /^\/\* Append "name=current/ { print prev; copy=1 } \
		copy { print; n++ } copy && /^XLogReportParameters\(void\)/ { xrp=1 } \
		xrp && /^}/ { done=1; exit } { prev=$$0 } \
		END { if (!done || n < 40) exit 1 }' $< > $@

# PGRAC: where StartupXLOG calls the check relative to its first durable writes.
test_cluster_shared_parameters_order.inc: $(top_srcdir)/src/backend/access/transam/xlog.c Makefile
	@awk '/^StartupXLOG\(void\)/ { fn=1 } \
		fn && /^}/ { exit } \
		function at(name) { if (!(name in line)) line[name] = NR } \
		fn && /ClusterRequireRecordedParameters\(\);/ { at("require") } \
		fn && /ClusterStartupCrashSeal\(\);/ { at("seal") } \
		fn && /ClusterStartupWriterSelect\(\);/ { at("select") } \
		fn && /InitWalRecovery\(/ { at("recovery") } \
		fn && /UpdateFullPageWrites\(\);/ { at("fpw") } \
		fn && /XLogReportParameters\(\);/ { at("report") } \
		END { n = split("require seal select recovery fpw report", k, " "); \
			for (i = 1; i <= n; i++) printf "#define STARTUP_LINE_%s %d\n", toupper(k[i]), line[k[i]] + 0 }' $< > $@

# PGRAC: where PostmasterMain refuses, relative to the root-selected control
# file and the first cluster startup work.
test_cluster_shared_parameters_postmaster.inc: $(top_srcdir)/src/backend/postmaster/postmaster.c Makefile
	@awk '/^PostmasterMain\(/ { fn=1 } \
		fn && /^}/ { exit } \
		function at(name) { if (!(name in line)) line[name] = NR } \
		fn && /LocalProcessControlFile\(false\);/ { at("control") } \
		fn && /ClusterRequireRecordedParameters\(\);/ { at("require") } \
		fn && /process_shared_preload_libraries\(\);/ { at("preload") } \
		fn && /CreateSharedMemoryAndSemaphores\(\);/ { at("shmem") } \
		END { n = split("control require preload shmem", k, " "); \
			for (i = 1; i <= n; i++) printf "#define POSTMASTER_LINE_%s %d\n", toupper(k[i]), line[k[i]] + 0 }' $< > $@

test_cluster_shared_parameters: test_cluster_shared_parameters.c test_cluster_shared_parameters.inc \
		test_cluster_shared_parameters_order.inc test_cluster_shared_parameters_postmaster.inc \
		unit_test.h cluster_unit_port_stubs.o
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_UNIT_PORT_LIBS) $(LDFLAGS) -o $@

# PGRAC: shared ALTER SYSTEM with its policy table, from cluster_shared_config_guc.c.
test_cluster_shared_config_alter.inc: $(top_srcdir)/src/backend/cluster/cluster_shared_config_guc.c Makefile
	@awk '/^#define POLICY_/ { print } /^static const struct \{/ { copy=1 } \
		copy { print; n++ } copy && /^cluster_shared_config_alter_system\(/ { f=1 } \
		f && /^}/ { done=1; exit } \
		END { if (!done || n < 60) exit 1 }' $< > $@

test_cluster_shared_config_alter: test_cluster_shared_config_alter.c test_cluster_shared_config_alter.inc \
		unit_test.h cluster_unit_port_stubs.o
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_UNIT_PORT_LIBS) $(LDFLAGS) -o $@

# PGRAC: the real CheckpointWriteDelay and its PI tick helper, from checkpointer.c.
test_cluster_checkpoint_pi_tick.inc: $(top_srcdir)/src/backend/postmaster/checkpointer.c Makefile
	@awk '/^#define WRITES_PER_ABSORB/ { print } \
		/^#define CLUSTER_CHECKPOINT_PI_TICK_MS/ { print; tick_ms++ } \
		/^ClusterCheckpointWritePiTick\(/ { print "static void"; emit=1; helper++ } \
		/^CheckpointWriteDelay\(/ { print "void"; emit=1; delay++ } \
		emit { print } emit && /^}/ { emit=0 } \
		END { if (helper != 1 || delay != 1 || tick_ms != 1) exit 1 }' $< > $@

# PGRAC: where CheckPointGuts releases the PI batch relative to the write and sync phases.
test_cluster_checkpoint_pi_order.inc: $(top_srcdir)/src/backend/access/transam/xlog.c Makefile
	@awk '/^CheckPointGuts\(/ { fn=1 } \
		fn && /^}/ { exit } \
		function at(name) { if (!(name in line)) line[name] = NR } \
		fn && /CheckPointBuffers\(flags\);/ { at("buffers") } \
		fn && /cluster_pi_writeback_checkpointer_release_v1\(\);/ { at("release") } \
		fn && /cluster_undo_buf_flush_all\(/ { at("undo") } \
		fn && /ProcessSyncRequests\(\);/ { at("sync") } \
		END { n = split("buffers release undo sync", k, " "); \
			for (i = 1; i <= n; i++) printf "#define GUTS_LINE_%s %d\n", toupper(k[i]), line[k[i]] + 0 }' $< > $@

test_cluster_checkpoint_pi_tick: test_cluster_checkpoint_pi_tick.c test_cluster_checkpoint_pi_tick.inc \
		test_cluster_checkpoint_pi_order.inc unit_test.h cluster_unit_port_stubs.o
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_UNIT_PORT_LIBS) $(LDFLAGS) -o $@

test_cluster_hw_init_tail.inc: $(top_srcdir)/src/backend/access/transam/xlogrecovery.c Makefile
	@awk '/^InitWalRecovery\(/ { fn=1 } \
		fn && /^\tabortedRecPtr = InvalidXLogRecPtr;/ { copy=1 } \
		copy && /^}/ { done=1; exit } copy { print; n++ } \
		END { if (!done || n < 5) exit 1 }' $< > $@

test_cluster_hw_complete_tail.inc: $(top_srcdir)/src/backend/access/transam/xlog.c Makefile
	@awk '/^\tif \(!cluster_cf_owner_eor_close\(\)\)/ { copy=1; starts++ } \
		copy && /^#endif/ { done=1; exit } copy { print; n++ } \
		END { if (!done || starts != 1 || n < 4) exit 1 }' $< > $@

test_cluster_hw_checkpoint_call.inc: $(top_srcdir)/src/backend/access/transam/xlog.c Makefile
	@awk '/^\tif \(cluster_hw_(authority_active|metadata_configured)\(\)/ { copy=1; starts++ } \
		copy { print; n++ } copy && /cluster_hw_snapshot_checkpoint_write\(checkPoint.redo\);/ { done=1; exit } \
		END { if (!done || starts != 1 || n < 2) exit 1 }' $< > $@

test_cluster_hw_cold: test_cluster_hw_cold.c test_cluster_allocation_stop.c unit_test.h \
		test_cluster_hw_init_tail.inc test_cluster_hw_complete_tail.inc test_cluster_hw_checkpoint_call.inc \
		$(top_srcdir)/src/backend/cluster/cluster_hw.c \
		$(top_srcdir)/src/backend/cluster/cluster_hw_ic.c \
		$(top_srcdir)/src/backend/cluster/cluster_hw_shmem.c \
		$(top_srcdir)/src/include/cluster/cluster_hw_snapshot.h $(CLUSTER_HW_SNAPSHOT_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections $< \
		$(CLUSTER_HW_SNAPSHOT_O) $(R4_RUNTIME_VIS_TEST_DEAD_STRIP) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# Actual OID/SQ/HW original allocation owners.
test_cluster_allocation_stop: test_cluster_allocation_stop.c unit_test.h \
		$(top_srcdir)/src/backend/cluster/cluster_hw.c \
		$(top_srcdir)/src/backend/cluster/cluster_hw_ic.c \
		$(top_srcdir)/src/backend/cluster/cluster_oid_lease_shmem.c \
		$(top_srcdir)/src/backend/cluster/cluster_oid_lease.c \
		$(top_srcdir)/src/backend/cluster/cluster_sequence_shmem.c \
		$(top_srcdir)/src/backend/cluster/cluster_sequence.c \
		$(top_srcdir)/src/backend/cluster/cluster_hw_shmem.c
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections $< \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

test_cluster_ic_stop: test_cluster_ic_stop.c unit_test.h \
		$(top_srcdir)/src/backend/cluster/cluster_ic_mux.c
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections $< \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

test_cluster_rdma_stop.inc: $(top_srcdir)/src/backend/cluster/cluster_ic_rdma.c Makefile
	awk '/^#define CLUSTER_IC_RDMA_MAX_SGE / { print } \
	     /^struct ClusterICQp \{/ || /^typedef struct ClusterICRdmaInboundFrame \{/ || /^typedef struct ClusterICRdmaPeer \{/ { emit=1 } \
	     /^static const ClusterICRdmaProvider \*RdmaProvider =/ || /^static ClusterICRdmaInboundFrame \*RdmaInbound/ || /^static bool RdmaCtxOpen =/ || /^static ClusterICRdmaPeer RdmaPeers\[/ { print } \
	     /^rdma_valid_peer_id\(/ || /^rdma_inbound_read\(/ || /^rdma_peer_add_pending_release\(/ || /^rdma_peer_add_block_reply_pending_release\(/ { print "static bool"; emit=1 } \
	     /^rdma_inbound_enqueue\(/ || /^rdma_process_recv_completion\(/ || /^rdma_dispatch_pending_frames\(/ || /^rdma_inbound_drop_peer\(/ || /^rdma_peer_release_pending_send\(/ || /^rdma_peer_release_block_reply_pending_send\(/ || /^rdma_peer_release_block_scratch\(/ { print "static void"; emit=1 } \
	     /^cluster_ic_rdma_normal_stop_poll\(/ { print "ClusterNormalStopPollResult"; emit=1; count++ } \
	     emit { print } /^}/ { emit=0 } END { if (count != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_rdma_stop: test_cluster_rdma_stop.c test_cluster_rdma_stop.inc unit_test.h
	$(CC) $(CFLAGS) $(CPPFLAGS) $< -o $@

test_cluster_rdma_stop_disabled: test_cluster_rdma_stop.c test_cluster_rdma_stop.inc unit_test.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -DPGRAC_TEST_RDMA_DISABLED $< -o $@

test_cluster_ko_postcommit.inc: $(top_srcdir)/src/backend/access/transam/xact.c Makefile
	awk '/^CommitTransaction\(/ { inside=1 } \
	     inside && /^\tProcArrayEndTransaction\(MyProc, latestXid\);/ { emit=1; found++; next } \
	     emit && /^\tAtCommit_Notify\(\);/ { emit=0; inside=0; done++ } \
	     emit { print } /^}/ { inside=0 } END { if (found != 1 || done != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_ko_drop_buffers.inc: $(top_srcdir)/src/backend/storage/smgr/smgr.c Makefile
	awk '/^smgrdounlinkall\(/ { inside=1 } \
	     inside && /DropRelationsAllBuffers\(rels, nrels\);/ { emit=1; found++ } \
	     emit { print } emit && /^#endif/ { emit=0; inside=0; done++ } \
	     END { if (found != 1 || done != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_ko_unlink.inc: $(top_srcdir)/src/backend/storage/smgr/smgr.c Makefile
	awk '/^smgrdounlinkall\(/ { print "static void"; emit=1; n++ } \
	     emit { print } emit && /^}/ { emit=0 } END { if (n != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_ko_checkpointer.inc: $(top_srcdir)/src/backend/postmaster/checkpointer.c Makefile
	awk '/^\t\tpi_pending = cluster_ko_shared_native_poll_v2\(\);/ { emit=1; found++ } \
	     emit { print } \
	     emit && /cluster_pi_writeback_checkpointer_tick_v1\(\) \|\| pi_pending;/ { emit=0; done++ } \
	     END { if (found != 1 || done != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_ko_writeback_codec.o: $(top_srcdir)/src/backend/cluster/cluster_pi_writeback.c \
		$(top_srcdir)/src/backend/cluster/cluster_pi_data_wire.h \
		$(top_srcdir)/src/include/cluster/cluster_pi_writeback.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections -c $< -o $@

test_cluster_ko_stop test_cluster_ko_wait_trace test_cluster_ko_extend_range test_cluster_ko_extend_recovery test_cluster_ko_cancel test_cluster_ko_ready_owner test_cluster_ko_drop_io test_cluster_ko_source_io test_cluster_ko_sync_io test_cluster_ko_writeback_io test_cluster_ko_origin_marker test_cluster_ko_native_route test_cluster_ko_origin_checkpoint test_cluster_ko_registration test_cluster_ko_runtime_wire: %: %.c test_cluster_ko_stop.c test_cluster_ko_space.inc test_cluster_ko_abandon.h test_cluster_ko_postcommit.inc test_cluster_ko_drop_buffers.inc test_cluster_ko_unlink.inc test_cluster_ko_checkpointer.inc unit_test.h $(CLUSTER_HW_LEASE_O) $(CLUSTER_KO_O) \
		test_cluster_ko_writeback_codec.o test_cluster_page_data_stable.o $(CLUSTER_WAL_CLAIM_O) \
		$(top_srcdir)/src/backend/cluster/cluster_ko_lock.c \
		$(top_srcdir)/src/include/cluster/cluster_ko.h $(CLUSTER_UNIT_PORT_LIBS)
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections $< $(CLUSTER_HW_LEASE_O) $(CLUSTER_KO_O) \
		test_cluster_ko_writeback_codec.o test_cluster_page_data_stable.o $(CLUSTER_WAL_CLAIM_O) $(filter $(CLUSTER_PCM_OWN_O),$^) \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(LDFLAGS) \
		$(top_builddir)/src/common/libpgcommon.a $(filter -lcrypto,$(LIBS)) \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

TESTS += test_cluster_ko_native_route test_cluster_ko_origin_checkpoint test_cluster_ko_registration test_cluster_ko_runtime_wire
all: test_cluster_ko_native_route test_cluster_ko_origin_checkpoint test_cluster_ko_registration test_cluster_ko_runtime_wire

test_cluster_ko_native_capability.inc: $(top_srcdir)/src/backend/cluster/cluster_ic.c Makefile
	awk '/^cluster_ic_local_capability_word\(/ { print "uint32"; emit=1; n++ } \
	     emit { print } emit && /^}/ { emit=0 } END { if (n != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_ko_stop test_cluster_ko_wait_trace test_cluster_ko_extend_range test_cluster_ko_extend_recovery test_cluster_ko_cancel test_cluster_ko_ready_owner test_cluster_ko_drop_io test_cluster_ko_source_io test_cluster_ko_sync_io test_cluster_ko_writeback_io test_cluster_ko_origin_marker test_cluster_ko_native_route test_cluster_ko_origin_checkpoint test_cluster_ko_registration test_cluster_ko_runtime_wire test_cluster_drop_work test_cluster_drop_z test_cluster_drop_z_wb test_cluster_drop_z_full: test_cluster_ko_native_capability.inc

# Actual original KO owner and storage consumer; syscall faults use real files.
test_cluster_drop_work test_cluster_drop_z test_cluster_drop_z_wb test_cluster_drop_z_full: %: %.c test_cluster_drop_work.c test_cluster_ko_space.inc test_cluster_ko_abandon.h test_cluster_ko_stop.c test_cluster_ko_postcommit.inc test_cluster_ko_drop_buffers.inc test_cluster_ko_unlink.inc test_cluster_ko_checkpointer.inc unit_test.h \
		$(CLUSTER_HW_LEASE_O) $(CLUSTER_KO_O) test_cluster_ko_writeback_codec.o test_cluster_page_data_stable.o $(CLUSTER_WAL_CLAIM_O) \
		$(top_srcdir)/src/backend/cluster/cluster_ko_lock.c \
		$(top_srcdir)/src/backend/cluster/storage/cluster_smgr.c \
		$(top_srcdir)/src/backend/cluster/storage/cluster_shared_fs_sharedfs.c \
		$(CLUSTER_UNIT_CRYPTOHASH_O) $(top_builddir)/src/common/libpgcommon_srv.a
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections $< $(CLUSTER_HW_LEASE_O) $(CLUSTER_KO_O) \
		test_cluster_ko_writeback_codec.o test_cluster_page_data_stable.o $(CLUSTER_WAL_CLAIM_O) $(DROP_CHAIN_EXTRA_OBJS) \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(LDFLAGS) \
		$(CLUSTER_UNIT_CRYPTOHASH_O) $(top_builddir)/src/common/libpgcommon_srv.a $(filter -lcrypto,$(LIBS)) \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

TESTS += test_cluster_drop_z test_cluster_drop_z_wb test_cluster_drop_z_full
all: test_cluster_drop_z test_cluster_drop_z_wb test_cluster_drop_z_full
test_cluster_drop_z_wb: test_cluster_drop_z.c

test_cluster_storage_quorum: test_cluster_storage_quorum.c unit_test.h \
		$(top_srcdir)/src/backend/cluster/cluster_storage_quorum.c
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_UNIT_PORT_LIBS) $(LDFLAGS) -o $@

test_cluster_storage_corosync: test_cluster_storage_corosync.c unit_test.h \
		$(top_srcdir)/src/backend/cluster/cluster_storage_quorum_corosync.c \
		$(top_srcdir)/src/backend/cluster/cluster_storage_quorum.c
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_UNIT_PORT_LIBS) $(LDFLAGS) $(filter -ldl,$(LIBS)) -o $@

test_cluster_catalog_inval: test_cluster_catalog_inval.c unit_test.h \
		$(top_srcdir)/src/backend/utils/cache/inval.c
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections $< \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) -o $@

test_cluster_sinval_stop: test_cluster_sinval_stop.c unit_test.h \
		$(top_srcdir)/src/backend/cluster/cluster_sinval.c
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections $< \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

test_cluster_gcs_stop_invalidate.inc: $(top_srcdir)/src/backend/cluster/cluster_gcs_block.c Makefile
	awk '/^cluster_gcs_handle_block_invalidate_envelope\(/ { print "static void"; emit=1; handlers++ } \
	     /^cluster_gcs_block_invalidate_park_tick\(/ { print "void"; emit=1; ticks++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (handlers != 1 || ticks != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

# Execute the original unsolicited ACK entry prefix, including checksum,
# transport identity, shard and epoch checks. Solicited broadcast handling
# beyond the PI returns is a separate fixture, not reimplemented here.
test_cluster_gcs_stop_pi_ack.inc: $(top_srcdir)/src/backend/cluster/cluster_gcs_block.c Makefile
	awk '/^cluster_gcs_handle_block_invalidate_ack_envelope\(/ { print "static void"; emit=1; entry++ } \
	     emit && /if \(ack->ack_status == GCS_BLOCK_INVALIDATE_ACK_STATUS_RETRYABLE_BUSY\)/ { print "}"; emit=0; end++ } \
	     emit { print } END { if (entry != 1 || end != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_gcs_stop: test_cluster_gcs_stop.c test_cluster_gcs_stop_invalidate.inc \
		test_cluster_gcs_stop_pi_ack.inc unit_test.h \
		$(top_srcdir)/src/backend/cluster/cluster_gcs_block.c
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections $< \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# Actual chunk ownership through final dispatch, with the real envelope codec.
test_cluster_ic_chunk_stop: test_cluster_ic_chunk_stop.c unit_test.h \
		$(top_srcdir)/src/backend/cluster/cluster_ic_chunk.c \
		$(top_srcdir)/src/backend/cluster/cluster_ic_envelope.c
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections $< \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# GCS-race round-4c tier1-partial-IO: test_cluster_ic_tier1_partial links
# cluster_ic_tier1.o standalone and drives the PRODUCTION outbound-tail
# queue/drain state machine over a real localhost TCP pair (initial-EAGAIN
# full-frame queue, resume-cursor-vs-capacity regression, close_peer tail
# reset, dead-peer drain fail-closed).  GCS serve-stall round-5 extends it
# with the multi-frame backpressure legs (per-peer outbound FIFO: second
# frame survives a pending tail, submission order preserved, cross-peer
# isolation).
test_cluster_ic_tier1_partial: test_cluster_ic_tier1_partial.c unit_test.h \
		$(top_srcdir)/src/include/cluster/cluster_ic_tier1.h \
		$(CLUSTER_VERSION_O) $(top_srcdir)/src/backend/cluster/cluster_ic_tier1.c
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# PGRAC: actual control retirement across the real TCP tail/FIFO and reconnect.
# Author: SqlRush <sqlrush@gmail.com>
test_cluster_control_transport: test_cluster_control_transport.c test_cluster_ic_tier1_partial.c unit_test.h \
		$(top_srcdir)/src/include/cluster/cluster_ic_tier1.h \
		$(CLUSTER_VERSION_O) $(CLUSTER_CONTROL_REQUEST_O) $(CLUSTER_CONTROL_RETIRE_O) \
		$(top_srcdir)/src/backend/cluster/cluster_ic_tier1.c \
		$(top_srcdir)/src/backend/cluster/cluster_grd_outbound.c \
		$(top_srcdir)/src/backend/cluster/cluster_grd_work_queue.c
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) $(CLUSTER_CONTROL_REQUEST_O) $(CLUSTER_CONTROL_RETIRE_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) -o $@

# GCS serve-stall round-5: test_cluster_lms_outbound links
# cluster_lms_outbound.o standalone and pins the drain's four-state send
# ownership contract with a scripted cluster_ic_send_envelope mock
# (admitted frame never resubmitted, refused frame retained in per-peer
# order, blocked peer never head-of-line blocks the batch).
CLUSTER_LMS_OUTBOUND_O = $(top_builddir)/src/backend/cluster/cluster_lms_outbound.o
cluster_lms_outbound_test.o: $(top_srcdir)/src/backend/cluster/cluster_lms_outbound.c
	$(CC) $(CFLAGS) $(CPPFLAGS) -DCLUSTER_LMS_OUTBOUND_UNIT_TEST -c $< -o $@

# Run the real refusal producers and decoder against the real outbound ring.
# Fail extraction if an owner disappears or is duplicated; do not mirror its
# implementation in a fixture or stub the enqueue that joins these components.
test_cluster_r4_refusal_handoff.inc: $(top_srcdir)/src/backend/cluster/cluster_gcs_block.c Makefile
	awk '/^typedef enum ClusterGcsBlockReplyDomain/ { emit=1; domain++ } \
	     /^typedef struct GcsBlockR4ReplyExpectation/ { emit=1; expectation++ } \
	     /^gcs_block_compute_checksum\(/ { print "static uint32"; emit=1; checksum++ } \
	     /^#define R4_CR_REQUIRED_HELLO_CAPS/ { cap=1; caps++ } \
	     cap { print; if ($$0 !~ /\\$$/) cap=0; next } \
	     /^gcs_block_r4_refusal_status_for_build\(/ { print "static bool"; emit=1; status++ } \
	     /^gcs_block_decode_r4_reply_payload\(/ { print "static bool"; emit=1; decode++ } \
	     /^gcs_block_r4_publish_refusal\(/ { print "static bool"; emit=1; master++ } \
	     /^gcs_block_r4_publish_holder_refusal\(/ { print "static bool"; emit=1; holder++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (domain != 1 || expectation != 1 || checksum != 1 || caps != 1 || status != 1 || decode != 1 || master != 1 || holder != 1 || emit || cap) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_lms_outbound: test_cluster_lms_outbound.c unit_test.h \
		test_cluster_r4_refusal_handoff.inc $(CLUSTER_VERSION_O) cluster_lms_outbound_test.o
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) cluster_lms_outbound_test.o \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-2.31 D9 v0.5: test_cluster_bufmgr_pcm_hook verifies the bufmgr
# legacy hook order in isolation using a fake LockBuffer wrapper. Compile
# the real PCM source with sections: this local, tag-only fixture needs its
# acquire/release closure, not unrelated BufferDesc delivery/recovery APIs.
test_cluster_bufmgr_pcm_product.o: $(top_srcdir)/src/backend/cluster/cluster_pcm_lock.c \
		$(top_srcdir)/src/include/cluster/cluster_pcm_lock.h \
		$(top_srcdir)/src/include/cluster/cluster_pi_write.h Makefile
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections -c $< -o $@

# Keep the actual comparison without a generated .c source in the worktree.
test_cluster_bufmgr_pcm_identity.inc: $(top_srcdir)/src/backend/cluster/cluster_page_stable_base.c Makefile
	awk '/^rf_page_identity_equal_v1\(/ { print "bool"; emit=1; n++ } \
	     emit { print } emit && /^}/ { emit=0; done++ } \
	     END { if (n != 1 || done != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_bufmgr_pcm_hook: test_cluster_bufmgr_pcm_hook.c unit_test.h \
		test_cluster_bufmgr_pcm_identity.inc test_cluster_pcm_source_owner_layout.inc \
		test_cluster_pcm_stop_fields.inc test_cluster_bufmgr_pcm_product.o \
		$(CLUSTER_VERSION_O) $(CLUSTER_LMS_SHARD_O) $(CLUSTER_RESOURCE_X_IDENTITY_O) \
		$(CLUSTER_RESOURCE_X_NODE_WIRE_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections $< \
		$(CLUSTER_VERSION_O) test_cluster_bufmgr_pcm_product.o $(CLUSTER_LMS_SHARD_O) \
		$(CLUSTER_RESOURCE_X_IDENTITY_O) $(CLUSTER_RESOURCE_X_NODE_WIRE_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) $(CLUSTER_UNDO_TEST_GC_SECTIONS) -o $@

# spec-2.32 D9: test_cluster_gcs_dispatch verifies GCS request protocol
# skeleton invariants (msg_type enum 12/13, payload ABI lock, dispatch
# handler symbols, observability accessors).  Link-surface coverage only;
# behavioral coverage in cluster_tap t/110_gcs_loopback.pl.
test_cluster_gcs_dispatch: test_cluster_gcs_dispatch.c unit_test.h \
		test_cluster_gcs_shared_registration.inc test_cluster_wait_graph_route.inc \
		$(top_srcdir)/src/include/cluster/cluster_conf.h $(CLUSTER_VERSION_O) $(CLUSTER_GCS_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) $(CLUSTER_GCS_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# Compile the diagnostic route cut verbatim; native GCS remains separately
# linked so healthy sparse routing can be compared without a copied router.
test_cluster_wait_graph_route.inc: $(top_srcdir)/src/test/modules/test_pgrac_shared_config/test_pgrac_wait_graph.c Makefile
	awk '/^typedef struct WaitGraphRoute / { emit=1; types++ } \
	     /^wait_graph_route_snapshot\(/ { print "static void"; emit=1; bodies++ } \
	     emit { print } emit && (/^} WaitGraphRoute;/ || /^}/) { emit=0 } \
	     END { if (types != 1 || bodies != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

# PGRAC: compile the actual post-image registration consumer, not a copy
# of its result policy. The surrounding loop and already-verified image
# are fixture inputs; the linked control protocol owns its real wait slot.
test_cluster_gcs_shared_registration.inc: $(top_srcdir)/src/backend/cluster/cluster_gcs_block.c Makefile
	awk '/if \(final_forwarding_master == GCS_BLOCK_REPLY_NO_FORWARDING_MASTER\)/ { emit=1; begin++ } \
	     emit && /^[[:space:]]*granted = true;/ { emit=0; end++ } \
	     emit { print } \
	     END { if (begin != 1 || end != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

# Compile the actual terminal ingress verbatim. Dependencies are explicit
# fixture doubles; the master/source decision and call sequence are product C.
test_cluster_resource_x_terminal_owner.inc: $(top_srcdir)/src/backend/cluster/cluster_gcs_block.c Makefile
	awk '/^\/\* BEGIN holder source diagnostics \*\//,/^\/\* END holder source diagnostics \*\// { print; next } \
	     /^\/\* BEGIN resource-x data retain helpers \*\//,/^\/\* END resource-x data retain helpers \*\// { print; next } \
	     /^\/\* Begin ordinary acquire STALE observation/ { observation=1 } \
	     observation { print } /^\/\* End ordinary acquire STALE observation/ { observation=0 } \
	     /^gcs_block_pcm_service_admission\(/ { print "static void"; emit=1; service_admission++ } \
	     /^gcs_block_resource_x_requester_terminal_try\(/ { print "static ResourceXApplyResult"; emit=1; owner++ } \
	     /^gcs_block_resource_x_target_peer_(capture|result)_exact\(/ { \
	       sig=$$0; last=$$0; while (last !~ /[;{}]$$/ && (getline nxt) > 0) { sig = sig "\n" nxt; last = nxt } \
	       if (last !~ /;$$/) { print "static ResourceXApplyResult"; print sig; emit=1 }; next } \
	     /^gcs_block_resource_x_peer_(mismatch_exact|capability_conflict)\(/ { print "static ResourceXApplyResult"; emit=1 } \
	     /^gcs_block_resource_x_target_peer_matches_exact\(/ { \
	       sig=$$0; last=$$0; while (last !~ /[;{}]$$/ && (getline nxt) > 0) { sig = sig "\n" nxt; last = nxt } \
	       if (last !~ /;$$/) { print "static bool"; print sig; emit=1; peer++ }; next } \
	     /^gcs_block_resource_x_delivery_finish_exact\(/ { print "static ResourceXApplyResult"; emit=1; finish++ } \
	     /^gcs_block_resource_x_delivery_run_exact\(/ { print "static ResourceXApplyResult"; emit=1; run++ } \
	     /^cluster_gcs_block_resource_x_delivery_tick\(/ { print "ResourceXApplyResult"; emit=1; tick++ } \
	     /^gcs_block_resource_x_cleanup_frame_exact\(/ { print "static ResourceXApplyResult"; emit=1; cleanup++ } \
	     /^gcs_block_resource_x_kind9_ingress\(/ { print "static void"; emit=1; admission++ } \
	     /^gcs_block_resource_x_type17_ingress\(/ { print "static ResourceXApplyResult"; emit=1; type17++ } \
	     /^cluster_gcs_block_resource_x_source_(drain|finish)_tick\(/ { print "ResourceXApplyResult"; emit=1; service_tick++ } \
	     /^gcs_block_resource_x_bootstrap_admitted\(/ { print "static ResourceXApplyResult"; emit=1; resume++ } \
	     /^gcs_block_resource_x_bootstrapped_assert_ingress\(/ { print "static ResourceXApplyResult"; emit=1; assertion++ } \
	     /^typedef struct GcsAcquireDataCheck / { emit=1 } \
	     /^gcs_block_resource_x_acquire_(context_result|data_result|ingress|done_ingress)\(/ { print "static ResourceXApplyResult"; emit=1; acquisition++ } \
	     /^gcs_block_resource_x_(defer_requester_join|requester_join_ingress)\(/ { print "static ResourceXApplyResult"; emit=1; join++ } \
	     /^cluster_gcs_resource_x_target_context_(recheck_result|observe)_exact\(/ { print "ResourceXApplyResult"; emit=1; context++ } \
	     /^cluster_gcs_resource_x_target_context_recheck_exact\(/ { print "bool"; emit=1; context_bool++ } \
	     /^gcs_block_resource_x_target_recycle_inputs_exact\(/ { print "static bool"; emit=1; recycle_input++ } \
	     /^gcs_block_resource_x_target_recycle_inputs_result_exact\(/ { print "static ResourceXApplyResult"; emit=1; recycle_input++ } \
	     /^cluster_gcs_resource_x_target_itl_recycle_(begin|finish)_exact\(/ { print "ResourceXApplyResult"; emit=1; recycle++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (service_admission != 1 || service_tick != 2 || owner != 1 || admission != 1 || join != 2 || finish != 1 || run != 1 || tick != 1 || cleanup != 1 || context != 2 || context_bool != 1 || peer != 1 || type17 != 1 || assertion != 1 || resume != 1 || acquisition != 4 || recycle_input != 1 || recycle != 2) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_resource_x_terminal_gate_consumer.inc: $(top_srcdir)/src/backend/cluster/cluster_gcs_block.c Makefile
	awk '/^[[:space:]]*terminal_admission_current([[:space:]]*=|$$)/ { emit=1; begin++ } \
	     emit && /memset\(&target_install_follow, 0,/ { emit=0; end++ } \
	     emit { print } \
	     END { if (begin != 1 || end != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_resource_x_eviction_owner.inc: $(top_srcdir)/src/backend/cluster/cluster_gcs_block.c Makefile
	awk '/^gcs_block_resource_x_target_eviction_recheck_result\(/ { print "static ResourceXApplyResult"; emit=1 } \
	     /^cluster_gcs_resource_x_target_evict_(prepare|publish|abort)_exact\(/ { print "ResourceXApplyResult"; emit=1; owner++ } \
	     /^cluster_gcs_resource_x_target_evict_release_refs\(/ { print "void"; emit=1; refs++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (owner != 3 || refs != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_resource_x_failed_round_observation.inc: $(top_srcdir)/src/backend/cluster/cluster_gcs_block.c Makefile
	awk '/\/\* The cached-X sample can be invalidated by an exact type-17/ { emit=1; begin++ } \
	     emit && /diagnostic_stage = "round-fail-closed";/ { final=1 } \
	     emit { print } emit && final && /break;/ { emit=0; end++ } \
	     END { if (begin != 1 || end != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_resource_x_session_observation.inc: $(top_srcdir)/src/backend/cluster/cluster_gcs_block.c Makefile
	awk '/^gcs_block_resource_x_gate_session_recheck_result\(/ { print "static ResourceXApplyResult"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (found != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_resource_x_remote_s_types.inc: $(top_srcdir)/src/backend/cluster/cluster_gcs_block.c Makefile
	awk '/^typedef (enum ResourceXSourceSettlementStage|struct ResourceXFirstFailureEvidence)/ { emit=1; types++ } \
	     /^gcs_block_resource_x_remote_s_authority_result_exact\(/ { print "static ResourceXApplyResult"; emit=1; authority++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (types != 2 || authority != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_resource_x_remote_s_staged_gate.inc: $(top_srcdir)/src/backend/cluster/cluster_gcs_block.c Makefile
	awk '/\/\* The type-17.s authority is sampled again after cross-domain staging\./ { emit=1; begin++ } \
	     emit && /mapped_result = cluster_pcm_lock_resource_x_control_s_status_exact/ { emit=0; end++ } \
	     emit { print } \
	     END { if (begin != 1 || end != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_resource_x_source_final_gate.inc: $(top_srcdir)/src/backend/cluster/cluster_gcs_block.c Makefile
	awk '/failure_stage = "source-final-gate";/ { emit=1; begin++ } \
	     emit && /if \(tagless_target_x && target_x_retain && !semantic_retained\)/ { emit=0; end++ } \
	     emit { print } \
	     END { if (begin != 1 || end != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_resource_x_source_entry_gate.inc: $(top_srcdir)/src/backend/cluster/cluster_gcs_block.c Makefile
	awk '/\/\* Resource-X formation and the local BufferDesc owner/ { emit=1; begin++ } \
	     emit && /status_result = cluster_pcm_lock_resource_x_holder_status_exact\(/ { emit=0; end++ } \
	     emit { print } \
	     END { if (begin != 1 || end != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_resource_x_source_first_cleanup.inc: $(top_srcdir)/src/backend/cluster/cluster_gcs_block.c Makefile
	awk '/failure_stage = "source-copy";/ { print "\tif (!semantic_retained) {"; emit=1; begin++ } \
	     emit && /if \(result != RESOURCE_X_APPLY_APPLIED && result != RESOURCE_X_APPLY_DUPLICATE\) \{/ { emit=0; end++ } \
	     emit { print } \
	     END { if (begin != 1 || end != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_resource_x_source_prepare_gate.inc: $(top_srcdir)/src/backend/cluster/cluster_gcs_block.c Makefile
	awk '/failure_stage = "source-gate-recheck";/ { emit=1; begin++ } \
	     emit && /memset\(&source_prepare_refusal, 0,/ { emit=0; end++ } \
	     emit { print } \
	     END { if (begin != 1 || end != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_resource_x_retained_wait_gate.inc: $(top_srcdir)/src/backend/cluster/cluster_gcs_block.c Makefile
	awk '/if \(target_retained_release_inflight\)/ { emit=1; begin++; next } \
	     emit && /diagnostic_stage = "retained-release-wait";/ { emit=0; end++ } \
	     emit { print } \
	     END { if (begin != 1 || end != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_resource_x_predecessor_wait_gate.inc: $(top_srcdir)/src/backend/cluster/cluster_gcs_block.c Makefile
	awk '/diagnostic_stage = "predecessor-settlement-wait";/ { emit=1; begin++ } \
	     emit && /now_us = gcs_block_pcm_x_monotonic_us\(\);/ { emit=0; end++ } \
	     emit { print } \
	     END { if (begin != 1 || end != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_resource_x_dispatch_observation.inc: $(top_srcdir)/src/backend/cluster/cluster_gcs_block.c Makefile
	awk '/dispatch_peer_recheck:/ { print prev2; print prev1; emit=1; begin++ } \
	     emit && /if \(action != RESOURCE_X_BOOTSTRAP_ROUND_WAIT\)/ { emit=0; end++ } \
	     emit { print } \
	     { prev2=prev1; prev1=$$0 } \
	     END { if (begin != 1 || end != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_resource_x_terminal_ingress: test_cluster_resource_x_terminal_ingress.c \
		unit_test.h test_cluster_resource_x_terminal_owner.inc \
		test_cluster_resource_x_eviction_owner.inc \
		test_cluster_resource_x_failed_round_observation.inc \
		test_cluster_resource_x_remote_s_types.inc \
		test_cluster_resource_x_remote_s_staged_gate.inc \
		test_cluster_resource_x_terminal_gate_consumer.inc \
		test_cluster_resource_x_session_observation.inc \
		test_cluster_resource_x_source_final_gate.inc \
		test_cluster_resource_x_source_entry_gate.inc \
		test_cluster_resource_x_source_prepare_gate.inc \
		test_cluster_resource_x_source_first_cleanup.inc \
		test_cluster_resource_x_retained_wait_gate.inc \
		test_cluster_resource_x_predecessor_wait_gate.inc \
		test_cluster_resource_x_dispatch_observation.inc \
		$(CLUSTER_RESOURCE_X_IDENTITY_O) \
		$(top_srcdir)/src/include/cluster/cluster_pcm_lock.h \
		$(top_srcdir)/src/include/cluster/cluster_ic.h \
		$(top_srcdir)/src/include/cluster/cluster_semantic_activation.h \
		$(top_srcdir)/src/include/cluster/cluster_content_trace.h \
		$(top_srcdir)/src/include/cluster/cluster_resource_x_node_wire.h
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_RESOURCE_X_IDENTITY_O) \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-2.33 D13: test_cluster_gcs_block verifies GCS block-shipping
# substrate compile-time invariants (msg_type 14/15, payload ABI sizes,
# field offsets, deterministic hash math, wait events + tranches
# distinct, BLCKSZ cross-check).  The GCS substrate checks do not link
# cluster_gcs_block.o.  Other behavioral coverage lives in t/111.
test_cluster_gcs_block: test_cluster_gcs_block.c unit_test.h \
		$(top_srcdir)/src/include/cluster/cluster_pcm_lock.h \
		$(top_srcdir)/src/include/cluster/cluster_pcm_x_bufmgr.h $(CLUSTER_VERSION_O) \
		$(CLUSTER_RESOURCE_X_IDENTITY_O) \
		$(CLUSTER_RESOURCE_X_RETRY_O)
	$(CC) $(CFLAGS) $(PTHREAD_CFLAGS) $(CPPFLAGS) \
		-DGCS_BLOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_gcs_block.c"' \
		-DPCM_LOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_pcm_lock.c"' \
		-DRUNTIME_VISIBILITY_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_runtime_visibility.c"' \
		-DBUFMGR_SOURCE_PATH='"$(top_srcdir)/src/backend/storage/buffer/bufmgr.c"' \
		-DLMS_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_lms.c"' \
		-DLMS_OUTBOUND_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_lms_outbound.c"' \
		-DLMON_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_lmon.c"' \
		-DT400_SOURCE_PATH='"$(top_srcdir)/src/test/cluster_tap/t/400_pcm_x_queue_4node_liveness.pl"' \
		-DT406_SOURCE_PATH='"$(top_srcdir)/src/test/cluster_tap/t/406_resource_x_finish_flush_failclosed_4node.pl"' \
		$< \
		$(CLUSTER_VERSION_O) $(CLUSTER_RESOURCE_X_IDENTITY_O) \
		$(CLUSTER_RESOURCE_X_RETRY_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) $(PTHREAD_LIBS) -o $@

# spec-2.34 D13: test_cluster_gcs_block_retransmit verifies reliability
# hardening compile-time invariants (status enum 7→8, dedup entry 8312B
# fixed-size, dedup result enum, retry math, LWTRANCHE distinct, wait
# events distinct, 85 cluster wait events).  Header-only;  behavioral
# coverage in cluster_tap t/112.
test_cluster_gcs_block_retransmit: test_cluster_gcs_block_retransmit.c unit_test.h ../../../src/include/cluster/cluster_views.h \
		$(CLUSTER_VERSION_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-7.2a:  test_cluster_gcs_block_dedup_reclaim verifies the eager-reclaim
# safety decision primitives (review r1): in-window reclaim whitelist
# (GcsBlockReplyStatusIsReclaimIdempotent, currently empty/fail-closed) and
# per-entry reclaim verdict (GcsBlockDedupEntryIsReclaimSafe: in-flight never,
# out-of-window 2x safe for all, in-window idempotent-only).  Header-only;
# behavioral coverage (cap-full -> reclaim, evict_count, retransmit-dedup
# correctness) in cluster_tap t/366_gcs_block_dedup_capacity_2node.pl.
test_cluster_gcs_block_dedup_reclaim: test_cluster_gcs_block_dedup_reclaim.c unit_test.h \
		$(CLUSTER_VERSION_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-7.2a review F4:  test_cluster_gcs_block_dedup_htab links the REAL
# cluster_gcs_block_dedup.o and drives lookup_or_register to cap against a
# bounded fake HTAB (with HASH_REMOVE + hole reuse), proving the
# cap-full -> eager-reclaim -> re-register chain (U1-U6) and the D4
# auto-size floor.  The TTL sweep is never called, so evict_count
# assertions attribute to eager reclaim alone.
CLUSTER_GCS_BLOCK_DEDUP_O = $(top_builddir)/src/backend/cluster/cluster_gcs_block_dedup.o
test_cluster_gcs_block_dedup_htab: test_cluster_gcs_block_dedup_htab.c unit_test.h \
		$(CLUSTER_VERSION_O) $(CLUSTER_GCS_BLOCK_DEDUP_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) $(CLUSTER_GCS_BLOCK_DEDUP_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# Stage 8 R4 D3 P1-B: compile the real dedup source into a target-local object
# whose instr_time clock_gettime call is redirected to the independent fixture
# monotonic clock.  Other dedup targets continue to link the normal product
# object and observe the normal system clock.
CLUSTER_R4_ROUTE_DEDUP_TEST_O = test_cluster_r4_route_dedup_product.o
$(CLUSTER_R4_ROUTE_DEDUP_TEST_O): \
		$(top_srcdir)/src/backend/cluster/cluster_gcs_block_dedup.c \
		$(top_srcdir)/src/include/cluster/cluster_gcs_block_dedup.h
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-Dclock_gettime=cluster_test_clock_gettime -c $< -o $@

test_cluster_gcs_block_dedup_r4_route: test_cluster_gcs_block_dedup_r4_route.c unit_test.h \
		$(CLUSTER_R4_ROUTE_DEDUP_TEST_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_R4_ROUTE_DEDUP_TEST_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-2.35 D17:  test_cluster_gcs_block_2way verifies CF 2-way protocol
# compile-time invariants (msg_type 16, status 8, GcsBlockForwardPayload
# 64B, reply header reserved 重解读 sizeof 不变, dedup FORWARDED_DUPLICATE
# return 5, helper round-trip).  Header-only;  behavioral coverage in
# cluster_tap t/113.
test_cluster_gcs_block_2way: test_cluster_gcs_block_2way.c unit_test.h \
		$(CLUSTER_VERSION_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-2.36 D11/D12:  test_cluster_gcs_block_3way verifies CF 3-way
# protocol compile-time invariants (msg_type 17/18, reply status 9/10/11,
# GcsBlockInvalidate{,Ack}Payload 64B, GrdEntry sizeof 248, dedup state
# INVALIDATE_IN_FLIGHT=6, S barrier helpers, broadcast decision tree
# branches).  Header-only;  behavioral coverage in cluster_tap t/114
# (2-node) + t/115 (3-node).
test_cluster_gcs_block_3way: test_cluster_gcs_block_3way.c unit_test.h \
		$(CLUSTER_VERSION_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-2.37 D13:  test_cluster_gcs_block_lost_write verifies PI watermark
# + lost-write detection MVP compile-time invariants (reply status 12,
# GcsBlockForwardPayload reserved 重解读 sizeof 64B 不变, GrdEntry sizeof
# 256, all 6 watermark helper prototypes linkable, 4 counter accessors,
# GUC variable).  Header-only;  behavioral coverage in cluster_tap t/116.
test_cluster_gcs_block_lost_write: test_cluster_gcs_block_lost_write.c unit_test.h \
		$(CLUSTER_VERSION_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-2.38 D11/D12:  test_cluster_sinval verifies SI Broadcaster skeleton
# compile-time invariants (msg_type 7,  LMON-mediated SINVAL fanout
# producer mask,  SinvalBroadcastHeader sizeof 24B,  SharedInvalidation-
# Message sizeof 16B PG ABI lock,  CLUSTER_SINVAL_BATCH_MAX 64,  all 6
# helper prototypes linkable,  9 counter accessors,  SinvalBcastProcess
# AuxProcType valid,  B_SINVAL_BCAST BackendType valid,  53R94 SQLSTATE
# encodable,  5 NEW regression test contracts for HC132/HC133/HC134).
# Header-only;  behavioral coverage in cluster_tap t/117.
test_cluster_sinval: test_cluster_sinval.c unit_test.h \
		$(CLUSTER_VERSION_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-2.39 D15:  test_cluster_sinval_ack verifies the ack/barrier wire
# ABI + flag encoding + enum invariants (msg_type 19 not colliding with
# spec-2.32 GCS_REQUEST=12, SinvalAckHeader sizeof 24B, status tri-state
# DONE/DROPPED/RESET_PENDING, SINVAL_REQUIRES_ACK + SINVAL_RESET_ALL_
# BROADCAST flag values, SINVAL_KNOWN_FLAGS extension, 6 NEW counter
# accessors linkable, ClusterSinvalAckMode 2 enum values, 53R95 SQLSTATE
# encodable).  Header-only;  behavioral coverage in cluster_tap t/118.
test_cluster_sinval_ack: test_cluster_sinval_ack.c unit_test.h \
		$(CLUSTER_VERSION_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-2.40 D8:  test_cluster_stage2_acceptance — 8 static contract
# tests verifying Stage 2 final surface snapshot (catversion >= 202605460,
# msg_types 7/12-19 cumulative, capability counter symbols linkable,
# 5 fault inject point name strings, wait events count 93 snapshot,
# SQLSTATE 53R60/90-95 encodable, GUC enum + shmem_max_regions
# boot_val=64 snapshot, RESERVED_0=0 sentinel).  Header-only;
# behavioral coverage in cluster_tap t/200-202.
test_cluster_stage2_acceptance: test_cluster_stage2_acceptance.c unit_test.h ../../../src/include/cluster/cluster_views.h \
		$(CLUSTER_VERSION_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-3.1 D9:  test_cluster_tt_status — 22 真 C 单测 verifying the Undo
# TT status foundation static contract (24B ClusterTTStatusKey with
# explicit _reserved2 v0.4 N9 padding, 32B ClusterUndoTTSlotRef v0.4 M4,
# 5-value ClusterTTStatus enum, public API + GUC defaults + LWTRANCHE
# slot + self-consumer counter linkable, ITL reader linkable, no
# SUBCOMMITTED in spec-3.1 enum).  Header-only;  behavioral coverage in
# cluster_tap t/203.
test_cluster_tt_status: test_cluster_tt_status.c unit_test.h \
		$(CLUSTER_VERSION_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-3.2 D9:  test_cluster_tt_status_hint — 18 static contract tests
# verifying cross-node TT status hint wire ABI (32B with embedded
# ClusterTTStatusKey at offset 8, msg_type 20 distinct from sinval/ack,
# producer mask LMON, 6 counter getters incl. drop_unknown_version_count
# v0.3 N5, GUC enum 2-value v0.3 删 commit_only, 53R97 SQLSTATE
# encodable, L176 v1.66 amend positive presence).  Header-only;
# behavioral coverage in cluster_tap t/204.
test_cluster_tt_status_hint: test_cluster_tt_status_hint.c unit_test.h \
		$(CLUSTER_VERSION_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-3.2 D10:  test_cluster_visibility_fork — 12 static contract tests
# verifying HeapTupleSatisfiesMVCC cluster fork inputs (ClusterUndoTTSlotRef
# 32B + field offsets + placeholder/self-origin sentinels + build_key field
# carry + 53R97 encodable + D5b inject API linkable + ENABLE_INJECTION
# stub return-false + CLUSTER_ITL_SLOT_UNALLOCATED = 255 + no is_xid_local_
# origin symbol enforcement + ClusterTTStatus 5-value enum stable).  No
# HeapTupleSatisfiesMVCC behavioral testing (requires real PG backend;
# behavioral coverage in cluster_tap t/204).
test_cluster_visibility_fork: test_cluster_visibility_fork.c unit_test.h \
		$(CLUSTER_VERSION_O) $(CLUSTER_VIS_VERDICT_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-DHEAPAM_SOURCE_PATH='"$(top_srcdir)/src/backend/access/heap/heapam.c"' \
		-DHEAPAM_VISIBILITY_SOURCE_PATH='"$(top_srcdir)/src/backend/access/heap/heapam_visibility.c"' \
		-DHEAPAM_HANDLER_SOURCE_PATH='"$(top_srcdir)/src/backend/access/heap/heapam_handler.c"' \
		-DNBTINSERT_SOURCE_PATH='"$(top_srcdir)/src/backend/access/nbtree/nbtinsert.c"' \
		-DTT_LOCAL_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_tt_local.c"' \
		-DXACT_SOURCE_PATH='"$(top_srcdir)/src/backend/access/transam/xact.c"' \
		$< \
		$(CLUSTER_VERSION_O) $(CLUSTER_VIS_VERDICT_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-3.3 D11:  test_cluster_visibility_decide_scn — 22 static +
# behavioral mock tests verifying cluster_visibility_decide_by_scn() and
# the ClusterVisibilityDecision enum (L180).  Covers InvalidScn ->
# UNKNOWN sentinel handling, scn_time_cmp ordering across node_id high
# bits (R1 P0), and the COMMITTED / ABORTED / CLEANED_OUT dispatch
# mocks.  Standalone executable; behavioral coverage of the full
# HeapTupleSatisfiesMVCC fork in cluster_tap t/205.  scn_time_cmp comes
# from cluster_scn.o, which we link to support the cross-node SCN
# comparison tests.
test_cluster_visibility_decide_scn: test_cluster_visibility_decide_scn.c unit_test.h \
		$(CLUSTER_VERSION_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-3.3 D12:  test_cluster_snapshot_source — 18 static + ABI tests
# verifying SnapshotData explicit 24B cluster tail (D1), the SnapshotSource
# enum (LOCAL=0, CLUSTER=1), and the ClusterTTStatusHint V1/V2 wire ABI
# layout (D8: V1 32B + V2 40B with commit_scn at offset 32).
test_cluster_snapshot_source: test_cluster_snapshot_source.c unit_test.h \
		$(CLUSTER_VERSION_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-3.4a D11: test_cluster_itl_touch — 23 static + ABI tests
# verifying ClusterItlTouchHandle 24B layout, writer API symbols
# (alloc_or_reuse / stamp_*), xact hook symbols (precommit_finish /
# abort_finish), subxact guard, ItlFlags enum, and the
# no-Buffer-pin/no-RegisterXactCallback negative compile assertions.
# Behavioral coverage of register/foreach/reset list dynamics belongs
# to cluster_tap t/206 because they require a PG memory context.
test_cluster_itl_touch: test_cluster_itl_touch.c unit_test.h \
		$(CLUSTER_VERSION_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-8.3 D11: test_cluster_active_itl_transfer pins the active-ITL
# current-block transfer contracts.  Header-inline policy checks cover the
# GCS/bufmgr closed decisions; the real cluster_itl_touch.o runs registration,
# dedupe/invalidation and terminal finish against narrow backend-service
# stubs.  The dynamic end-to-end proof lives in cluster_tap t/408.
CLUSTER_ITL_TOUCH_REAL_O = $(top_builddir)/src/backend/cluster/cluster_itl_touch.o
test_cluster_active_itl_transfer: test_cluster_active_itl_transfer.c unit_test.h \
		$(CLUSTER_VERSION_O) $(CLUSTER_ITL_TOUCH_REAL_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) $(CLUSTER_ITL_TOUCH_REAL_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-3.4a D12: test_cluster_itl_wal — 18 static ABI tests for the
# heap WAL ITL delta block-local array layout (xl_heap_itl_delta 24B
# + xl_heap_itl_delta_block 4B header + flexible array), the
# XLH_*_ITL_DELTA flag bit (1<<7) positions, and no-collision with
# existing XLH_*_* flags.
test_cluster_itl_wal: test_cluster_itl_wal.c unit_test.h \
		$(CLUSTER_VERSION_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-3.4b D10: test_cluster_uba — 24 static + inline-helper tests
# covering the UBA encode/decode helpers + offset/id sentinel separation
# + uba_origin_node_id derivation + spec-3.4b constants.
CLUSTER_UBA_O = $(top_builddir)/src/backend/cluster/cluster_uba.o
test_cluster_uba: test_cluster_uba.c unit_test.h \
		$(CLUSTER_VERSION_O) $(CLUSTER_UBA_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) $(CLUSTER_UBA_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-3.4b D11: test_cluster_tt_slot_allocator — 30 tests linking the
# real cluster_tt_slot.o + mocked ShmemInitStruct / LWLock / ereport so
# allocator behaviour (3-tier recycle, OVERFLOW, multi-instance, fail-
# closed) is exercised end-to-end without postmaster.
CLUSTER_TT_SLOT_O = $(top_builddir)/src/backend/cluster/cluster_tt_slot.o
CLUSTER_TT_DURABLE_O = $(top_builddir)/src/backend/cluster/cluster_tt_durable.o

# spec-3.11 D2/D9: test_cluster_tt_durable — pure decision predicates
# (redo wrap table / slot match) + lookup / by-xid scan with a mocked
# cluster_undo_smgr.  File-I/O behavior is e2e in cluster_tap t/219.
test_cluster_tt_durable: test_cluster_tt_durable.c unit_test.h \
		$(CLUSTER_TT_DURABLE_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_TT_DURABLE_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# Includes the real local consumer to seed otherwise unreachable partial
# publication states; dead stripping removes unrelated local entry points.
test_cluster_tt_rollback_entry.inc: $(top_srcdir)/src/backend/cluster/cluster_tt_recovery.c Makefile
	awk '/^typedef struct TTRevertExpect/ { fields=1; types++ } \
	     fields { print } /^} TTRevertExpect;/ { fields=0 } \
	     /^cluster_tt_recovery_physical_rollback\(/ { print "int"; emit=1; found++ } \
	     emit { print } emit && /^}/ { emit=0 } \
	     END { if (types != 1 || found != 1) exit 1 }' $< > $@

test_cluster_tt_rollback_entry: test_cluster_tt_rollback_entry.c test_cluster_tt_durable.c \
		unit_test.h test_cluster_tt_rollback_entry.inc $(CLUSTER_TT_DURABLE_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_TT_DURABLE_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) -o $@

test_cluster_tt_abort_owner: test_cluster_tt_abort_owner.c test_cluster_tt_durable.c unit_test.h \
		$(top_srcdir)/src/backend/cluster/cluster_tt_local.c $(CLUSTER_TT_DURABLE_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections $< \
		$(CLUSTER_TT_DURABLE_O) $(R4_RUNTIME_VIS_TEST_DEAD_STRIP) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

test_cluster_tt_active_owner: test_cluster_tt_active_owner.c test_cluster_tt_durable.c unit_test.h \
		$(top_srcdir)/src/backend/cluster/cluster_tt_local.c \
		$(top_srcdir)/src/backend/cluster/cluster_tt_slot.c $(CLUSTER_TT_DURABLE_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections $< \
		$(CLUSTER_TT_DURABLE_O) $(R4_RUNTIME_VIS_TEST_DEAD_STRIP) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

test_cluster_tt_slot_allocator: test_cluster_tt_slot_allocator.c unit_test.h \
		$(CLUSTER_VERSION_O) $(CLUSTER_TT_SLOT_O) $(CLUSTER_UNDO_RETENTION_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) $(CLUSTER_TT_SLOT_O) $(CLUSTER_UNDO_RETENTION_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-3.4b D12: test_cluster_itl_reader_real_triple — 18 tests for
# the 3-branch reader (FREE / UBA_is_invalid legacy / real decode) on
# a hand-constructed Page + ItlSlotData fixture.
CLUSTER_ITL_O = $(top_builddir)/src/backend/cluster/cluster_itl.o
test_cluster_itl_undo_capture.inc: $(top_srcdir)/src/backend/access/heap/heapam.c Makefile
	awk '/^cluster_heap_capture_undo_prior_lock\(/ { print "static bool"; emit=1; found++ } \
	     emit { print } emit && /^}/ { emit=0; done++ } \
	     END { if (found != 1 || done != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_itl_inverse_product.o: $(top_srcdir)/src/backend/cluster/cluster_cr_apply.c
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections -c $< -o $@

test_cluster_itl_reader_real_triple: test_cluster_itl_reader_real_triple.c unit_test.h test_cluster_itl_undo_capture.inc \
		test_cluster_itl_inverse_product.o $(CLUSTER_VERSION_O) $(CLUSTER_ITL_O) $(CLUSTER_UBA_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		test_cluster_itl_inverse_product.o $(R4_RUNTIME_VIS_TEST_DEAD_STRIP) \
		$(CLUSTER_VERSION_O) $(CLUSTER_ITL_O) $(CLUSTER_UBA_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-3.4c D10: test_cluster_itl_cleanout — 20 tests covering the
# lazy cleanout helper symbol surface + can_stamp() pure-data
# boundary cases (NULL / wrong flags / xid mismatch / commit_scn
# already set / invalid expected_scn) + lazy() outer-guard
# short-circuits reachable via InvalidBuffer / InvalidScn /
# InvalidTransactionId / slot_idx out-of-bound.  Links real
# cluster_itl_cleanout.o; bufmgr APIs are locally stubbed.
CLUSTER_ITL_CLEANOUT_O = $(top_builddir)/src/backend/cluster/cluster_itl_cleanout.o
test_cluster_itl_cleanout: test_cluster_itl_cleanout.c unit_test.h \
		$(CLUSTER_VERSION_O) $(CLUSTER_ITL_CLEANOUT_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) $(CLUSTER_ITL_CLEANOUT_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-3.4c D11: test_cluster_visibility_inject — 16 tests covering
# the D5b inject UDF surface + A1 install_local + F4 delete_exact
# (D6) + F5 lookup_exact verify chain at the symbol / struct-layout
# contract level.  Real overlay behaviour is exercised by
# cluster_tap t/208.  Local stubs only — no PG core link required.
test_cluster_visibility_inject: test_cluster_visibility_inject.c unit_test.h \
		$(CLUSTER_VERSION_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-3.4c D13: test_cluster_itl_cleanout_perf — 8 tests covering
# the D14 per-page aggregate layout (ClusterItlPagedHandle
# slot_indices bound = CLUSTER_ITL_INITRANS_DEFAULT, foreach_per_page
# symbol linkable) + ClusterItlTouchHandle 24B regression so the
# qsort comparator's offset assumptions stay frozen.  Behavioural
# coverage of dedupe / qsort / batch stamp lives in cluster_tap.
test_cluster_itl_cleanout_perf: test_cluster_itl_cleanout_perf.c unit_test.h \
		$(CLUSTER_VERSION_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-3.4d D13: test_cluster_heap_lock_tuple — 19 tests covering the
# spec-3.4d ABI / lock-only ITL enum / SQLSTATE / WAL flag / counter
# symbol contracts.  Behavioral coverage of heap_lock_tuple full path
# (raw_xmax scan + ACTIVE TT install + wait_policy fail-closed) lives
# in cluster_tap t/209.  Local stubs only (no PG core link required).
test_cluster_heap_lock_tuple: test_cluster_heap_lock_tuple.c unit_test.h \
		$(CLUSTER_VERSION_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-3.4e D5: test_cluster_perf_gates — 10 pure ABI / threshold /
# symbol-link tests for 5-tier × 4 workload class perf gate contract.
# No SQL UDF / backend behavior / grep assertions (spec-3.4e F5).
test_cluster_perf_gates: test_cluster_perf_gates.c unit_test.h \
		$(CLUSTER_VERSION_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-3.5 D12: test_cluster_subtrans — 12 pure ABI / offsetof / sizeof /
# enum / SQLSTATE / symbol-link tests for SUBTRANS cross-node visibility
# module.  Behavioural lifecycle / emit / lazy follow coverage lives in
# cluster_tap t/210 + t/211.
test_cluster_subtrans: test_cluster_subtrans.c unit_test.h \
		$(CLUSTER_VERSION_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-3.6 D10: test_cluster_multixact — 16 pure ABI / offsetof / sizeof /
# enum / SQLSTATE / symbol-link tests for MULTIXACT reader/member-resolution
# module + V4 sidecar wire ABI + ITL marker page-format flag.
# Behavioural lifecycle / overlay install / resolve_visibility coverage
# lives in cluster_tap t/212.
test_cluster_multixact: test_cluster_multixact.c unit_test.h \
			$(CLUSTER_VERSION_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
			$(CLUSTER_VERSION_O) \
			$(top_builddir)/src/common/libpgcommon_srv.a \
			$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-3.6b D1: pure current-DML descriptor/proof validators and compositor.
CLUSTER_MULTIXACT_CURRENT_O = $(top_builddir)/src/backend/cluster/cluster_multixact_current.o
CLUSTER_MULTIXACT_CURRENT_WIRE_O = \
	$(top_builddir)/src/backend/cluster/cluster_multixact_current_wire.o
CLUSTER_MULTIXACT_CURRENT_STATS_O = \
	$(top_builddir)/src/backend/cluster/cluster_multixact_current_stats.o
CLUSTER_MULTIXACT_MATERIALIZER_TEST_O = \
	test_cluster_multixact_materializer_product.o
$(CLUSTER_MULTIXACT_MATERIALIZER_TEST_O): \
		$(top_srcdir)/src/backend/access/transam/multixact.c
	$(CC) $(CFLAGS) $(CPPFLAGS) -DUSE_CLUSTER_UNIT \
		-DGetMultiXactIdMembers=cluster_multixact_test_native_members_unused \
		-ffunction-sections -fdata-sections -c $< -o $@

# Exercise the real publication body using the original c.h Assert definitions.
# The two profiles differ only in configured USE_ASSERT_CHECKING; copying these
# two unchanged headers makes their relative pg_config.h include unambiguous.
MX_PUBLICATION_PROFILE = tmp_check/current_mx_publication
MX_PUBLICATION_CONFIGS = $(MX_PUBLICATION_PROFILE)/cassert/pg_config.h \
	$(MX_PUBLICATION_PROFILE)/nocassert/pg_config.h
$(MX_PUBLICATION_PROFILE)/cassert/pg_config.h: MX_PUBLICATION_ASSERT = \#define USE_ASSERT_CHECKING 1
$(MX_PUBLICATION_CONFIGS): $(top_builddir)/src/include/pg_config.h Makefile
	$(MKDIR_P) $(@D)
	awk '!/^#define USE_ASSERT_CHECKING([ \t]|$$)/ && !/^\/\* #undef USE_ASSERT_CHECKING \*\/$$/' $< > $@.tmp
	printf '%s\n' '$(MX_PUBLICATION_ASSERT)' >> $@.tmp
	mv $@.tmp $@

$(MX_PUBLICATION_PROFILE)/%/postgres.h: $(top_srcdir)/src/include/postgres.h
	$(MKDIR_P) $(@D)
	cp $< $@

$(MX_PUBLICATION_PROFILE)/%/c.h: $(top_srcdir)/src/include/c.h
	$(MKDIR_P) $(@D)
	cp $< $@

test_cluster_current_mx_publication_types.inc: $(top_srcdir)/src/backend/access/heap/heapam.c Makefile
	awk '/^typedef struct (ClusterHeapDmlAuthorityGuard|ClusterCurrentMxStampPlan)$$/ { emit=1; n++ } emit { print } /^} .*;/ { emit=0 } END { if (n != 2) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_current_mx_publication.inc: $(top_srcdir)/src/backend/access/heap/heapam.c Makefile
	awk '/^cluster_current_mx_stamp_published\(/ { print "static void"; emit=1; n++ } emit { print } /^}/ { emit=0 } END { if (n != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_current_mx_publication_transition.inc: $(top_srcdir)/src/backend/cluster/cluster_multixact_current.c Makefile
	awk '/^cluster_multixact_current_heap_publish_transition\(/ { print "static bool"; emit=1; n++ } emit { print } /^}/ { emit=0 } END { if (n != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

MX_PUBLICATION_INCLUDES = test_cluster_current_mx_publication_types.inc \
	test_cluster_current_mx_publication.inc test_cluster_current_mx_publication_transition.inc
MX_PUBLICATION_TESTS = test_cluster_current_mx_publication_cassert test_cluster_current_mx_publication_nocassert

test_cluster_current_mx_publication_cassert: MX_PUBLICATION_MODE = cassert
test_cluster_current_mx_publication_cassert: MX_PUBLICATION_CPPFLAGS = -DPUBLICATION_EXPECT_CASSERT
test_cluster_current_mx_publication_nocassert: MX_PUBLICATION_MODE = nocassert
$(MX_PUBLICATION_TESTS): test_cluster_current_mx_publication.c unit_test.h $(MX_PUBLICATION_INCLUDES)
	$(CC) $(CFLAGS) -I$(MX_PUBLICATION_PROFILE)/$(MX_PUBLICATION_MODE) $(CPPFLAGS) \
		$(MX_PUBLICATION_CPPFLAGS) $< -o $@

test_cluster_current_mx_publication_cassert: $(MX_PUBLICATION_PROFILE)/cassert/pg_config.h \
	$(MX_PUBLICATION_PROFILE)/cassert/postgres.h $(MX_PUBLICATION_PROFILE)/cassert/c.h
test_cluster_current_mx_publication_nocassert: $(MX_PUBLICATION_PROFILE)/nocassert/pg_config.h \
	$(MX_PUBLICATION_PROFILE)/nocassert/postgres.h $(MX_PUBLICATION_PROFILE)/nocassert/c.h

.PHONY: check-current-mx-publication clean-current-mx-publication
check-current-mx-publication: $(MX_PUBLICATION_TESTS)
	./test_cluster_current_mx_publication_cassert
	./test_cluster_current_mx_publication_nocassert

clean distclean maintainer-clean: clean-current-mx-publication
clean-current-mx-publication:
	rm -f $(MX_PUBLICATION_TESTS) $(MX_PUBLICATION_INCLUDES) $(addsuffix .tmp,$(MX_PUBLICATION_INCLUDES))
	rm -rf $(MX_PUBLICATION_PROFILE)

test_cluster_multixact_current: test_cluster_multixact_current.c unit_test.h \
		$(CLUSTER_MULTIXACT_CURRENT_O) $(CLUSTER_MULTIXACT_CURRENT_WIRE_O) \
		$(CLUSTER_CR_SERVER_C0_TEST_O) $(CLUSTER_MULTIXACT_MATERIALIZER_TEST_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		-DHEAPAM_CURRENT_MX_SOURCE_PATH='"$(top_srcdir)/src/backend/access/heap/heapam.c"' \
		-DMULTIXACT_SOURCE_PATH='"$(top_srcdir)/src/backend/access/transam/multixact.c"' \
		$(CLUSTER_MULTIXACT_CURRENT_O) $(CLUSTER_MULTIXACT_CURRENT_WIRE_O) \
		$(CLUSTER_CR_SERVER_C0_TEST_O) $(CLUSTER_MULTIXACT_MATERIALIZER_TEST_O) \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PGPORT) -o $@

# spec-3.6b D8: real shared counter region, restart histogram/max, and
# postmaster-lifetime stats timestamp.
test_cluster_multixact_current_stats: test_cluster_multixact_current_stats.c \
		unit_test.h $(CLUSTER_MULTIXACT_CURRENT_STATS_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_MULTIXACT_CURRENT_STATS_O) \
		$(CLUSTER_UNIT_PGPORT) -o $@

# spec-8.4 R4 D10: real-module behavior tests for the three non-CR
# typed SOURCE dispatch families.  Each fixture replaces only adjacent
# PostgreSQL/runtime boundaries and executes its owning product object.
CLUSTER_R4_D10_HINT_SOURCE_O = $(top_builddir)/src/backend/cluster/cluster_tt_status_hint.o
CLUSTER_R4_D10_TT_SOURCE_O = $(top_builddir)/src/backend/cluster/cluster_tt_status.o
CLUSTER_R4_D10_MULTI_SOURCE_O = $(top_builddir)/src/backend/cluster/cluster_multixact.o

test_cluster_r4_d10_hint_source: test_cluster_r4_d10_hint_source.c unit_test.h \
		$(CLUSTER_R4_D10_HINT_SOURCE_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_R4_D10_HINT_SOURCE_O) -o $@

test_cluster_r4_d10_tt_source: test_cluster_r4_d10_tt_source.c unit_test.h \
		$(CLUSTER_R4_D10_TT_SOURCE_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_R4_D10_TT_SOURCE_O) -o $@

test_cluster_r4_d10_multi_source: test_cluster_r4_d10_multi_source.c unit_test.h \
		$(CLUSTER_R4_D10_MULTI_SOURCE_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_R4_D10_MULTI_SOURCE_O) -o $@

# spec-3.7 D12: test_cluster_undo_format — 12 pure ABI / offsetof /
# sizeof / magic / enum / SQLSTATE tests for Undo Record Format +
# Allocator module + HC211-HC217 ABI lock.  Behavioural / DML emit /
# allocator runtime coverage lives in cluster_tap t/213 (D13).
test_cluster_undo_format: test_cluster_undo_format.c unit_test.h \
		$(CLUSTER_VERSION_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-3.7 D12 + spec-8.1 O4: encode/decode tests plus the real read-only
# pool observer and once-per-postmaster publication lifecycle.  Build the two
# product sources with function sections so the standalone unit links only the
# observation slice it executes, rather than requiring stubs for unrelated DML,
# WAL, cleaner and GCS paths in the same large translation units.
CLUSTER_UNDO_RECORD_TEST_O = test_cluster_undo_record_product.o
CLUSTER_UNDO_ALLOC_TEST_O = test_cluster_undo_alloc_product.o
ifeq ($(PORTNAME),darwin)
CLUSTER_UNDO_TEST_GC_SECTIONS = -Wl,-dead_strip
else
CLUSTER_UNDO_TEST_GC_SECTIONS = -Wl,--gc-sections
endif

$(CLUSTER_UNDO_RECORD_TEST_O): $(top_srcdir)/src/backend/cluster/cluster_undo_record.c \
		$(top_srcdir)/src/include/cluster/cluster_undo_record.h \
		$(top_srcdir)/src/include/cluster/cluster_undo_record_api.h \
		$(top_srcdir)/src/include/cluster/storage/cluster_undo_alloc.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections -c $< -o $@

$(CLUSTER_UNDO_ALLOC_TEST_O): $(top_srcdir)/src/backend/cluster/storage/cluster_undo_alloc.c \
		$(top_srcdir)/src/include/cluster/cluster_undo_gcs.h \
		$(top_srcdir)/src/include/cluster/cluster_undo_segment.h \
		$(top_srcdir)/src/include/cluster/storage/cluster_undo_alloc.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections -c $< -o $@

# spec-8.4a D9 (local core): test_cluster_undo_block0 links the real
# cluster_undo_block0.o and pins the dependency-light identity layer:
# direct logical-slot mapping with exact owner-run validation, resolved
# root intent/field-exact comparison, explicit generation presence
# (zero valid, UINT32_MAX exhausted, no wrap) and the frozen resident
# slot-state edge table.  Shmem/frame/WAL/I/O/recovery/activation faces
# are later R4A batches (spec P1+); t/409 wraps this binary.
CLUSTER_UNDO_BLOCK0_O = $(top_builddir)/src/backend/cluster/storage/cluster_undo_block0.o
CLUSTER_UNDO_BLOCK0_CURRENT_O = \
	$(top_builddir)/src/backend/cluster/storage/cluster_undo_block0_current.o
CLUSTER_UNDO_BLOCK0_RESIDENT_O = \
	$(top_builddir)/src/backend/cluster/storage/cluster_undo_block0_resident.o
test_cluster_undo_block0: test_cluster_undo_block0.c unit_test.h \
		$(CLUSTER_VERSION_O) $(CLUSTER_UNDO_BLOCK0_O) $(CLUSTER_UNDO_BLOCK0_RESIDENT_O) \
		$(CLUSTER_UNDO_ROOT_DESCRIPTOR_O)
	$(CC) $(CFLAGS) $(PTHREAD_CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) $(CLUSTER_UNDO_BLOCK0_O) $(CLUSTER_UNDO_BLOCK0_RESIDENT_O) \
		$(CLUSTER_UNDO_ROOT_DESCRIPTOR_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) $(PTHREAD_LIBS) -o $@

# Spec 8.4A Candidate-2: the fixture includes the exact current owner source
# so it can pin private key/phase invariants without exporting test-only ABI.
# The fixture stubs every adjacent seam and includes the current owner source, so
# the production objects are compile prerequisites only.  Linking those objects
# as well would create duplicate definitions instead of adding coverage.
test_cluster_undo_block0_current: test_cluster_undo_block0_current.c unit_test.h \
		$(CLUSTER_UNDO_BLOCK0_CURRENT_O) $(CLUSTER_UNDO_BLOCK0_O) \
		$(CLUSTER_UNDO_BLOCK0_RESIDENT_O) $(CLUSTER_GES_REPLY_WAIT_O) $(CLUSTER_GES_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# Undo segment header (block zero) crash model: the fixture includes the real
# smgr source with its file primitives routed to a page-cache model and links
# the real undo buffer pool and block-zero objects, so the checkpoint step runs
# unmodified.
test_cluster_undo_header_durability: test_cluster_undo_header_durability.c unit_test.h \
		$(top_srcdir)/src/backend/cluster/storage/cluster_undo_smgr.c \
		$(CLUSTER_UNDO_BUF_O) $(CLUSTER_UNDO_ROOT_DESCRIPTOR_O) \
		$(top_builddir)/src/backend/cluster/storage/cluster_undo_block0.o \
		$(top_builddir)/src/backend/cluster/storage/cluster_undo_block0_resident.o
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections $< \
		$(CLUSTER_UNDO_BUF_O) $(CLUSTER_UNDO_ROOT_DESCRIPTOR_O) \
		$(top_builddir)/src/backend/cluster/storage/cluster_undo_block0.o \
		$(top_builddir)/src/backend/cluster/storage/cluster_undo_block0_resident.o \
		$(CLUSTER_UNDO_TEST_GC_SECTIONS) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# Spec 8.4A P3 first publication: the fixture includes the real smgr source
# and runs typed final-path/no-replace behavior against a private temp dir.
test_cluster_undo_smgr_publication: test_cluster_undo_smgr_publication.c unit_test.h \
		$(top_srcdir)/src/backend/cluster/storage/cluster_undo_smgr.c \
		$(top_srcdir)/src/include/cluster/cluster_undo_smgr.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections $< \
		$(CLUSTER_UNDO_TEST_GC_SECTIONS) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-8.4 D13: these activation policy targets include the real
# dependency-light product source so static codec/FSM/lock-policy helpers are
# exercised without exporting a test hook.  Their only linked prerequisite
# producer is the exact spec-8.4a fixed-false block-zero snapshot.
CLUSTER_SEMANTIC_ACTIVATION_C = $(top_srcdir)/src/backend/cluster/cluster_semantic_activation.c
CLUSTER_SEMANTIC_ACTIVATION_H = $(top_srcdir)/src/include/cluster/cluster_semantic_activation.h

test_cluster_r4_activation_record: test_cluster_r4_activation_record.c unit_test.h \
		cluster_unit_no_normal_stop.h \
		cluster_r4_activation_test_stubs.h \
		$(CLUSTER_SEMANTIC_ACTIVATION_C) $(CLUSTER_SEMANTIC_ACTIVATION_H) \
		$(CLUSTER_VERSION_O) $(CLUSTER_UNDO_BLOCK0_O) \
		$(CLUSTER_UNDO_ROOT_DESCRIPTOR_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections $< \
		$(CLUSTER_VERSION_O) $(CLUSTER_UNDO_BLOCK0_O) \
		$(CLUSTER_UNDO_ROOT_DESCRIPTOR_O) \
		$(top_builddir)/src/common/libpgcommon.a \
		$(CLUSTER_UNIT_PORT_LIBS) $(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(LDFLAGS) -lssl -lcrypto -o $@

CLUSTER_R4_OPEN_ROUTE_TEST_O = test_cluster_r4_open_route_product.o
$(CLUSTER_R4_OPEN_ROUTE_TEST_O): $(top_srcdir)/src/backend/cluster/cluster_gcs_block.c \
		$(top_srcdir)/src/include/cluster/cluster_r4_observe.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -DUSE_CLUSTER_UNIT -DCLUSTER_R4_ROUTE_POLICY_UNIT \
		-Dcluster_gcs_block_r4_requester_count=cluster_gcs_block_r4_requester_count_unused_test \
		-ffunction-sections -fdata-sections -c $< -o $@

test_cluster_normal_cold_scn.inc: $(top_srcdir)/src/backend/cluster/cluster_scn.c Makefile
	awk '/^scn_time_cmp\(/ { print "int"; emit=1; count++ } emit { print } /^}/ { emit=0 } END { if (count != 1) exit 1 }' $(filter %.c,$^) > $@.tmp
	mv $@.tmp $@

test_cluster_normal_cold_capture.inc: $(top_srcdir)/src/backend/access/transam/xlogrecovery.c Makefile
	@awk '/Capture the actual own WAL record/ { arm=1 } arm && /^\t\tif \(wasShutdown\)/ { emit=1; starts++ } \
		emit && /^#endif/ { done=1; exit } emit { print } END { if (!done || starts != 1) exit 1 }' $< > $@

test_cluster_normal_cold_prepare.inc: $(top_srcdir)/src/backend/access/transam/xlog.c Makefile
	@awk '/^StartupXLOG\(/ { fn=1 } fn && /TransactionId \*startup_prepared_xids = NULL;/ { print "{"; emit=1; starts++ } \
		emit && /^#else/ { done=1; exit } emit { print } END { if (!done || starts != 1) exit 1 }' $< > $@

test_cluster_normal_cold_postjobs.inc: $(top_srcdir)/src/backend/access/transam/xlog.c Makefile
	@awk '/^StartupXLOG\(/ { fn=1 } fn && /PGRAC MODIFICATIONS \(spec-4.8 D1\): resolve crash-left/ { print "/*"; emit=1; starts++ } \
		emit && /^#endif/ { done=1; exit } emit { print } END { if (!done || starts != 1) exit 1 }' $< > $@

# PGRAC: compile the actual observation predicate behind the semantic caller;
# fixture values are external inputs, never a hand-copied liveness decision.
test_cluster_stop_membership_observation.inc: $(top_srcdir)/src/backend/cluster/cluster_reconfig.c Makefile
	@awk '/^cluster_reconfig_r4_membership_observations_current\(/ { emit=1; starts++; print "static bool" } \
		emit { print } emit && /^}/ { done=1; exit } \
		END { if (!done || starts != 1) exit 1 }' $< > $@

test_cluster_r4_activation_fsm: test_cluster_r4_activation_fsm.c unit_test.h test_cluster_first_open.h test_cluster_serving_admission.h test_cluster_sample_ack_handoff.h test_cluster_clean_restart_formation.h test_cluster_commit_carrier.h test_cluster_normal_cold_scn.inc \
		test_cluster_terminal_peer.inc \
		test_cluster_stop_membership_observation.inc \
		test_cluster_normal_cold_startup.h test_cluster_normal_cold_capture.inc \
		test_cluster_normal_cold_prepare.inc test_cluster_normal_cold_postjobs.inc test_cluster_hw_complete_tail.inc \
		test_cluster_normal_cold_runtime.h $(CLUSTER_UNDO_BLOCK0_RESIDENT_O) \
		cluster_r4_open_route_test_stubs.h $(CLUSTER_R4_OPEN_ROUTE_TEST_O) \
		$(CLUSTER_SEMANTIC_ACTIVATION_C) $(CLUSTER_SEMANTIC_ACTIVATION_H) \
		$(CLUSTER_VERSION_O) $(CLUSTER_UNDO_BLOCK0_O) $(CLUSTER_REPLACEMENT_EPISODE_O) \
		$(CLUSTER_REPLACEMENT_WIRE_O) $(CLUSTER_EPOCH_BALLOT_O) \
		$(CLUSTER_UNDO_ROOT_DESCRIPTOR_O) $(top_builddir)/src/backend/cluster/cluster_wal_claim.o
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) $(CLUSTER_UNDO_BLOCK0_O) $(CLUSTER_REPLACEMENT_EPISODE_O) \
		$(CLUSTER_REPLACEMENT_WIRE_O) $(CLUSTER_EPOCH_BALLOT_O) \
		$(CLUSTER_UNDO_ROOT_DESCRIPTOR_O) $(CLUSTER_R4_OPEN_ROUTE_TEST_O) \
		$(top_builddir)/src/backend/cluster/cluster_wal_claim.o \
		$(CLUSTER_UNDO_BLOCK0_RESIDENT_O) \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) \
		$(CLUSTER_UNIT_CRYPTOHASH_O) $(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) $(LDFLAGS) -lssl -lcrypto -o $@

# Pass the actual semantic stop identity to the isolated stop-controller fixture.
.PHONY: check_stop_open_ack_retry
check: check_stop_open_ack_retry
check_stop_open_ack_retry: test_cluster_r4_activation_fsm test_cluster_normal_stop
	@set -e; input=$$(mktemp ./stop-open-ack.XXXXXX); trap 'rm -f "$$input"' 0; \
	for vote in stable odd; do \
		./test_cluster_r4_activation_fsm --stop-open-ack-$$vote "$$input"; \
		./test_cluster_normal_stop --finish-stop-open-ack "$$input"; \
		echo "# OPEN ACK admitted, gate open, RELEASE sealed, QVOTEC cleared ($$vote)"; \
	done; echo "ok - retained OPEN ACK reaches normal-stop seal"

# Stage 8 R4 D6 lifecycle/store RED tranche: link the real heap HOT lifecycle,
# index-handler ownership switch, executor buffer-slot implementation and heap
# tuple copy.  Function sections keep this intermediate tranche independent of
# unrelated backend duties; the real scratch-evaluator tranche is separate.
# USE_CLUSTER_UNIT exposes only the two backend-private product seams here.
CLUSTER_R4_HOT_HEAPAM_TEST_O = test_cluster_r4_hot_heapam_product.o
CLUSTER_R4_HOT_HANDLER_TEST_O = test_cluster_r4_hot_handler_product.o
CLUSTER_R4_HOT_VIS_TEST_O = test_cluster_r4_hot_visibility_product.o
CLUSTER_R4_EXEC_TUPLES_TEST_O = test_cluster_r4_exec_tuples_product.o
CLUSTER_R4_HEAPTUPLE_TEST_O = test_cluster_r4_heaptuple_product.o
CLUSTER_HOT_PRUNE_TEST_O = test_cluster_hot_prune_product.o
CLUSTER_HOT_BUFPAGE_TEST_O = test_cluster_hot_bufpage_product.o
CLUSTER_HOT_HORIZON_O = $(top_builddir)/src/backend/cluster/cluster_undo_horizon.o

$(CLUSTER_HOT_PRUNE_TEST_O): $(top_srcdir)/src/backend/access/heap/pruneheap.c Makefile
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections \
		-Dcluster_space_relation_get_identity=ut_prune_get_identity -c $< -o $@

$(CLUSTER_HOT_BUFPAGE_TEST_O): $(top_srcdir)/src/backend/storage/page/bufpage.c
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections -c $< -o $@

# PGRAC: full production page verifier, retaining real page and payload CRCs.
test_cluster_space_page_verify: test_cluster_space_page_verify.c unit_test.h \
		$(CLUSTER_HOT_BUFPAGE_TEST_O) $(CLUSTER_UNIT_PORT_LIBS) \
		$(top_builddir)/src/backend/storage/page/checksum.o \
		$(top_builddir)/src/common/libpgcommon_srv.a
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_HOT_BUFPAGE_TEST_O) \
		$(top_builddir)/src/backend/storage/page/checksum.o \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) -o $@

$(CLUSTER_R4_HOT_HEAPAM_TEST_O): $(top_srcdir)/src/backend/access/heap/heapam.c
	$(CC) $(CFLAGS) $(CPPFLAGS) -DUSE_CLUSTER_UNIT -ffunction-sections -fdata-sections \
		-c $< -o $@

$(CLUSTER_R4_HOT_HANDLER_TEST_O): $(top_srcdir)/src/backend/access/heap/heapam_handler.c
	$(CC) $(CFLAGS) $(CPPFLAGS) -DUSE_CLUSTER_UNIT -ffunction-sections -fdata-sections \
		-c $< -o $@

$(CLUSTER_R4_HOT_VIS_TEST_O): $(top_srcdir)/src/backend/access/heap/heapam_visibility.c
	$(CC) $(CFLAGS) $(CPPFLAGS) -DUSE_CLUSTER_UNIT \
		-DCLUSTER_R4_VISIBILITY_EXTERNAL_HINT_STUB \
		-ffunction-sections -fdata-sections \
		-c $< -o $@

$(CLUSTER_R4_EXEC_TUPLES_TEST_O): $(top_srcdir)/src/backend/executor/execTuples.c
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections -c $< -o $@

$(CLUSTER_R4_HEAPTUPLE_TEST_O): $(top_srcdir)/src/backend/access/common/heaptuple.c
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections -c $< -o $@

test_cluster_heap_inplace_consumer.inc: $(top_srcdir)/src/backend/access/index/genam.c Makefile
	awk '/^typedef struct SysInplaceUpdateState/ { emit=1; type=1; types++ } \
	     type { print; if (/^} SysInplaceUpdateState;/) emit=type=0; next } \
	     /^systable_inplace_update_release\(/ { print "static void"; emit=1; release++ } \
	     /^systable_inplace_update_begin\(/ { print "void"; emit=1; begin++ } \
	     /^systable_inplace_update_finish\(/ { print "void"; emit=1; finish++ } \
	     /^systable_inplace_update_cancel\(/ { print "void"; emit=1; cancel++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (begin != 1 || finish != 1 || cancel != 1 || release > 1 || types != release) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_heap_inplace_lock.inc: $(top_srcdir)/src/backend/access/heap/heapam.c Makefile
	awk '/^heap_inplace_rebind\(/ { print "static bool"; emit=1; rebind++ } \
	     /^heap_inplace_lock\(/ { print "bool"; emit=1; lock++ } \
	     /^heap_inplace_unlock\(/ { print "void"; emit=1; unlock++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (lock != 1 || unlock != 1 || rebind > 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_heap_inplace: test_cluster_heap_inplace.c unit_test.h test_cluster_heap_inplace_consumer.inc test_cluster_heap_inplace_lock.inc $(CLUSTER_HOT_BUFPAGE_TEST_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections $< \
		$(CLUSTER_HOT_BUFPAGE_TEST_O) $(R4_RUNTIME_VIS_TEST_DEAD_STRIP) \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# PGRAC: run the actual native WAL-first inplace publisher, not a copied model.
test_cluster_heap_inplace_version.inc: $(top_srcdir)/src/backend/access/heap/heapam.c Makefile
	awk '/^heap_inplace_update_and_unlock\(/ { print "void"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } END { if (found != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_heap_inplace_legacy_version.inc: $(top_srcdir)/src/backend/access/heap/heapam.c Makefile
	awk '/^heap_inplace_update\(/ { print "void"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } END { if (found != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_inplace_itemptr_product.o: $(top_srcdir)/src/backend/storage/page/itemptr.c
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections -c $< -o $@

test_cluster_heap_inplace_version: test_cluster_heap_inplace_version.c unit_test.h \
		test_cluster_heap_inplace_version.inc test_cluster_heap_inplace_legacy_version.inc \
		test_cluster_space_bufpage_product.o \
		test_cluster_space_producer_product.o test_cluster_space_storage_product.o \
		test_cluster_inplace_itemptr_product.o \
		test_cluster_page_wal_product.o test_cluster_page_data_stable.o \
		$(top_builddir)/src/backend/storage/lmgr/s_lock.o \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< test_cluster_space_bufpage_product.o \
		test_cluster_space_producer_product.o test_cluster_space_storage_product.o \
		test_cluster_inplace_itemptr_product.o \
		test_cluster_page_wal_product.o test_cluster_page_data_stable.o \
		$(top_builddir)/src/backend/storage/lmgr/s_lock.o \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) -lm -o $@

test_cluster_heap_epq_consumer.inc: $(top_srcdir)/src/backend/access/heap/heapam_handler.c Makefile
	awk '/^heapam_tuple_lock\(/ { print "static TM_Result"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } END { if (found != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_heap_fetch_consumer.inc: $(top_srcdir)/src/backend/access/heap/heapam.c Makefile
	awk '/^heap_fetch_internal\(/ { print "static bool"; emit=1; found++ } \
	     /^(heap_fetch|cluster_heap_fetch_waitable|cluster_heap_fetch_owned)\(/ { print "bool"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } END { if (found != 4) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_heap_lock_dispatch.inc: $(top_srcdir)/src/backend/access/heap/heapam.c Makefile
	awk '/^heap_lock_tuple_internal\(/ { in_lock=1 } \
	     in_lock && !found && /if \(mode == LockTupleKeyShare/ { emit=1; found++ } \
	     emit { print } emit && /result = HeapTupleSatisfiesUpdateForWriter/ { emit=0; complete++ } \
	     /^}/ { in_lock=0 } END { if (found != 1 || complete != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_heap_lock_output.inc: $(top_srcdir)/src/backend/access/heap/heapam.c Makefile
	awk '/^heap_lock_tuple(_internal)?\(/ { in_lock=1 } \
	     in_lock && /^out_locked:/ { emit=1; found++ } \
	     emit && /if \(BufferIsValid\(vmbuffer\)\)/ { emit=0; done++ } \
	     emit { print } /^}/ { in_lock=0 } \
	     END { if (found != 1 || done != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_heap_lock_reacquire.inc: $(top_srcdir)/src/backend/access/heap/heapam.c Makefile
	awk '/^heap_lock_tuple_internal\(/ { in_lock=1 } \
	     in_lock && !found && /follow_result = heap_lock_updated_tuple_authoritative/ { ready=1 } \
	     ready && /(LockBuffer\(\*buffer, BUFFER_LOCK_EXCLUSIVE\)|heap_lock_tuple_buffer\()/ { emit=1; found++ } \
	     emit && /if \(xmax_infomask_changed/ { emit=0; ready=0; done++ } \
	     emit { print } /^}/ { in_lock=0 } \
	     END { if (found != 1 || done != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_heap_lock_rebind.inc: $(top_srcdir)/src/backend/access/heap/heapam.c Makefile
	awk '/^cluster_heap_rebind_locked_tuple\(/ { print "void"; emit=1; found++ } \
	     /^heap_lock_tuple_buffer\(/ { print "static void"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } END { if (found != 2) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_heap_lock_self.inc: $(top_srcdir)/src/backend/access/heap/heapam.c Makefile
	awk '/^heap_lock_tuple_internal\(/ { in_lock=1 } \
	     in_lock && /^[[:space:]]*cluster_xwait_remote = cluster_xwait_has_remote_evidence/ { print "#ifdef USE_PGRAC_CLUSTER"; emit=1; found++ } \
	     emit && /^[[:space:]]*require_sleep = true;/ { emit=0; done++ } \
	     emit { print } /^}/ { in_lock=0 } END { if (found != 1 || done != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_heap_lock_strength.inc: $(top_srcdir)/src/backend/access/heap/heapam.c Makefile
	awk '/^static const int MultiXactStatusLock/ { emit=1; found++ } \
	     emit { print } emit && /^};/ { emit=0; done++ } \
	     /^#define TUPLOCK_from_mxstatus/ { print; getline; print; macro++ } \
	     END { if (found != 1 || done != 1 || macro != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_heap_scan_lifetime.inc: $(top_srcdir)/src/backend/access/heap/heapam.c Makefile
	awk '/^(heapgetpage|heap_rescan)\(/ { print "void"; emit=1; found++ } \
	     /^(initscan|heapgettup_pagemode|heapgettup)\(/ { print "static void"; emit=1; found++ } \
	     /^(heapgettup_start_page|heapgettup_continue_page)\(/ { print "static Page"; emit=1; found++ } \
	     /^(heap_getnextslot|heap_getnextslot_tidrange)\(/ { print "bool"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } END { if (found != 9) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_heap_scan_consumers.inc: $(top_srcdir)/src/backend/access/heap/heapam_handler.c Makefile
	awk '/^(heapam_scan_bitmap_next_block|heapam_scan_bitmap_next_tuple|heapam_scan_sample_next_tuple|SampleHeapTupleVisible)\(/ { print "static bool"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } END { if (found != 4) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_heap_snapshot_consumer.inc: $(top_srcdir)/src/backend/access/heap/heapam_handler.c Makefile
	awk '/^heapam_tuple_satisfies_snapshot\(/ { print "static bool"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } END { if (found != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_heap_index_recheck.inc: $(top_srcdir)/src/backend/access/heap/heapam_handler.c Makefile
	awk '/^heapam_index_build_range_scan\(/ { in_scan=1 } \
	     in_scan && /^[[:space:]]*recheck:/ { ready=1 } \
	     ready && /LockBuffer\(hscan->rs_cbuf, BUFFER_LOCK_SHARE\)/ { emit=1; found++ } \
	     emit && /switch \(HeapTupleSatisfiesVacuum/ { emit=0; ready=0; done++ } \
	     emit { print } /^}/ { in_scan=0 } END { if (found != 1 || done != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_heap_index_recapture.inc: $(top_srcdir)/src/backend/access/heap/heapam_handler.c Makefile
	awk '/^heapam_index_build_range_scan\(/ { in_scan=1 } \
	     in_scan && /indexIt = tupleIsAlive = false/ { ready=1; next } \
	     ready && !emit && /^[[:space:]]*}/ { emit=1; found++; next } \
	     emit { print } emit && /LockBuffer\(hscan->rs_cbuf, BUFFER_LOCK_UNLOCK\)/ { emit=0; ready=0; done++ } \
	     /^}/ { in_scan=0 } END { if (found != 1 || done != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_heap_copy_entry.inc: $(top_srcdir)/src/backend/access/heap/heapam_handler.c Makefile
	awk '/^heapam_relation_copy_for_cluster\(/ { in_copy=1 } \
	     in_copy && /^[[:space:]]*tuple = ExecFetchSlotHeapTuple/ { emit=1; found++ } \
	     emit && /switch \(HeapTupleSatisfiesVacuum/ { emit=0; done++ } \
	     emit { print } /^}/ { in_copy=0 } END { if (found != 1 || done != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_heap_copy_exit.inc: $(top_srcdir)/src/backend/access/heap/heapam_handler.c Makefile
	awk '/^heapam_relation_copy_for_cluster\(/ { in_copy=1 } \
	     in_copy && /isdead = false; \/\* keep compiler quiet/ { ready=1; next } \
	     ready && !emit && /^[[:space:]]*}/ { emit=1; found++; next } \
	     emit && /^[[:space:]]*if \(isdead\)/ { emit=0; ready=0; done++ } \
	     emit { print } /^}/ { in_copy=0 } END { if (found != 1 || done != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_index_exhaustion.inc: $(top_srcdir)/src/backend/access/index/indexam.c Makefile
	awk '/^index_getnext_slot\(/ { print "bool"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } END { if (found != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_heap_epq_wait: test_cluster_heap_epq_wait.c unit_test.h test_cluster_heap_maintenance_policy.inc test_cluster_heap_epq_consumer.inc test_cluster_heap_fetch_consumer.inc test_cluster_heap_lock_dispatch.inc test_cluster_heap_lock_output.inc test_cluster_heap_lock_reacquire.inc test_cluster_heap_lock_rebind.inc test_cluster_heap_lock_self.inc test_cluster_heap_lock_strength.inc test_cluster_heap_scan_lifetime.inc test_cluster_heap_scan_consumers.inc test_cluster_heap_snapshot_consumer.inc test_cluster_heap_index_recheck.inc test_cluster_heap_index_recapture.inc test_cluster_heap_copy_entry.inc test_cluster_heap_copy_exit.inc test_cluster_index_exhaustion.inc $(CLUSTER_HOT_BUFPAGE_TEST_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections $< \
		$(CLUSTER_HOT_BUFPAGE_TEST_O) $(R4_RUNTIME_VIS_TEST_DEAD_STRIP) \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# Compile the actual backend branch, not the unit-only reachability seam.
test_cluster_r4_hot_reachability.inc: $(top_srcdir)/src/backend/access/heap/heapam.c Makefile
	awk '/^heap_hot_r4_target_reachable\(void\)/ { print "static bool"; emit=1; found++ } \
	     emit { print } emit && /^}/ { emit=0; done++ } \
	     END { if (found != 1 || done != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_r4_production_reachability: test_cluster_r4_production_reachability.c unit_test.h test_cluster_r4_hot_reachability.inc
	$(CC) $(CFLAGS) $(CPPFLAGS) $< -o $@

test_cluster_heap_update_temp_lock.inc: $(top_srcdir)/src/backend/access/heap/heapam.c Makefile
	awk '/^cluster_heap_resume_update_undo_record_exact\(/ { print "static bool"; emit=1; phase++ } \
	     /^cluster_heap_lock_update_predecessor\(/ { print "static TM_Result"; emit=1; found++ } \
	     emit { print } emit && /^}/ { emit=0; done++ } \
	     END { if (found != 1 || phase != 1 || done != 2) exit 1; \
	           print "#define PREPARE_RESUME_HAS_PHASE 1" }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_heap_update_toast_resume.inc: $(top_srcdir)/src/backend/access/heap/heapam.c Makefile
	awk '/^heap_update\(/ { in_update=1 } \
	     in_update && /heaptup = heap_toast_insert_or_update/ { after_toast=1 } \
	     after_toast && /if \(resume_update_receipt/ { emit=1; found++ } \
	     emit && /^#endif/ { emit=0; after_toast=0; done++ } emit { print } \
	     /^}/ { in_update=0 } END { if (found != 1 || done != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_heap_update_temp_consumer.inc: $(top_srcdir)/src/backend/access/heap/heapam.c Makefile
	awk '/^heap_update\(/ { in_update=1 } in_update && /^\tif \(\(need_toast \|\| newtupsize > pagefree\) && !old_tuple_temp_locked/ { emit=1; found++ } \
	     emit && /^#endif/ { emit=0; done++ } emit { print } \
	     /^}/ { in_update=0 } END { if (found != 1 || done != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_heap_lock_return_receipt.inc: $(top_srcdir)/src/backend/access/heap/heapam.c Makefile
	awk '/^heap_lock_tuple_internal\(/ { in_lock=1 } \
	     in_lock && /^out_unlocked:/ { tail=1 } \
	     tail && /if \(undo_receipt.magic/ { print "#ifdef USE_PGRAC_CLUSTER"; emit=1; found++ } \
	     emit { print } emit && /^#endif/ { emit=0; tail=0 } \
	     /^}/ { in_lock=0 } END { if (found != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_heap_update_successor_header.inc: $(top_srcdir)/src/backend/access/heap/heapam.c Makefile
	awk '/^heap_update\(/ { in_update=1 } \
	     in_update && /And also prepare an Xmax value for the new copy/ { planner=1 } \
	     planner && /^#ifdef USE_PGRAC_CLUSTER/ { emit=1; planner=0; found++ } \
	     emit { print } emit && /HeapTupleHeaderSetXmax\(newtup->t_data, xmax_new_tuple\)/ { emit=0; done++ } \
	     /^}/ { in_update=0 } END { if (found != 1 || done != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_heap_update_reacquire.inc: $(top_srcdir)/src/backend/access/heap/heapam.c Makefile
	awk '/^heap_update\(/ { in_update=1 } \
	     in_update && /^l_pgrac_reacquire:/ { print "if (true) { /* fixture selects the allocation arm */"; emit=1; found++ } \
	     emit && /We.re about to do the actual update/ { done++; emit=0; pending="" } \
	     emit { if ($$0 ~ /^\t\/\*$$/) { pending=$$0; next } \
	            if (pending != "") { print pending; pending="" } print } \
	     /^}/ { in_update=0 } END { if (found != 1 || done != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

# The real unlocked consumers include capture, unlock, use and matching free.
test_cluster_heap_delete_owned.inc: $(top_srcdir)/src/backend/access/heap/heapam.c Makefile
	awk '/^heap_delete\(/ { in_fn=1 } \
	     in_fn && /if \(cluster_heap_read_needs_copy\(relation\)\)/ { print "#ifdef USE_PGRAC_CLUSTER"; emit=1; found++ } \
	     emit { print } emit && /heap_freetuple\(unlocked_tuple\)/ { emit=0; done++ } \
	     /^}/ { in_fn=0 } END { if (found != 1 || done != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_heap_update_owned.inc: $(top_srcdir)/src/backend/access/heap/heapam.c Makefile
	awk '/^heap_update\(/ { in_fn=1 } \
	     in_fn && /if \(cluster_heap_read_needs_copy\(relation\)\)/ { print "#ifdef USE_PGRAC_CLUSTER"; emit=1; found++ } \
	     emit { print } emit && /heap_freetuple\(unlocked_old_tuple\)/ { emit=0; done++ } \
	     /^}/ { in_fn=0 } END { if (found != 1 || done != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_heap_toast_capture.inc: $(top_srcdir)/src/backend/access/heap/heapam.c Makefile
	awk '/^heap_update\(/ { in_fn=1 } \
	     in_fn && /if \(need_toast && cluster_heap_read_needs_copy\(relation\)\)/ { print "#ifdef USE_PGRAC_CLUSTER"; emit=1; found++ } \
	     emit { print } emit && /LockBuffer\(buffer, BUFFER_LOCK_UNLOCK\)/ { emit=0; done++ } \
	     /^}/ { in_fn=0 } END { if (found != 1 || done != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_heap_toast_consume.inc: $(top_srcdir)/src/backend/access/heap/heapam.c Makefile
	awk '/^heap_update\(/ { in_fn=1 } \
	     in_fn && /heaptup = heap_toast_insert_or_update\(/ { emit=1; found++ } \
	     emit { print } emit && /newtupsize = MAXALIGN\(heaptup->t_len\)/ { emit=0; done++ } \
	     /^}/ { in_fn=0 } END { if (found != 1 || done != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_heap_dml_lifetime: test_cluster_heap_dml_lifetime.c unit_test.h \
		test_cluster_heap_lock_rebind.inc test_cluster_heap_update_reacquire.inc \
		test_cluster_heap_delete_owned.inc test_cluster_heap_update_owned.inc \
		test_cluster_heap_toast_capture.inc test_cluster_heap_toast_consume.inc \
		$(CLUSTER_HOT_BUFPAGE_TEST_O) $(CLUSTER_R4_HEAPTUPLE_TEST_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections $< \
		$(CLUSTER_HOT_BUFPAGE_TEST_O) $(CLUSTER_R4_HEAPTUPLE_TEST_O) $(R4_RUNTIME_VIS_TEST_DEAD_STRIP) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# PGRAC: execute the actual prepare decision body; services are fixture seams.
test_cluster_heap_prepare_diagnostic.inc: $(top_srcdir)/src/backend/access/heap/heapam.c Makefile
	awk '/^typedef enum ClusterHeapPreparedUndoResult/ { emit=1 } \
	     /^cluster_heap_itl_prepare_prepared_undo\(/ { print "static ClusterHeapPreparedUndoResult"; emit=1; found++ } \
	     emit { print } emit && /^} ClusterHeapPreparedUndoResult;/ { emit=0 } \
	     emit && /const char \*\*refusal_reason/ { diagnostic=1 } \
	     emit && /uint64 \*capacity_wait_deadline_us/ { capacity_wait=1 } \
	     emit && /^}/ { emit=0; done++ } \
	     END { if (found != 1 || done != 1) exit 1; \
	           if (diagnostic) print "#define PREPARE_HAS_DIAGNOSTIC 1"; \
	           if (capacity_wait) print "#define PREPARE_HAS_CAPACITY_WAIT 1" }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_heap_prepare_diagnostic: test_cluster_heap_prepare_diagnostic.c unit_test.h test_cluster_heap_prepare_diagnostic.inc cluster_unit_port_stubs.o
	$(CC) $(CFLAGS) $(CPPFLAGS) $< cluster_unit_port_stubs.o -o $@

# PGRAC: actual unlocked UPDATE child-intent decision, including refusal.
test_cluster_heap_update_child_retry.inc: $(top_srcdir)/src/backend/access/heap/heapam.c Makefile
	awk '/if \(ctrc_target_mismatch && \(ctrc_failure_bits/ { emit=1; found++ } \
	     emit && /if \(ctrc_prepare_only && !ctrc_target_mismatch\)/ { emit=0; done++ } \
	     emit { print } END { if (found != 1 || done != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

# Execute the actual UPDATE hint decision and its final page-version stamp.
test_cluster_heap_update_hint_select.inc: $(top_srcdir)/src/backend/access/heap/heapam.c Makefile
	awk '/^heap_update\(/ { in_update=1 } \
	     in_update && /^[[:space:]]use_hot_update = false;/ { emit=1; found++ } \
	     emit { print } emit && /&old_key_copied\);/ { emit=0; done++ } \
	     /^}/ { in_update=0 } END { if (found != 1 || done != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_heap_update_hint_stamp.inc: $(top_srcdir)/src/backend/access/heap/heapam.c Makefile
	awk '/^heap_update\(/ { in_update=1 } \
	     in_update && /^\tif \(cluster_page_versioned\)$$/ { collect=1; chunk="" } \
	     collect { chunk=chunk $$0 "\n" } \
	     collect && /^\t}$$/ { collect=0; if (chunk ~ /heap update page version changed after receipt APPLY/) { printf "%s", chunk; found++ } } \
	     /^}/ { in_update=0 } END { if (found != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_heap_update_temp_lock: test_cluster_heap_update_temp_lock.c unit_test.h test_cluster_heap_update_temp_lock.inc test_cluster_heap_update_temp_consumer.inc test_cluster_heap_lock_return_receipt.inc test_cluster_heap_update_successor_header.inc test_cluster_heap_update_toast_resume.inc test_cluster_heap_update_child_retry.inc \
		test_cluster_heap_update_hint_select.inc test_cluster_heap_update_hint_stamp.inc \
		test_cluster_space_producer_product.o
	$(CC) $(CFLAGS) $(CPPFLAGS) $< test_cluster_space_producer_product.o \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) -o $@

test_cluster_r4_lock_order: test_cluster_r4_lock_order.c unit_test.h \
		cluster_snapshot_test_stubs.h \
		test_cluster_space_producer_product.o test_cluster_space_storage_product.o \
		cluster_r4_activation_test_stubs.h \
		$(CLUSTER_SEMANTIC_ACTIVATION_C) $(CLUSTER_SEMANTIC_ACTIVATION_H) \
		$(CLUSTER_UNDO_ROOT_DESCRIPTOR_O) \
		$(CLUSTER_VERSION_O) $(CLUSTER_UNDO_BLOCK0_O) $(CLUSTER_CR_APPLY_O) \
		$(CLUSTER_R4_HOT_HEAPAM_TEST_O) $(CLUSTER_R4_HOT_HANDLER_TEST_O) \
		$(CLUSTER_R4_HOT_VIS_TEST_O) $(CLUSTER_R4_EXEC_TUPLES_TEST_O) \
		$(CLUSTER_R4_HEAPTUPLE_TEST_O) $(CLUSTER_WRITER_CHAIN_O) $(CLUSTER_VIS_VERDICT_O) \
		$(CLUSTER_HOT_PRUNE_TEST_O) $(CLUSTER_HOT_BUFPAGE_TEST_O) $(CLUSTER_HOT_HORIZON_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections $< \
		$(CLUSTER_UNDO_ROOT_DESCRIPTOR_O) \
		$(CLUSTER_VERSION_O) $(CLUSTER_UNDO_BLOCK0_O) $(CLUSTER_CR_APPLY_O) \
		$(CLUSTER_R4_HOT_HEAPAM_TEST_O) $(CLUSTER_R4_HOT_HANDLER_TEST_O) \
		$(CLUSTER_R4_HOT_VIS_TEST_O) $(CLUSTER_R4_EXEC_TUPLES_TEST_O) \
		$(CLUSTER_R4_HEAPTUPLE_TEST_O) $(CLUSTER_WRITER_CHAIN_O) $(CLUSTER_VIS_VERDICT_O) \
		$(CLUSTER_HOT_PRUNE_TEST_O) $(CLUSTER_HOT_BUFPAGE_TEST_O) $(CLUSTER_HOT_HORIZON_O) \
		test_cluster_space_producer_product.o test_cluster_space_storage_product.o \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) \
		$(CLUSTER_UNIT_CRYPTOHASH_O) $(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) $(LDFLAGS) $(filter -lssl -lcrypto,$(LIBS)) -o $@

# PGRAC: keep the real terminal-only resolver in the ITL capacity consumer
# test. Origin responses and TX wakeups are controlled by the fixture.
test_cluster_r4_itl_capacity: test_cluster_r4_itl_capacity.c test_cluster_r4_lock_order.c \
		unit_test.h cluster_r4_activation_test_stubs.h \
		$(CLUSTER_SEMANTIC_ACTIVATION_C) $(CLUSTER_SEMANTIC_ACTIVATION_H) \
		$(CLUSTER_R4_MULTI_RESOLVE_TEST_O) $(CLUSTER_R4_HOT_HEAPAM_TEST_O) \
		$(CLUSTER_HOT_BUFPAGE_TEST_O) $(CLUSTER_UNDO_ROOT_DESCRIPTOR_O) \
		$(CLUSTER_VERSION_O) $(CLUSTER_UNDO_BLOCK0_O) $(CLUSTER_CR_APPLY_O) \
		$(CLUSTER_VIS_VERDICT_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections $< \
		$(CLUSTER_R4_MULTI_RESOLVE_TEST_O) $(CLUSTER_R4_HOT_HEAPAM_TEST_O) \
		$(CLUSTER_HOT_BUFPAGE_TEST_O) $(CLUSTER_UNDO_ROOT_DESCRIPTOR_O) \
		$(CLUSTER_VERSION_O) $(CLUSTER_UNDO_BLOCK0_O) $(CLUSTER_CR_APPLY_O) \
		$(CLUSTER_VIS_VERDICT_O) $(R4_RUNTIME_VIS_TEST_DEAD_STRIP) \
		$(CLUSTER_UNIT_CRYPTOHASH_O) $(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) $(LDFLAGS) $(filter -lssl -lcrypto,$(LIBS)) -o $@

# Unit37 final receipt: execute the real exact-ref resolver body on its
# peer-origin memo-hit path.  All overlay, wire, native-CLOG and durable
# alternatives are fixture traps and must remain unreachable.
CLUSTER_R4_SCRATCH_RESOLVER_TEST_O = test_cluster_r4_scratch_resolver_product.o

# Run the unchanged production widening and coverage predicates in the
# resolver fixture; only the adopted CLOG and lock boundaries are scripted.
test_cluster_native_prehistory_proof.inc: \
		$(top_srcdir)/src/backend/cluster/cluster_xid_stripe.c \
		$(top_srcdir)/src/backend/cluster/cluster_xid_prehistory.c
	awk '/^cluster_xid_widen\(/ { print "FullTransactionId"; emit=1; n++ } \
	     /^cluster_xid_native_prehistory_provable_full\(/ { print "bool"; emit=1; n++ } \
	     emit { print } /^}/ { emit=0 } END { if (n != 2) exit 1 }' $^ > $@.tmp
	mv $@.tmp $@

# Exact production gate body; the receiving fixture traps construction and
# links the real MVCC caller/ref resolver for the NOT_APPLICABLE continuation.
test_cluster_cr_mvcc_gate.inc: $(top_srcdir)/src/backend/cluster/cluster_cr.c
	(echo 'ClusterCrVerdict'; sed -n '/^cluster_cr_satisfies_mvcc(HeapTuple/,/^static ClusterCrVerdict/p' $< | sed '$$d') > $@

test_cluster_cr_mvcc_origin: test_cluster_cr_mvcc_origin.c test_cluster_cr_mvcc_gate.inc \
		test_cluster_native_prehistory_proof.inc \
		cluster_snapshot_test_stubs.h \
		test_cluster_r4_scratch_resolver.c unit_test.h \
		$(top_srcdir)/src/backend/cluster/cluster_uba.c \
		$(top_srcdir)/src/backend/cluster/cluster_itl_cleanout.c \
		$(top_srcdir)/src/backend/cluster/cluster_tt_status_hint.c \
		$(CLUSTER_R4_SCRATCH_RESOLVER_TEST_O) $(CLUSTER_VIS_VERDICT_O) \
		$(CLUSTER_R4_HOT_VIS_TEST_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections $< \
		$(CLUSTER_R4_SCRATCH_RESOLVER_TEST_O) $(CLUSTER_VIS_VERDICT_O) \
		$(CLUSTER_R4_HOT_VIS_TEST_O) $(R4_RUNTIME_VIS_TEST_DEAD_STRIP) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

$(CLUSTER_R4_SCRATCH_RESOLVER_TEST_O): \
		$(top_srcdir)/src/backend/cluster/cluster_visibility_resolve.c
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections \
		-DCLUSTER_CTRC_UNIT_TEST=1 -c $< -o $@

# Real FULL/SELF evaluator and original raw/combo CID getters; origin I/O is fixture-owned.
TESTS += test_cluster_scratch_self
all: test_cluster_scratch_self
test_cluster_scratch_self: test_cluster_scratch_self.c test_cluster_r4_scratch_resolver.c \
        test_cluster_native_prehistory_proof.inc cluster_snapshot_test_stubs.h unit_test.h \
        $(top_srcdir)/src/backend/utils/time/combocid.c \
        $(top_srcdir)/src/backend/cluster/cluster_uba.c \
        $(CLUSTER_R4_SCRATCH_RESOLVER_TEST_O) $(CLUSTER_VIS_VERDICT_O) $(CLUSTER_R4_HOT_VIS_TEST_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections $< \
        $(CLUSTER_R4_SCRATCH_RESOLVER_TEST_O) $(CLUSTER_VIS_VERDICT_O) $(CLUSTER_R4_HOT_VIS_TEST_O) \
        $(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(top_builddir)/src/common/libpgcommon_srv.a \
        $(CLUSTER_UNIT_PORT_LIBS) -o $@

test_cluster_r4_scratch_resolver: test_cluster_r4_scratch_resolver.c unit_test.h \
		test_cluster_native_prehistory_proof.inc \
		cluster_snapshot_test_stubs.h \
		$(top_srcdir)/src/backend/cluster/cluster_tt_status_hint.c \
		$(CLUSTER_R4_SCRATCH_RESOLVER_TEST_O) $(CLUSTER_VIS_VERDICT_O) \
		$(CLUSTER_R4_HOT_VIS_TEST_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections $< \
		$(CLUSTER_R4_SCRATCH_RESOLVER_TEST_O) $(CLUSTER_VIS_VERDICT_O) \
		$(CLUSTER_R4_HOT_VIS_TEST_O) \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-3.7 D12: test_cluster_undo_record — 12 encode/decode round-trip
# tests for UndoRecordHeader + 4 payloads + slot dir addressing.
test_cluster_undo_ctrc_product.o: $(top_srcdir)/src/backend/cluster/cluster_terminal_ref_census.c \
		$(top_srcdir)/src/include/cluster/cluster_terminal_ref_census.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections \
		-DCLUSTER_CTRC_UNIT_TEST=1 \
		-Dcluster_ctrc_receipt_prepare_shared=undo_ctrc_unavailable_prepare_shared \
		-Dcluster_ctrc_receipt_apply_shared=undo_ctrc_unavailable_apply_shared \
		-Dcluster_ctrc_receipt_retarget_itl_shared=undo_ctrc_unavailable_retarget_shared \
		-Dcluster_ctrc_receipt_cancel_shared=undo_ctrc_unavailable_cancel_shared \
		-c $< -o $@

test_cluster_undo_record: test_cluster_undo_record.c unit_test.h \
		$(top_srcdir)/src/backend/cluster/cluster_undo_retention.c \
		test_cluster_undo_ctrc_product.o \
		$(CLUSTER_UBA_O) \
		../../../src/include/cluster/cluster_undo_record_api.h \
		../../../src/include/cluster/storage/cluster_undo_alloc.h \
		$(CLUSTER_VERSION_O) $(CLUSTER_UNDO_RECORD_TEST_O) $(CLUSTER_UNDO_ALLOC_TEST_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections \
		-DUNDO_RECORD_SOURCE_PATH='"$(abspath $(top_srcdir))/src/backend/cluster/cluster_undo_record.c"' \
		-DUNDO_ALLOC_SOURCE_PATH='"$(abspath $(top_srcdir))/src/backend/cluster/storage/cluster_undo_alloc.c"' \
		-DHEAPAM_SOURCE_PATH='"$(abspath $(top_srcdir))/src/backend/access/heap/heapam.c"' \
		-DUNDO_XLOG_HEADER_PATH='"$(abspath $(top_srcdir))/src/include/cluster/storage/cluster_undo_xlog.h"' \
		-DUNDO_XLOG_SOURCE_PATH='"$(abspath $(top_srcdir))/src/backend/cluster/storage/cluster_undo_xlog.c"' \
		-DTT_SLOT_HEADER_PATH='"$(abspath $(top_srcdir))/src/include/cluster/cluster_tt_slot.h"' \
		$< test_cluster_undo_ctrc_product.o $(CLUSTER_UBA_O) \
		$(CLUSTER_VERSION_O) $(CLUSTER_UNDO_ALLOC_TEST_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) $(CLUSTER_UNDO_TEST_GC_SECTIONS) -o $@

# Link the actual heap final planner, not the USE_CLUSTER_UNIT boundary mocks.
test_cluster_heap_receipt_product.o: test_cluster_heap_receipt_product.c \
		$(top_srcdir)/src/backend/access/heap/heapam.c \
		$(top_srcdir)/src/include/cluster/cluster_terminal_ref_census.h \
		$(top_srcdir)/src/include/cluster/cluster_undo_record_api.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections -c $< -o $@

test_cluster_heap_receipt: test_cluster_heap_receipt.c test_cluster_undo_record.c \
		$(top_srcdir)/src/backend/cluster/cluster_undo_retention.c \
		$(CLUSTER_UBA_O) \
		test_cluster_heap_receipt_product.o $(CLUSTER_HOT_BUFPAGE_TEST_O) \
		test_cluster_undo_ctrc_product.o $(CLUSTER_VERSION_O) $(CLUSTER_UNDO_ALLOC_TEST_O) \
		$(top_srcdir)/src/backend/cluster/cluster_undo_record.c \
		$(top_srcdir)/src/include/cluster/cluster_undo_record_api.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections \
		-DUNDO_RECORD_SOURCE_PATH='"$(abspath $(top_srcdir))/src/backend/cluster/cluster_undo_record.c"' \
		-DUNDO_ALLOC_SOURCE_PATH='"$(abspath $(top_srcdir))/src/backend/cluster/storage/cluster_undo_alloc.c"' \
		-DHEAPAM_SOURCE_PATH='"$(abspath $(top_srcdir))/src/backend/access/heap/heapam.c"' \
		-DUNDO_XLOG_HEADER_PATH='"$(abspath $(top_srcdir))/src/include/cluster/storage/cluster_undo_xlog.h"' \
		-DUNDO_XLOG_SOURCE_PATH='"$(abspath $(top_srcdir))/src/backend/cluster/storage/cluster_undo_xlog.c"' \
		-DTT_SLOT_HEADER_PATH='"$(abspath $(top_srcdir))/src/include/cluster/cluster_tt_slot.h"' \
		$< test_cluster_heap_receipt_product.o $(CLUSTER_HOT_BUFPAGE_TEST_O) $(CLUSTER_UBA_O) \
		test_cluster_undo_ctrc_product.o $(CLUSTER_VERSION_O) $(CLUSTER_UNDO_ALLOC_TEST_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) $(CLUSTER_UNDO_TEST_GC_SECTIONS) -o $@

# CTRC focused contract: compile the real dependency-light state engine with
# section GC.  The test supplies only PostgreSQL runtime boundary stubs; all
# grant, receipt, close, ACK, certificate and release decisions are product
# code.  The source manifest is a test input, not a status authority.
CLUSTER_CTRC_TEST_O = test_cluster_terminal_ref_census_product.o

# Shared selectors/reply consumers must not use the dependency-light
# CLUSTER_CTRC_UNIT_TEST variant, which removes the real driver paths.
test_cluster_backend_types: $(top_srcdir)/src/include/miscadmin.h \
	$(top_srcdir)/src/include/storage/proc.h

test_cluster_undo_cleaner_holds.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c \
		$(top_srcdir)/src/backend/cluster/storage/cluster_undo_block0_current.c \
		$(top_srcdir)/src/backend/cluster/storage/cluster_undo_block0_resident.c \
		$(top_srcdir)/src/backend/cluster/cluster_semantic_activation.c Makefile
	awk '/^cluster_(buffer_backend_has_pins|undo_block0_current_backend_has_guards|undo_block0_backend_has_resources|semantic_activation_backend_has_admission)\(/ \
	     { print "bool"; emit=1; count++ } emit { print } /^}/ { emit=0 } \
	     END { if (count != 4) exit 1 }' $(filter %.c,$^) > $@.tmp
	mv $@.tmp $@

test_cluster_undo_extent_types.inc: $(top_srcdir)/src/backend/cluster/cluster_undo_record.c Makefile
	awk '/^typedef struct ClusterUndoRecordShared / { emit=1; count++ } \
	     /^typedef enum UndoExtentClaimResult / { emit=1; count++ } \
	     emit { print } /^} (ClusterUndoRecordShared|UndoExtentClaimResult);/ { emit=0 } \
	     END { if (count != 2 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_undo_extent_claim.inc: $(top_srcdir)/src/backend/cluster/cluster_undo_record.c Makefile
	awk '/^claim_undo_extent\(/ { print "static UndoExtentClaimResult"; emit=1; count++ } \
	     emit { print } /^}/ { emit=0 } END { if (count != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_undo_extent_claim: test_cluster_undo_extent_claim.c unit_test.h \
		test_cluster_undo_extent_types.inc test_cluster_undo_extent_claim.inc \
		$(top_srcdir)/src/include/cluster/cluster_undo_extent.h \
		$(top_srcdir)/src/include/cluster/cluster_undo_record_api.h \
		$(top_srcdir)/src/include/cluster/storage/cluster_undo_alloc.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections $< \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) $(CLUSTER_UNDO_TEST_GC_SECTIONS) -o $@

test_cluster_undo_cleaner_capacity: test_cluster_undo_cleaner_capacity.c test_cluster_undo_cleaner_holds.inc \
		$(top_srcdir)/src/backend/cluster/cluster_undo_cleaner.c \
		$(top_srcdir)/src/include/cluster/cluster_undo_cleaner.h \
		$(top_srcdir)/src/include/cluster/cluster_terminal_ref_census.h \
		$(top_srcdir)/src/include/miscadmin.h unit_test.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections $< \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) \
		$(CLUSTER_UNDO_TEST_GC_SECTIONS) -o $@
test_cluster_ctrc_run_pass.inc: $(top_srcdir)/src/backend/cluster/cluster_terminal_ref_census.c Makefile
	awk '/^cluster_ctrc_cleaner_run_pass\(/ { print "bool"; emit=1; count++ } \
	     emit { print } /^}/ { emit=0 } END { if (count != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_ctrc_read_scope.inc: $(top_srcdir)/src/backend/cluster/cluster_terminal_ref_census.c Makefile
	awk '/^ctrc_cleaner_clean_next_receipt\(/ { print "static bool"; emit=1; count++ } \
	     emit { print } /^}/ { emit=0 } END { if (count != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_ctrc_cleaner test_cluster_ctrc_capacity test_cluster_ctrc_dispatch \
test_cluster_ctrc_itl_reuse test_cluster_ctrc_successor_fence: test_cluster_ctrc_read_scope.inc

test_cluster_ctrc_capacity: test_cluster_ctrc_capacity.c test_cluster_ctrc_cleaner.c test_cluster_ctrc_run_pass.inc \
		$(top_srcdir)/src/backend/cluster/cluster_terminal_ref_census.c \
		$(top_srcdir)/src/include/cluster/cluster_terminal_ref_census.h unit_test.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections $< \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) \
		$(CLUSTER_UNDO_TEST_GC_SECTIONS) -o $@
test_cluster_undo_cleaner: $(top_srcdir)/src/include/cluster/cluster_undo_cleaner.h \
	$(top_srcdir)/src/include/miscadmin.h

test_cluster_ctrc_cleaner: test_cluster_ctrc_cleaner.c test_cluster_ctrc_run_pass.inc unit_test.h $(CLUSTER_SCN_O) \
		$(top_srcdir)/src/backend/cluster/cluster_terminal_ref_census.c \
		$(top_srcdir)/src/include/cluster/cluster_terminal_ref_census.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections $< $(CLUSTER_SCN_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) \
		$(CLUSTER_UNDO_TEST_GC_SECTIONS) -o $@

test_cluster_ctrc_successor_fence: test_cluster_ctrc_successor_fence.c test_cluster_ctrc_cleaner.c \
		test_cluster_ctrc_run_pass.inc unit_test.h $(CLUSTER_SCN_O) \
		$(top_srcdir)/src/backend/cluster/cluster_terminal_ref_census.c \
		$(top_srcdir)/src/include/cluster/cluster_terminal_ref_census.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections $< $(CLUSTER_SCN_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) \
		$(CLUSTER_UNDO_TEST_GC_SECTIONS) -o $@

# Whole production cleaner and exact-page guard, not a reconstructed predicate.
test_cluster_ctrc_itl_reuse.inc: $(top_srcdir)/src/backend/cluster/cluster_terminal_ref_census.c Makefile
	awk '/^ctrc_cleaner_itl_page_exact\(/ { print "static bool"; emit=1; page++ } \
	     /^ctrc_cleaner_clean_itl_receipt\(/ { print "static bool"; emit=1; cleaner++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (page != 1 || cleaner != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_ctrc_itl_roles_product.o: $(top_srcdir)/src/backend/cluster/cluster_itl.c
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections -c $< -o $@

test_cluster_ctrc_transam_product.o: $(top_srcdir)/src/backend/access/transam/transam.c
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections -c $< -o $@

test_cluster_ctrc_itl_reuse: test_cluster_ctrc_itl_reuse.c test_cluster_ctrc_cleaner.c \
		test_cluster_ctrc_run_pass.inc test_cluster_ctrc_itl_reuse.inc unit_test.h \
		test_cluster_ctrc_itl_roles_product.o test_cluster_ctrc_transam_product.o \
		$(top_srcdir)/src/backend/cluster/cluster_undo_horizon.c \
		$(top_srcdir)/src/backend/cluster/cluster_uba.c \
		$(top_srcdir)/src/backend/cluster/cluster_terminal_ref_census.c
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections $< \
		test_cluster_ctrc_itl_roles_product.o test_cluster_ctrc_transam_product.o \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) \
		$(CLUSTER_UNDO_TEST_GC_SECTIONS) -o $@

# Verbatim actual dispatcher bodies, with the same fail-if-missing extraction
# discipline as the terminal-ingress fixture above. Only boundary dependencies
# are fixture doubles; shared participant/receipt mutations are production C.
test_cluster_ctrc_dispatch.inc: $(top_srcdir)/src/backend/cluster/cluster_gcs_block.c Makefile
	awk '/^gcs_ctrc_dispatch_prepare\(/ { print "static bool"; emit=1; prepare++ } \
	     /^gcs_ctrc_dispatch_local_certificates\(/ { print "static void"; emit=1; local++ } \
	     /^gcs_ctrc_dispatch_local_closes\(/ { print "static void"; emit=1; closes++ } \
	     /^cluster_gcs_ctrc_dispatch_close\(/ { print "bool"; emit=1; single++ } \
	     /^cluster_gcs_ctrc_dispatch_batch\(/ { print "void"; emit=1; batch++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (prepare != 1 || local != 1 || closes != 1 || single != 1 || batch != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_ctrc_dispatch: test_cluster_ctrc_dispatch.c test_cluster_ctrc_cleaner.c test_cluster_ctrc_run_pass.inc \
		test_cluster_ctrc_dispatch.inc unit_test.h \
		$(top_srcdir)/src/backend/cluster/cluster_terminal_ref_census.c \
		$(top_srcdir)/src/include/cluster/cluster_terminal_ref_census.h \
		$(top_srcdir)/src/include/cluster/cluster_gcs_block.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections $< \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) \
		$(CLUSTER_UNDO_TEST_GC_SECTIONS) -o $@

.PHONY: check_ctrc_source_census
check_ctrc_source_census:
	python3 $(top_srcdir)/src/test/cluster_unit/generate_ctrc_source_census.py \
		--check $(top_srcdir)/src/test/cluster_unit/ctrc_source_census.tsv

$(CLUSTER_CTRC_TEST_O): \
		$(top_srcdir)/src/backend/cluster/cluster_terminal_ref_census.c \
		$(top_srcdir)/src/include/cluster/cluster_terminal_ref_census.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections \
		-DCLUSTER_CTRC_UNIT_TEST=1 \
		-c $< -o $@

test_cluster_ctrc_terminal_image.inc: $(top_srcdir)/src/backend/cluster/cluster_terminal_ref_census.c Makefile
	awk '/^ctrc_cleaner_clean_itl_receipt\(/ { in_cleaner=1 } \
	     in_cleaner && /^\tapply_result = cluster_ctrc_itl_cleanout_slot\(/ { emit=1; found++ } \
	     emit { print } emit && /^\tcleanout_lsn = GenericXLogFinish/ { emit=0; complete++ } \
	     /^}/ { in_cleaner=0 } END { if (found != 1 || complete != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_terminal_ref_census: test_cluster_terminal_ref_census.c test_cluster_ctrc_terminal_image.inc \
		ctrc_source_census.tsv heap_reference_producer_census.tsv \
		current_mx_cardinality_census.tsv unit_test.h $(CLUSTER_CTRC_TEST_O) \
		check_ctrc_source_census
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-DCTRC_SOURCE_MANIFEST_PATH='"$(abspath $(top_srcdir))/src/test/cluster_unit/ctrc_source_census.tsv"' \
		-DHEAP_REFERENCE_PRODUCER_MANIFEST_PATH='"$(abspath $(top_srcdir))/src/test/cluster_unit/heap_reference_producer_census.tsv"' \
		-DCURRENT_MX_CARDINALITY_MANIFEST_PATH='"$(abspath $(top_srcdir))/src/test/cluster_unit/current_mx_cardinality_census.tsv"' \
		-DPGRAC_SOURCE_ROOT_PATH='"$(abspath $(top_srcdir))"' \
		$< $(CLUSTER_CTRC_TEST_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) \
		$(CLUSTER_UNDO_TEST_GC_SECTIONS) -o $@


# spec-4.2 D6: test_cluster_wal_state — 14 pure-helper tests for the
# ClusterWalState registry (header/slot 512B layout locks incl. the
# single-source SLOT_OFFSET macro, fill/validate, CRC torn detection,
# EMPTY/CORRUPT/FOREIGN classification).  Header-only inclusion;
# libpgcommon + libpgport supply pg_crc32c.  The header dependency is
# explicit per L229 (layout/StaticAssert snapshots must rebuild when
# the header moves).
test_cluster_wal_state: test_cluster_wal_state.c unit_test.h \
		../../../src/include/cluster/cluster_wal_state.h $(CLUSTER_VERSION_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

CLUSTER_WAL_STATE_O = $(top_builddir)/src/backend/cluster/cluster_wal_state.o

# RF A1: real common verified-CF/fresh-RMW engine with controlled CF and I/O
# stubs.  Custom linkage keeps it out of SIMPLE_TESTS.
test_cluster_wal_state_rmw: test_cluster_wal_state_rmw.c unit_test.h \
		../../../src/include/cluster/cluster_wal_state.h $(CLUSTER_VERSION_O) $(CLUSTER_WAL_STATE_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) $(CLUSTER_WAL_STATE_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-4.5 D11: test_cluster_recovery_merge — 20 pure tests (k-way
# heap ordering scn->lsn->node, G/S/L/U class matrix, xl_scn layout).
# Header-only; scn_recovery_cmp stubbed in-test (cluster_scn.o not
# linked).  Header deps explicit per L229.
test_cluster_recovery_cold_cut.inc: $(top_srcdir)/src/backend/cluster/cluster_recovery_merge.c Makefile
	awk '/^cluster_recovery_merge_project_readonly\(/ { print prev; emit=1; count++ } \
	     emit { print } /^}/ { emit=0 } { prev=$$0 } \
	     END { if (count != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_recovery_cold_cut: test_cluster_recovery_cold_cut.c unit_test.h \
		test_cluster_recovery_cold_cut.inc \
		$(top_srcdir)/src/include/cluster/cluster_control_root.h \
		$(top_srcdir)/src/include/cluster/cluster_wal_source.h
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_UNIT_PORT_LIBS) $(LDFLAGS) -o $@

test_cluster_recovery_merge: test_cluster_recovery_merge.c unit_test.h \
		../../../src/include/cluster/cluster_recovery_merge.h \
		../../../src/include/access/xlogrecord.h $(CLUSTER_VERSION_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-4.4 D7: test_cluster_recovery_worker — 15 pure-helper tests
# (round-robin striping conservation, page-header check incl. the P0
# recycled-pageaddr kill, target-page math incl. the exact-segment-
# boundary case).  Header-only inclusion; header deps per L229.
test_cluster_recovery_worker: test_cluster_recovery_worker.c unit_test.h \
		../../../src/include/cluster/cluster_recovery_worker.h \
		../../../src/include/cluster/cluster_wal_state.h $(CLUSTER_VERSION_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-4.3 D6: test_cluster_recovery_plan — 16 pure-classifier tests
# for the recovery plan (§3.2 truth table 1:1: own-priority family,
# identity-invariant -> UNKNOWN, stale boundary, bitmap addressing,
# sweep conservation + bitmap<->verdict coherence).  Header-only
# inclusion; libpgcommon + libpgport supply pg_crc32c for the slot
# fill helper.  Header dependencies explicit per L229.
test_cluster_recovery_plan: test_cluster_recovery_plan.c unit_test.h \
		../../../src/include/cluster/cluster_recovery_plan.h \
		../../../src/include/cluster/cluster_wal_state.h $(CLUSTER_VERSION_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-4.1 D8: test_cluster_wal_thread — 12 pure-helper tests for the
# PGRAC: legacy routing helpers plus real v2 claim codec/filesystem reader.
# Author: SqlRush <sqlrush@gmail.com>
CLUSTER_WAL_CLAIM_O = test_cluster_unit_gc_cluster_wal_claim.o

# Declare this after the object variable; the recipe retains the real validator.
test_cluster_page_dependency: $(CLUSTER_WAL_CLAIM_O)
# PGRAC: actual native segment selection with real generation files.
# Author: SqlRush <sqlrush@gmail.com>
test_cluster_native_wal_read.inc: $(top_srcdir)/src/backend/access/transam/xlogrecovery.c Makefile
	awk '/^XLogFileRead\(/ { print "static int"; emit=1; count++ } \
	     emit { print } /^}/ { emit=0 } END { if (count != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

# PGRAC: actual postmaster mirror initialization and both identity consumers.
test_cluster_wal_restart_mirror.inc: $(top_srcdir)/src/backend/cluster/cluster_wal_thread.c Makefile
	awk '/^typedef struct ClusterWalThreadShmemData/ { emit=1; types++ } \
	     /^cluster_wal_thread_current_v2_ref\(/ || /^cluster_wal_thread_restart_v2_ref\(/ || /^cluster_wal_thread_initialized_writer_matches\(/ || /^cluster_wal_thread_clean_writer_matches\(/ { print "bool"; emit=1; functions++ } \
	     /^cluster_wal_thread_install_startup\(/ { print "ClusterControlRootResult"; emit=1; installs++ } \
	     /^cluster_wal_thread_init\(/ { owner=1 } \
	     owner && /^\tif \(cluster_shared_config\) \{/ { print "static void actual_select_input(void) {"; emit=1; branch=1; init++ } \
	     emit { print } \
	     branch && /^\t}/ { print "}"; emit=0; branch=0; owner=0 } \
	     /^} ClusterWalThreadShmemData;/ { print "static ClusterWalThreadShmemData *cluster_wal_thread_shmem;" } \
	     /^}/ { emit=0 } \
	     END { if (types != 1 || functions != 4 || installs != 1 || init != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_wal_restart_read: test_cluster_wal_restart_read.c test_cluster_native_wal_read.inc test_cluster_wal_restart_mirror.inc unit_test.h $(CLUSTER_WAL_CLAIM_O) \
		$(top_srcdir)/src/backend/cluster/cluster_wal_restart_read.c
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_WAL_CLAIM_O) \
		$(top_builddir)/src/common/libpgcommon.a $(CLUSTER_UNIT_PORT_LIBS) \
		$(LDFLAGS) $(filter-out -lpgcommon -lpgport,$(LIBS)) -o $@

# PGRAC: execute the actual old reader to prove PRE2 cannot silently fall back.
# Author: SqlRush <sqlrush@gmail.com>
test_cluster_thread_tail_legacy.inc: $(top_srcdir)/src/backend/cluster/cluster_thread_recovery_driver.c Makefile
	awk '/^typedef struct ThreadWalReadPrivate/ { emit=1; count++ } \
	     /^thread_wal_segment_open\(/ || /^thread_wal_segment_close\(/ { print "static void"; emit=1; count++ } \
	     /^thread_wal_page_read\(/ { print "static int"; emit=1; count++ } \
	     /^thread_wal_reader_make\(/ { print "static XLogReaderState *"; emit=1; count++ } \
	     /^validated_end_inner\(/ { print "static ClusterThreadRecResult"; emit=1; count++ } \
	     emit { print } /^}/ { emit=0 } END { if (count != 6) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_thread_tail: test_cluster_thread_tail.c unit_test.h wal_test_fixture.h test_cluster_thread_tail_legacy.inc \
		$(top_srcdir)/src/backend/cluster/cluster_wal_tail.c $(top_srcdir)/src/include/cluster/cluster_wal_tail.h \
		$(CLUSTER_WAL_CLAIM_O) xlogreader_fs.o
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_WAL_CLAIM_O) \
		xlogreader_fs.o $(top_builddir)/src/common/libpgcommon.a $(CLUSTER_UNIT_PORT_LIBS) \
		$(LDFLAGS) $(filter-out -lpgcommon -lpgport,$(LIBS)) -o $@

# PGRAC: actual native flush entry, completion and caller control flow. Author: SqlRush <sqlrush@gmail.com>
test_cluster_wal_publish_tail.inc: $(top_srcdir)/src/backend/access/transam/xlog.c Makefile
	awk '/^XLogWrite\(/ { owner=1 } \
	     owner && /^\t\t\/\* signal that we need to wakeup walsenders later/ { emit=1; count++; print "static bool native_flush_tail(TimeLineID tli pg_attribute_unused(), uint64 *wait_started) { bool completed = true; if (true) {"; next } \
	     emit { print } /^}/ { owner=0; emit=0 } END { if (count != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

# PGRAC: execute native flush callers, not source-order assertions. The device
# and scheduler boundaries are supplied by the real-file C fixture.
test_cluster_wal_publish_callers.inc: $(top_srcdir)/src/backend/access/transam/xlog.c Makefile
	awk '/^AdvanceXLInsertBuffer\(/ { print "static void"; emit=1; count++ } \
	     /^ClusterWALWriterNeedsWait\(/ { print "static bool"; emit=1 } \
	     /^ClusterWALCheckWaitBudget\(/ || /^ClusterWALNoteWriterWait\(/ || /^ClusterWALWaitForWriter\(/ { print "static void"; emit=1 } \
	     /^XLogFlush\(/ { print "void"; emit=1; count++ } \
	     /^XLogBackgroundFlush\(/ { print "bool"; emit=1; count++ } \
	     emit { print } /^}/ { emit=0 } END { if (count != 3) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_wal_publish_entry.inc: $(top_srcdir)/src/backend/access/transam/xlog.c Makefile
	awk '/^XLogWrite\(/ { owner=1 } \
	     owner && /^\tLogwrtResult = XLogCtl->LogwrtResult;/ { print "static bool native_write_entry(TimeLineID tli, uint64 *wait_started) {"; emit=1; count++ } \
	     emit { print } emit && /^#endif/ { print "return true; }"; emit=0; owner=0 } \
	     END { if (count != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_wal_writer: test_cluster_wal_writer.c

# PGRAC: original checkpointer request/consumer and separate completion state.
test_cluster_startup_sync.inc: $(top_srcdir)/src/backend/postmaster/checkpointer.c Makefile
	awk '/^typedef enum StartupSyncState/ || /^typedef struct CheckpointerShmemStruct/ || /^typedef struct CheckpointerRequest/ { emit=1; types++ } \
	     /^CheckpointerStartupSyncFinish\(/ || /^CheckpointerStartupSyncPoll\(/ { print "static void"; emit=1; functions++ } \
	     /^RequestStartupSync\(/ { print "bool"; emit=1; functions++ } \
	     /^static CheckpointerShmemStruct \*CheckpointerShmem;/ || /^static uint64 startup_sync_active_request;/ { print } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (types != 3 || functions != 3 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_startup_interrupt.inc: $(top_srcdir)/src/backend/postmaster/startup.c Makefile
	awk '/^StartupProcShutdownHandler\(/ { print "static void"; emit=1; functions++ } \
	     /^HandleStartupProcInterrupts\(/ { print "void"; emit=1; functions++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (functions != 2 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_cf_enqueue test_cluster_control_walr test_cluster_control_ir \
test_cluster_lock_acquire test_cluster_ges test_cluster_hw_handoff \
test_cluster_control_retire_master test_cluster_control_cf_poll: \
		test_cluster_startup_interrupt_fixture.h test_cluster_startup_interrupt.inc

test_cluster_startup_sync: test_cluster_startup_sync.c test_cluster_startup_sync.inc test_cluster_startup_interrupt.inc unit_test.h \
		$(top_builddir)/src/backend/storage/lmgr/s_lock.o
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(top_builddir)/src/backend/storage/lmgr/s_lock.o \
		$(top_builddir)/src/common/libpgcommon.a $(CLUSTER_UNIT_PORT_LIBS) \
		$(LDFLAGS) $(filter-out -lpgcommon -lpgport,$(LIBS)) -o $@

test_cluster_block_redeclare: test_cluster_block_redeclare.c unit_test.h \
		$(top_srcdir)/src/include/cluster/cluster_block_redeclare.h \
		$(top_builddir)/src/backend/cluster/cluster_block_redeclare.o
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(top_builddir)/src/backend/cluster/cluster_block_redeclare.o \
		$(CLUSTER_UNIT_PORT_LIBS) $(LDFLAGS) -o $@

test_cluster_pi_data: test_cluster_pi_data.c unit_test.h \
		$(top_srcdir)/src/backend/cluster/cluster_pi_data.c \
		$(top_srcdir)/src/backend/cluster/cluster_pi_data_wire.h \
		$(top_srcdir)/src/include/cluster/cluster_pi_writeback.h \
		$(top_srcdir)/src/include/cluster/cluster_pi_data.h \
		$(top_builddir)/src/backend/storage/lmgr/s_lock.o
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections $< \
		$(top_builddir)/src/backend/storage/lmgr/s_lock.o \
		$(top_builddir)/src/common/libpgcommon.a $(CLUSTER_UNIT_PORT_LIBS) \
		$(LDFLAGS) $(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(filter-out -lpgcommon -lpgport,$(LIBS)) -o $@

test_cluster_wal_cut: test_cluster_wal_cut.c unit_test.h \
		$(top_srcdir)/src/backend/cluster/cluster_wal_cut.c \
		$(top_srcdir)/src/include/cluster/cluster_wal_cut.h $(CLUSTER_WAL_CLAIM_O) \
		$(top_builddir)/src/backend/storage/lmgr/s_lock.o
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections $< $(CLUSTER_WAL_CLAIM_O) \
		$(top_builddir)/src/backend/storage/lmgr/s_lock.o \
		$(top_builddir)/src/common/libpgcommon.a $(CLUSTER_UNIT_PORT_LIBS) \
		$(LDFLAGS) $(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(filter-out -lpgcommon -lpgport,$(LIBS)) -o $@

# PGRAC: writer runtime checks with native caller boundaries. Author: SqlRush <sqlrush@gmail.com>
test_cluster_wal_writer: unit_test.h \
		$(top_srcdir)/src/backend/cluster/cluster_wal_writer.c \
		$(top_srcdir)/src/include/cluster/cluster_wal_writer.h \
		$(CLUSTER_WAL_CLAIM_O) xlogreader_fs.o \
		test_cluster_wal_publish_tail.inc test_cluster_wal_publish_callers.inc test_cluster_wal_publish_entry.inc
	$(CC) $(CFLAGS) $(CPPFLAGS) $(srcdir)/$@.c $(CLUSTER_WAL_CLAIM_O) \
		xlogreader_fs.o $(top_builddir)/src/common/libpgcommon.a $(CLUSTER_UNIT_PORT_LIBS) \
		$(LDFLAGS) $(filter-out -lpgcommon -lpgport,$(LIBS)) -o $@

test_cluster_wal_thread: test_cluster_wal_thread.c unit_test.h \
		$(CLUSTER_VERSION_O) $(CLUSTER_WAL_CLAIM_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) $(CLUSTER_WAL_CLAIM_O) \
		$(top_builddir)/src/common/libpgcommon.a \
		$(CLUSTER_UNIT_PORT_LIBS) $(LDFLAGS) $(filter-out -lpgcommon -lpgport,$(LIBS)) -o $@

# spec-3.8 D12: test_cluster_undo_lifecycle — 10 pure ABI / enum /
# SQLSTATE / sizeof / offsetof tests for Undo Segment Lifecycle MVP +
# Autoextend.  Behavioural lifecycle / autoextend / concurrency coverage
# lives in cluster_tap t/214.
test_cluster_undo_lifecycle: test_cluster_undo_lifecycle.c unit_test.h \
		$(CLUSTER_VERSION_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-3.9 D10: test_cluster_cr — ABI / SQLSTATE + the 4 inverse-apply
# helpers (cluster_cr_apply.o) on a synthetic ITL page.  Chain walker /
# tuple remap / visibility / MVCC gate coverage lives in cluster_tap t/215.
CLUSTER_CR_APPLY_O = $(top_builddir)/src/backend/cluster/cluster_cr_apply.o
test_cluster_cr: test_cluster_cr.c unit_test.h \
		$(CLUSTER_CR_APPLY_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_CR_APPLY_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# Native current/CR mapping with shared allocation and hash storage stubs.
CLUSTER_BUFFER_MAPPING_O = $(top_builddir)/src/backend/storage/buffer/buf_table.o
test_cluster_buffer_mapping: test_cluster_buffer_mapping.c unit_test.h \
		test_cluster_buffer_mapping_fixture.h \
		$(CLUSTER_BUFFER_MAPPING_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_BUFFER_MAPPING_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# Compile the native invalidation bodies, with mapping/storage dependencies
# supplied by the same fixtures as the buffer mapping tests.
test_cluster_buffer_cr_owner.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^cluster_bufmgr_ko_read_sample\(/ { print "static bool"; emit=1; ko_sample++ } \
	     /^cluster_bufmgr_s_eviction_ready_locked\(/ { print "static bool"; emit=1 } \
	     /^cluster_bufmgr_ko_native_read_sample\(/ { print "static bool"; emit=1; ko_native_sample++ } \
	     /^cluster_bufmgr_ko_remember_pin\(/ { print "static void"; emit=1; ko_remember++ } \
	     /^cluster_bufmgr_should_pcm_track\(/ { print "static inline bool"; emit=1; track++ } \
	     /^cluster_bufmgr_pcm_aux_pin_admission_locked\(/ { print "static inline bool"; emit=1; aux++ } \
	     /^cluster_bufmgr_pcm_x_retained_image_locked\(/ { print "static inline bool"; emit=1; retained++ } \
	     /^cluster_bufmgr_(pcm_x_content_write_permitted|pcm_x_content_holder_write_permitted|pcm_x_ordinary_content_write_permitted|block_write_permitted)\(/ { print "bool"; emit=1; write_gate++ } \
	     /^cluster_bufmgr_cr_walk_locked\(/ { print "static bool"; emit=1; walk++ } \
	     /^cluster_bufmgr_cr_invalidate_locked\(/ { print "static ClusterPcmOwnResult"; emit=1; cr++ } \
	     /^ReadRecentBuffer\(/ { print "bool"; emit=1; recent++ } \
	     /^ConditionalLockBuffer(WithPinCheck|ForCleanup)?\(/ { print "bool"; emit=1; conditional++ } \
	     /^BufferAlloc\(/ { print "static BufferDesc *"; emit=1; alloc++ } \
	     /^cluster_bufmgr_cr_reserve_v1\(/ { print "Buffer"; emit=1; reserve++ } \
	     /^cluster_bufmgr_cr_(publish|copy)_v1\(/ { print "bool"; emit=1; cache++ } \
	     /^cluster_pcm_own_eviction_commit_locked\(/ { print "static ClusterPcmOwnResult"; emit=1; commit++ } \
	     /^InvalidateBufferCommitLocked\(/ { print "static bool"; emit=1; drop++ } \
	     /^InvalidateBufferUnmapLocked\(/ { print "static uint32"; emit=1 } \
	     /^InvalidateBufferCommitTailLocked\(/ { print "static void"; emit=1; tail++ } \
	     /^InvalidateVictimBuffer\(/ { print "static bool"; emit=1; victim++ } \
	     /^GetVictimBuffer\(/ { print "static Buffer"; emit=1; get_victim++ } \
	     /^SyncOneBuffer\(/ { print "static int"; emit=1; sync_one++ } \
	     /^FindAndDropRelationBuffers\(/ { print "static void"; emit=1; find++ } \
	     /^InvalidateBufferTry\(/ { print "static bool"; emit=1; try_drop++ } \
	     /^cluster_bufmgr_drain_relation_v3\(/ { print "ClusterBufferDrainResult"; emit=1; drain++ } \
	     /^cluster_bufmgr_discard_buffer_v4\(/ { print "static bool"; emit=1; discard_buffer++ } \
	     /^cluster_bufmgr_discard_relation_v4\(/ { print "ClusterBufferDrainResult"; emit=1; discard_relation++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (ko_remember != 1 || conditional != 3 || recent != 1 || alloc != 1 || ko_sample != 1 || ko_native_sample != 1 || track != 1 || aux != 1 || retained != 1 || write_gate != 4 || walk != 1 || cr != 1 || reserve != 1 || cache != 2 || commit != 1 || drop != 1 || tail != 1 || victim != 1 || get_victim != 1 || sync_one != 1 || find != 1 || try_drop != 1 || drain != 1 || discard_buffer != 1 || discard_relation != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_buffer_cr_pins.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^cluster_bufmgr_failed_read_held_lock\(/ { print "static void"; emit=1; held++ } \
	     /^cluster_bufmgr_failed_read_unpin_lock\(/ { print "static LWLock *"; emit=1; failed_lock++ } \
	     /^cluster_bufmgr_failed_read_unpin_finish\(/ { print "static void"; emit=1; failed_finish++ } \
	     /^typedef struct PrivateRefCountEntry/ { emit=1; type++ } \
	     /^typedef enum PinBufferLookupResult/ { emit=1; lookup_type++ } \
	     /^PinBufferForLookup\(/ { print "static PinBufferLookupResult"; emit=1; lookup_pin++ } \
	     /^PinBufferForObjectRead\(/ { print "static PinBufferLookupResult"; emit=1; ko_pin++ } \
	     /^PinBuffer\(/ { print "static bool"; emit=1; pin++ } \
	     /^PinBuffer_Locked\(/ { print "static void"; emit=1; locked_pin++ } \
	     /^UnpinBuffer\(/ { print "static void"; emit=1; unpin++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (held != 1 || failed_lock != 1 || failed_finish != 1 || lookup_pin != 1 || type != 1 || lookup_type != 1 || ko_pin != 1 || pin != 1 || locked_pin != 1 || unpin != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_buffer_cr_refs.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^(ReservePrivateRefCountEntry|ForgetPrivateRefCountEntry)\(/ { print "static void"; emit=1; action++ } \
	     /^(NewPrivateRefCountEntry|GetPrivateRefCountEntry)\(/ { print "static PrivateRefCountEntry *"; emit=1; lookup++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (action != 2 || lookup != 2 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_buffer_cr: test_cluster_buffer_cr.c unit_test.h \
		test_cluster_buffer_mapping_fixture.h test_cluster_buffer_cr_owner.inc \
		test_cluster_buffer_cr_pins.inc test_cluster_buffer_cr_refs.inc test_cluster_pcm_clock_sweep.inc \
		$(CLUSTER_BUFFER_MAPPING_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_BUFFER_MAPPING_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-3.10 D8: test_cluster_cr_cache — backend-local clock CR cache
# (cluster_cr_cache.o) with malloc-backed MemoryContext stubs.
CLUSTER_CR_CACHE_O = $(top_builddir)/src/backend/cluster/cluster_cr_cache.o
test_cluster_cr_cache: test_cluster_cr_cache.c unit_test.h \
		$(CLUSTER_CR_CACHE_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_CR_CACHE_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# Shared CR routing uses the complete production entry, not a policy mirror.
test_cluster_cr_shared_route.inc: $(top_srcdir)/src/backend/cluster/cluster_cr.c
	awk '/^cluster_cr_lookup_or_construct\(/ { print "const char *"; emit=1; n++ } \
	     emit { print } /^}/ { emit=0 } END { if (n != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_cr_shared_route: test_cluster_cr_shared_route.c test_cluster_cr_cache.c \
		test_cluster_cr_shared_route.inc unit_test.h $(CLUSTER_CR_CACHE_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_CR_CACHE_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-5.53 D7: test_cluster_cr_key — CR cache key identity contract
# (cluster_cr_cache_key_equal): per-field necessity, joint sufficiency,
# field-wise (never-memcmp) equality.  Links cluster_cr_cache.o (key primitive).
test_cluster_cr_key: test_cluster_cr_key.c unit_test.h \
		$(CLUSTER_CR_CACHE_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_CR_CACHE_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-5.51: test_cluster_cr_pool — shared CR buffer pool substrate
# (cluster_cr_pool.o + cluster_cr_cache.o for canonical key_equal) with
# malloc-backed shmem + no-op LWLock stubs.
CLUSTER_CR_POOL_O = $(top_builddir)/src/backend/cluster/cluster_cr_pool.o
test_cluster_cr_pool: test_cluster_cr_pool.c unit_test.h \
		$(CLUSTER_CR_POOL_O) $(CLUSTER_CR_CACHE_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_CR_POOL_O) $(CLUSTER_CR_CACHE_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-5.56: test_cluster_cr_lifecycle — CR pool lifecycle / invalidation contract
# (C1-C4) + per-relation generation table (composite fence, INV-G1/G2/G3, overflow,
# disabled equivalence).  Links cluster_cr_pool.o + cluster_cr_cache.o.
test_cluster_cr_lifecycle: test_cluster_cr_lifecycle.c unit_test.h \
		$(CLUSTER_CR_POOL_O) $(CLUSTER_CR_CACHE_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_CR_POOL_O) $(CLUSTER_CR_CACHE_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-5.52: test_cluster_cr_admit — backend-local admission predicate +
# scan-kind marker lifecycle + page-identity churn detector + per-backend
# relcap throttle + clock-pressure gauge (cluster_cr_admit.o).  Stubs
# ParallelWorkerNumber + the spec-5.51 evict/hit counter accessors (read only
# by the pressure gauge); no shmem / LWLock (all admission state is backend-local).
CLUSTER_CR_ADMIT_O = $(top_builddir)/src/backend/cluster/cluster_cr_admit.o
test_cluster_cr_admit: test_cluster_cr_admit.c unit_test.h \
		$(CLUSTER_CR_ADMIT_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_CR_ADMIT_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-5.55: test_cluster_resolver_cache — shared resolver cache module
# (cluster_resolver_cache.o) with malloc-backed ShmemInitStruct + no-op LWLock
# stubs and a MOCKED cluster_tt_slot_durable_lookup (gate 2 re-validation) +
# MOCKED ReadNextFullTransactionId (gate 4 own-instance xid epoch).
CLUSTER_RESOLVER_CACHE_O = $(top_builddir)/src/backend/cluster/cluster_resolver_cache.o
test_cluster_resolver_cache: test_cluster_resolver_cache.c unit_test.h \
		$(CLUSTER_RESOLVER_CACHE_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_RESOLVER_CACHE_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-5.52 D9: test_cluster_cr_admit_stat — independent admission reason
# counter shmem region (cluster_cr_admit_stat.o) with malloc-backed
# ShmemInitStruct + no-op region-register stubs.
CLUSTER_CR_ADMIT_STAT_O = $(top_builddir)/src/backend/cluster/cluster_cr_admit_stat.o
test_cluster_cr_admit_stat: test_cluster_cr_admit_stat.c unit_test.h \
		$(CLUSTER_CR_ADMIT_STAT_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_CR_ADMIT_STAT_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-5.54 D5: test_cluster_cr_tuple_stat — independent tuple-level CR fast-path
# outcome counter shmem region (cluster_cr_tuple_stat.o) with malloc-backed
# ShmemInitStruct + no-op region-register stubs.
CLUSTER_CR_TUPLE_STAT_O = $(top_builddir)/src/backend/cluster/cluster_cr_tuple_stat.o
test_cluster_cr_tuple_stat: test_cluster_cr_tuple_stat.c unit_test.h \
		$(CLUSTER_CR_TUPLE_STAT_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_CR_TUPLE_STAT_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-5.54 D7: test_cluster_cr_tuple — D1 static eligibility predicate + D2
# TargetTupleCrState per-record transitions on a synthetic ITL page.  Links
# cluster_cr_tuple.o + cluster_cr_apply.o; stubs scn_time_cmp + the walk-driver
# heavy deps (undo reader / verdict-on-image) the per-record logic does not use.
CLUSTER_CR_TUPLE_O = $(top_builddir)/src/backend/cluster/cluster_cr_tuple.o
test_cluster_cr_tuple: test_cluster_cr_tuple.c unit_test.h \
		$(CLUSTER_CR_TUPLE_O) $(CLUSTER_CR_APPLY_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_CR_TUPLE_O) $(CLUSTER_CR_APPLY_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-5.57 D9: test_cluster_cr_coordinator — cross-instance CR/current read-path
# coordinator boundary module (cluster_cr_coordinator_stat.o): independent
# observability counter region (malloc-backed ShmemInitStruct + no-op
# region-register stubs), the pure origin classifier, and the origin<->
# owner_instance namespace conversion.  Stubs cluster_node_id +
# cluster_merged_instance_is_materialized.
CLUSTER_CR_COORDINATOR_STAT_O = $(top_builddir)/src/backend/cluster/cluster_cr_coordinator_stat.o
test_cluster_cr_coordinator: test_cluster_cr_coordinator.c unit_test.h \
		$(CLUSTER_CR_COORDINATOR_STAT_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_CR_COORDINATOR_STAT_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-6.15 D2: test_cluster_xid_stripe — U1 truth tables for the xid
# stripe pure derivation layer (widen signed window / origin_slot floor
# semantics / next_striped candidate arithmetic incl. epoch carry +
# special-value skip / herding lag predicate / runtime latch wrappers).
# spec-6.15 D5a adds the durable stripe record integrity truth tables
# ("PGXS"/"PGXA" CRC + sanity), which pull in libpgport for CRC32C.
# Links cluster_xid_stripe.o standalone; stubs ReadNextFullTransactionId.
CLUSTER_XID_STRIPE_O = $(top_builddir)/src/backend/cluster/cluster_xid_stripe.o
test_cluster_xid_allocation.inc: $(top_srcdir)/src/backend/access/transam/varsup.c \
		$(top_srcdir)/src/backend/access/transam/transam.c Makefile
	awk '/^GetNewTransactionId\(/ { print "FullTransactionId"; emit=1; found++ } \
	     /^TransactionId(Precedes|FollowsOrEquals)\(/ { print "bool"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } END { if (found != 3) exit 1 }' $(filter %.c,$^) > $@.tmp
	mv $@.tmp $@

test_cluster_xid_allocation: test_cluster_xid_allocation.c unit_test.h \
		test_cluster_xid_allocation.inc $(CLUSTER_XID_STRIPE_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_XID_STRIPE_O) $(CLUSTER_UNIT_PORT_LIBS) -o $@

# Exercise the original recovery -> seed -> claim -> WAL gate. Dependency
# boundaries are controlled by the test; the admission predicates are not.
test_cluster_xid_stripe_boot.inc: $(top_srcdir)/src/backend/cluster/cluster_xid_stripe_boot.c $(top_srcdir)/src/backend/cluster/cluster_xid_stripe_xlog.c Makefile
	awk '/^typedef enum StripeMailboxOp/ { emit=1; types++ } \
	     /^typedef struct ClusterXidStripe(Lease|BootShmem) / { emit=1; types++ } \
	     /^static ClusterXidStripeBootShmem \*StripeBootShmem / { print; pointers++ } \
	     /^cluster_xid_stripe_disk_state\(/ { print "ClusterXidStripeDiskState"; emit=1; functions++ } \
	     /^stripe_stage_op\(/ { print "static uint64"; emit=1; functions++ } \
	     /^stripe_stage_seed_request\(/ { print "static void"; emit=1; functions++ } \
	     /^cluster_xid_stripe_join_progress\(/ { print "ClusterXidStripeJoinProgress"; emit=1; functions++ } \
	     /^cluster_xid_stripe_join_gate\(/ { print "ClusterXidStripeJoinVerdict"; emit=1; functions++ } \
	     /^cluster_xid_stripe_(get_activation|emit_join_wal)\(/ { print "bool"; emit=1; functions++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (types != 3 || pointers != 1 || functions != 7) exit 1 }' $(filter %.c,$^) > $@.tmp
	mv $@.tmp $@

test_cluster_xid_stripe_boot: test_cluster_xid_stripe_boot.c unit_test.h test_cluster_xid_stripe_boot.inc
	$(CC) $(CFLAGS) $(CPPFLAGS) $< -o $@

test_cluster_xid_stripe_evidence.inc: $(top_srcdir)/src/backend/cluster/cluster_xid_stripe_boot.c Makefile
	awk '/^typedef enum StripeSlotRead(Class|Purpose)/ { emit=1; types++ } \
	     /^typedef struct ClusterXidStripeLease / { emit=1; leases++ } \
	     /^typedef struct ClusterXidStripeBootShmem / { emit=1; boots++ } \
	     /^static ClusterXidStripeLease \*StripeLease / { print; pointer++ } \
	     /^static ClusterXidStripeBootShmem \*StripeBootShmem / { print; bootptr++ } \
	     /^buffer_is_all_zeros\(/ { print "static bool"; emit=1; zero++ } \
	     /^cluster_xid_stripe_lookup_incarnation_fds\(/ { print "bool"; emit=1; lookup++ } \
	     /^stripe_history_offset\(/ { print "static bool"; emit=1; history++ } \
	     /^stripe_history_read_(one|all)\(/ { print "static StripeSlotReadClass"; emit=1; history++ } \
	     /^stripe_history_archive\(/ { print "static int"; emit=1; history++ } \
	     /^stripe_history_initial_capacity\(/ { print "static int"; emit=1; history++ } \
	     /^stripe_read_slot_(one|all)\(/ { print "static StripeSlotReadClass"; emit=1; reads++ } \
	     /^stripe_lease_(tick|fail)\(/ { print "static void"; emit=1; actions++ } \
	     /^stripe_service_(claim|retire)\(/ { print "static uint32"; emit=1; writers++ } \
	     /^cluster_xid_stripe_herding_tick\(/ { print "void"; emit=1; herd++ } \
	     /^cluster_xid_stripe_herding_floor\(/ { print "FullTransactionId"; emit=1; floor++ } \
	     /^cluster_xid_stripe_lease_ready\(/ { print "bool"; emit=1; ready++ } \
	     /^cluster_xid_stripe_wait_lease\(/ { print "void"; emit=1; wait++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (history != 5 || lookup != 1 || types != 2 || zero != 1 || reads != 2 || leases != 1 || pointer != 1 || actions != 2 || ready != 1 || boots != 1 || bootptr != 1 || writers != 2 || herd != 1 || floor != 1 || wait != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_xid_stripe_evidence: test_cluster_xid_stripe_evidence.c unit_test.h \
		test_cluster_xid_stripe_evidence.inc $(CLUSTER_XID_STRIPE_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_XID_STRIPE_O) $(CLUSTER_UNIT_PORT_LIBS) -o $@

test_cluster_xid_stripe: test_cluster_xid_stripe.c unit_test.h \
		$(CLUSTER_XID_STRIPE_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_XID_STRIPE_O) \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

test_cluster_heap_horizon_create.inc: $(top_srcdir)/src/backend/access/heap/heapam_handler.c Makefile
	awk '/^heapam_relation_set_new_filelocator\(/ { print "static void"; emit=1; start++ } \
	     emit && !/^\tSMgrRelation srel;/ { print } \
	     emit && /^\t\*minmulti = GetOldestMultiXactId\(\);/ { print "}"; emit=0; finish++ } \
	     END { if (start != 1 || finish != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_heap_horizon: test_cluster_heap_horizon.c test_cluster_xid_stripe.c unit_test.h \
		test_cluster_heap_horizon_create.inc \
		$(CLUSTER_XID_STRIPE_O) $(top_srcdir)/src/backend/cluster/cluster_heap_horizon.c
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(top_srcdir)/src/backend/cluster/cluster_heap_horizon.c \
		$(CLUSTER_XID_STRIPE_O) $(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-5.22a D1: test_cluster_undo_resid — shared-undo block resource
# identity pure layer (undo resid class byte + encode/decode +
# owner-as-master routing + anti-ABA generation predicate).  Links
# cluster_hw.o for the is_undo cross-class check (real HW encoder).  The
# pure layer has no PG-backend dependencies, so nothing is stubbed beyond
# the Assert ExceptionalCondition hook.
CLUSTER_UNDO_RESID_O = $(top_builddir)/src/backend/cluster/cluster_undo_resid.o
test_cluster_undo_resid: test_cluster_undo_resid.c unit_test.h \
		$(CLUSTER_VERSION_O) $(CLUSTER_UNDO_RESID_O) $(CLUSTER_HW_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) $(CLUSTER_UNDO_RESID_O) $(CLUSTER_HW_O) \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-5.22d D4-1: test_cluster_undo_authority — dead/absent-owner undo
# serve-authority election pure layer (deterministic lowest-fresh-survivor +
# fail-closed edges).  The pure decide() has no PG-backend / GRD / GUC
# dependencies, so it links standalone (nothing stubbed beyond the Assert
# ExceptionalCondition hook).  The live-snapshot wrapper (real GRD /
# membership / epoch reads) lives in cluster_undo_authority's heavy path and
# is forward-covered by the D4-8 TAP.
CLUSTER_UNDO_AUTHORITY_O = $(top_builddir)/src/backend/cluster/cluster_undo_authority.o
test_cluster_undo_authority: test_cluster_undo_authority.c unit_test.h \
		$(CLUSTER_VERSION_O) $(CLUSTER_UNDO_AUTHORITY_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) $(CLUSTER_UNDO_AUTHORITY_O) \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-5.22e D5-1: test_cluster_undo_horizon — cluster-wide undo retention
# horizon pure fold (required-MEMBER report views -> recycle floor, U1-U16
# truth table: every unproven edge STALLS with attribution, never a local
# fallback).  Pure decision layer; scn_time_cmp is a byte-faithful local
# stub in the test (test_cluster_cr_tuple.c pattern) so cluster_scn.o's
# shmem/lwlock deps stay out.  The seqlock slot sampling, wire handler
# validation and the LMON tick live in the heavy path (D5-2/D5-3) and are
# covered by the t/370 TAP.
CLUSTER_UNDO_HORIZON_O = $(top_builddir)/src/backend/cluster/cluster_undo_horizon.o
test_cluster_snapshot_admission_horizon.inc: $(top_srcdir)/src/backend/cluster/cluster_undo_horizon_ic.c Makefile
	@awk '/^typedef struct ClusterUndoHorizonSlotShmem / { shmem=1 } \
		shmem { print } /^static ClusterUndoHorizonShmem \*UndoHorizonShmem = NULL;$$/ { shmem=0; done++ } \
		/^cluster_undo_horizon_read_admission_enforce\(SCN read_scn\)$$/ { emit=1; print "bool" } \
		emit { print } emit && /^}$$/ { done++; exit } \
		END { if (done != 2) exit 1 }' $< > $@

test_cluster_snapshot_admission_refresh.inc: $(top_srcdir)/src/backend/storage/ipc/procarray.c Makefile
	@awk '/^ClusterSnapshotRefreshFields\(Snapshot snapshot\)$$/ { emit=1; print "static inline void" } \
		emit { print } emit && /^}$$/ { done=1; exit } \
		END { if (!done) exit 1 }' $< > $@

# PGRAC: extract the actual maintenance entry and its optional internal body.
test_cluster_snapshot_admission_vacuum.inc: $(top_srcdir)/src/backend/commands/vacuum.c Makefile
	@awk '/^vac_update_datfrozenxid(_internal)?\(void\)$$/ { \
		internal = ($$0 ~ /_internal/); count++; emit=1; \
		body = body (internal ? "static void\n" : "void\n"); has_internal += internal } \
		emit { body = body $$0 "\n" } emit && /^}$$/ { emit=0 } \
		END { if (emit || count < 1 || count > 2) exit 1; \
		if (has_internal) print "static void vac_update_datfrozenxid_internal(void);"; \
		printf "%s", body }' $< > $@

test_cluster_snapshot_admission: test_cluster_snapshot_admission.c unit_test.h \
		$(srcdir)/test_cluster_snapshot_vacuum_fixture.inc test_cluster_snapshot_admission_vacuum.inc \
		test_cluster_snapshot_admission_horizon.inc test_cluster_snapshot_admission_refresh.inc \
		$(top_srcdir)/src/backend/utils/time/snapmgr.c $(top_srcdir)/src/include/utils/snapmgr.h \
		$(top_builddir)/src/backend/lib/pairingheap.o
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections $< \
		$(top_builddir)/src/backend/lib/pairingheap.o \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(CLUSTER_UNIT_PORT_LIBS) -o $@

# PGRAC: original sender and finite local report sampler, not a model of them.
test_cluster_undo_horizon_sender.inc: $(top_srcdir)/src/backend/cluster/cluster_undo_horizon_ic.c Makefile
	@awk '/^static SCN$$/ { emit=1; starts++ } \
		emit && /^\/\* ---------------- cleaner-side/ { done=1; exit } emit { print } \
		END { if (!done || starts != 1) exit 1 }' $< > $@

test_cluster_undo_horizon: test_cluster_undo_horizon.c unit_test.h test_cluster_undo_horizon_sender.inc \
		$(CLUSTER_VERSION_O) $(CLUSTER_UNDO_HORIZON_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) $(CLUSTER_UNDO_HORIZON_O) \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-5.22b D2-1/D2-3: test_cluster_undo_gcs — owner-as-master routing layer
# (D2-1: cluster_undo_block_lookup_master / _master_is_self) + the pure reader
# S-grant decision core (D2-3: cluster_undo_grant_armed / _admissible /
# _reader_pcm_*).  Links the D1 undo resid pure object, the D2 routing object,
# and the pure live-authority policy object (cluster_undo_grant_admissible
# reuses cluster_vis_live_authority_covers_policy); the test owns the
# cluster_node_id stub so the routing object links without the GUC layer.  The
# runtime acquire_shared wrapper (heavy fetch/epoch/smgr deps) lives in
# cluster_undo_gcs_grant.o, NOT here — it is forward-covered by the D2-7/D6 TAP.
CLUSTER_UNDO_GCS_O = $(top_builddir)/src/backend/cluster/cluster_undo_gcs.o
test_cluster_undo_gcs: test_cluster_undo_gcs.c unit_test.h \
		$(CLUSTER_VERSION_O) $(CLUSTER_UNDO_RESID_O) $(CLUSTER_UNDO_GCS_O) \
		$(CLUSTER_RUNTIME_VIS_POLICY_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) $(CLUSTER_UNDO_RESID_O) $(CLUSTER_UNDO_GCS_O) \
		$(CLUSTER_RUNTIME_VIS_POLICY_O) \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-5.22c D3-1/D3-2: test_cluster_undo_verdict — cross-node xid->commit_scn
# verdict taxonomy (five-value ClusterUndoVerdictKind) + the two pure mapping
# helpers (wire ClusterGcsUndoVerdictPage -> taxonomy, block-proof
# ClusterVisTtProof -> taxonomy), plus the pure contract pins the D3-2 CP3
# wiring composes (D1 resid encode/master, D2 armed gate, the version-coverage
# policy).  All pure decision objects link standalone: the taxonomy mappers +
# covers policy live in the dependency-free runtime-visibility policy object,
# resid encode/master in the D1 object, the armed gate in the D2 routing
# object; the test owns the cluster_node_id stub the routing object needs.
# The read_scn admissibility of a COMMITTED_BOUND is the D3-3 consumer's, and
# the S-grant / verdict orchestration wiring is backend-heavy and
# forward-covered by the D3-7 / D6 TAP.
test_cluster_undo_verdict: test_cluster_undo_verdict.c unit_test.h \
		$(CLUSTER_VERSION_O) $(CLUSTER_UNDO_RESID_O) $(CLUSTER_UNDO_GCS_O) \
		$(CLUSTER_RUNTIME_VIS_POLICY_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) $(CLUSTER_UNDO_RESID_O) $(CLUSTER_UNDO_GCS_O) \
		$(CLUSTER_RUNTIME_VIS_POLICY_O) \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-7.1 D3-a: test_cluster_mxid_stripe — truth tables for the mxid
# stripe pure derivation layer (half-space origin derivation / striped
# candidate arithmetic incl. 2^32 wrap + InvalidMultiXactId skip /
# half-space guardrail predicate / runtime latch wrappers / "PGXM"
# activation-slot extension record integrity, which pulls in libpgport
# for CRC32C).  Links cluster_mxid_stripe.o standalone; stubs the boot
# lazy latch to a no-op.
CLUSTER_MXID_STRIPE_O = $(top_builddir)/src/backend/cluster/cluster_mxid_stripe.o
test_cluster_mxid_stripe: test_cluster_mxid_stripe.c unit_test.h \
		$(CLUSTER_MXID_STRIPE_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_MXID_STRIPE_O) \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# spec-7.1 D3-b (A1): test_cluster_multixact_served — visibility truth table
# for the pure served-verdict combination resolver.  Links
# cluster_multixact_served.o standalone; the test provides a local scn_time_cmp
# stub (as test_cluster_visibility_decide_scn) so cluster_scn.o's PG-core deps
# are not dragged in.
CLUSTER_MULTIXACT_SERVED_O = $(top_builddir)/src/backend/cluster/cluster_multixact_served.o
test_cluster_multixact_served: test_cluster_multixact_served.c unit_test.h \
		$(CLUSTER_MULTIXACT_SERVED_O) $(CLUSTER_VIS_VERDICT_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_MULTIXACT_SERVED_O) \
		$(CLUSTER_VIS_VERDICT_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

# Executable U1-U12 refusal choreography.  The test links the
# dependency-light sequencer that bufmgr.c consumes; no production source is
# opened or scanned by the test process.
BUFMGR_BARRIER_O = $(top_builddir)/src/backend/storage/buffer/bufmgr_barrier.o
test_cluster_share_barrier: test_cluster_share_barrier.c unit_test.h \
		$(CLUSTER_VERSION_O) $(BUFMGR_BARRIER_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) $(BUFMGR_BARRIER_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

TABLEAM_BARRIER_O = $(top_builddir)/src/backend/access/table/tableam_barrier.o
test_cluster_heap_barrier: test_cluster_heap_barrier.c unit_test.h \
		$(CLUSTER_VERSION_O) $(TABLEAM_BARRIER_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(CLUSTER_VERSION_O) $(TABLEAM_BARRIER_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

test_cluster_port_runtime: test_cluster_port_runtime.c unit_test.h
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_UNIT_PORT_LIBS) -o $@

# Append after the source prerequisites so recipes using $< still compile
# their test source. Changes to the logging boundary must relink every test.
$(TESTS): cluster_unit_port_stubs.o

# PGRAC: value-owned recovery carriers require consistent test/product layouts.
# Author: SqlRush <sqlrush@gmail.com>
test_cluster_recovery_serial test_cluster_control_root test_cluster_wal_retention \
test_cluster_thread_recovery_authority test_cluster_control_ir: \
	$(top_srcdir)/src/include/cluster/cluster_ir.h
test_cluster_control_root test_cluster_reconfig: \
	$(top_srcdir)/src/include/cluster/cluster_thread_recovery.h
$(CLUSTER_THREAD_RECOVERY_AUTHORITY_O) test_cluster_wal_retention \
test_cluster_control_root test_cluster_thread_recovery_authority: \
	$(top_srcdir)/src/include/cluster/cluster_wal_retention.h \
	$(top_srcdir)/src/include/cluster/cluster_ir.h

# PGRAC: native configuration carriers must match the linked production ABI.
# Author: SqlRush <sqlrush@gmail.com>
test_cluster_shared_config test_cluster_config_delivery_driver \
test_cluster_control_root test_cluster_cf_authority: \
	$(top_srcdir)/src/include/cluster/cluster_shared_config.h

# Typed cold recovery tests use the real plan and explicit owner boundaries.
# Author: SqlRush <sqlrush@gmail.com>
CLUSTER_COLD_PLAN_SPLIT_O = test_cluster_cold_recovery_plan_store_core.o test_cluster_cold_recovery_plan_seal_core.o \
	test_cluster_cold_recovery_plan_space_core.o test_cluster_cold_recovery_plan_schedule_core.o
CLUSTER_COLD_PLAN_O = test_cluster_cold_recovery_plan_core.o $(CLUSTER_COLD_PLAN_SPLIT_O)

test_cluster_scn: $(CLUSTER_COLD_PLAN_O) $(CLUSTER_UNIT_PORT_LIBS)

test_cluster_cold_recovery_plan_core.o: $(top_srcdir)/src/backend/cluster/cluster_cold_recovery_plan.c \
		$(top_srcdir)/src/include/cluster/cluster_cold_recovery_plan_internal.h \
		$(top_srcdir)/src/include/cluster/cluster_cold_recovery.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -DUSE_CLUSTER_UNIT -c $< -o $@

test_cluster_cold_recovery_plan: test_cluster_cold_recovery_plan.c unit_test.h \
		test_cluster_cold_recovery_plan_fixture.h $(CLUSTER_COLD_PLAN_O) cluster_unit_port_stubs.o \
		$(top_srcdir)/src/include/cluster/cluster_cold_recovery.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -DUSE_CLUSTER_UNIT $< $(CLUSTER_COLD_PLAN_O) \
		$(CLUSTER_UNIT_PORT_LIBS) $(LDFLAGS) -o $@

test_cluster_cold_recovery_plan_store_core.o: $(top_srcdir)/src/backend/cluster/cluster_cold_recovery_plan_store.c \
		$(top_srcdir)/src/include/cluster/cluster_cold_recovery_plan_internal.h \
		$(top_srcdir)/src/include/cluster/cluster_cold_recovery.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -DUSE_CLUSTER_UNIT -c $< -o $@

test_cluster_cold_recovery_plan_seal_core.o: $(top_srcdir)/src/backend/cluster/cluster_cold_recovery_plan_seal.c \
		$(top_srcdir)/src/include/cluster/cluster_cold_recovery_plan_internal.h \
		$(top_srcdir)/src/include/cluster/cluster_cold_recovery.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -DUSE_CLUSTER_UNIT -c $< -o $@

test_cluster_cold_recovery_plan_space_core.o: $(top_srcdir)/src/backend/cluster/cluster_cold_recovery_plan_space.c \
		$(top_srcdir)/src/include/cluster/cluster_cold_recovery_plan_internal.h \
		$(top_srcdir)/src/include/cluster/cluster_cold_recovery.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -DUSE_CLUSTER_UNIT -c $< -o $@

test_cluster_cold_recovery_plan_schedule_core.o: $(top_srcdir)/src/backend/cluster/cluster_cold_recovery_plan_schedule.c \
		$(top_srcdir)/src/include/cluster/cluster_cold_recovery_plan_internal.h \
		$(top_srcdir)/src/include/cluster/cluster_cold_recovery.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -DUSE_CLUSTER_UNIT -c $< -o $@

test_cluster_cold_recovery_space: test_cluster_cold_recovery_space.c unit_test.h \
		test_cluster_cold_recovery_space_fixture.h $(CLUSTER_COLD_PLAN_O) \
		cluster_unit_port_stubs.o $(top_srcdir)/src/include/cluster/cluster_cold_recovery.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -DUSE_CLUSTER_UNIT $< $(CLUSTER_COLD_PLAN_O) \
		$(CLUSTER_UNIT_PORT_LIBS) $(LDFLAGS) -o $@

test_cluster_cold_recovery_space_refail: test_cluster_cold_recovery_space_refail.c unit_test.h \
		test_cluster_cold_recovery_space_gen.h test_cluster_cold_recovery_space_sim.h \
		$(CLUSTER_COLD_PLAN_O) cluster_unit_port_stubs.o \
		$(top_srcdir)/src/include/cluster/cluster_cold_recovery.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -DUSE_CLUSTER_UNIT $< $(CLUSTER_COLD_PLAN_O) \
		$(CLUSTER_UNIT_PORT_LIBS) $(LDFLAGS) -o $@

CLUSTER_COLD_DECODE_O = test_cluster_cold_recovery_decode_core.o

$(CLUSTER_COLD_DECODE_O): $(top_srcdir)/src/backend/cluster/cluster_cold_recovery_decode.c \
		$(top_srcdir)/src/include/cluster/cluster_cold_recovery.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -DUSE_CLUSTER_UNIT -c $< -o $@

test_cluster_cold_recovery_decode: test_cluster_cold_recovery_decode.c unit_test.h $(CLUSTER_COLD_DECODE_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		cluster_unit_port_stubs.o $(top_srcdir)/src/include/cluster/cluster_cold_recovery.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -DUSE_CLUSTER_UNIT $< $(CLUSTER_COLD_DECODE_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) $(LDFLAGS) -o $@

CLUSTER_COLD_STARTUP_O = test_cluster_cold_recovery_startup_core.o test_cluster_cold_recovery_startup_plan_core.o $(CLUSTER_COLD_PLAN_SPLIT_O)

test_cluster_cold_recovery_startup_core.o: $(top_srcdir)/src/backend/cluster/cluster_cold_recovery_startup.c \
		$(top_srcdir)/src/include/cluster/cluster_cold_recovery_census.h \
		$(top_srcdir)/src/include/cluster/cluster_cold_recovery.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -DUSE_CLUSTER_UNIT -c $< -o $@

test_cluster_cold_recovery_startup_plan_core.o: $(top_srcdir)/src/backend/cluster/cluster_cold_recovery_plan.c \
		$(top_srcdir)/src/include/cluster/cluster_cold_recovery_plan_internal.h \
		$(top_srcdir)/src/include/cluster/cluster_cold_recovery.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -DUSE_CLUSTER_UNIT -c $< -o $@

test_cluster_cold_recovery_startup: test_cluster_cold_recovery_startup.c unit_test.h $(CLUSTER_COLD_STARTUP_O) \
		test_cluster_cold_recovery_startup_boundary.h \
		$(top_srcdir)/src/include/cluster/cluster_cold_recovery_census.h \
		cluster_unit_port_stubs.o $(top_srcdir)/src/include/cluster/cluster_cold_recovery.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -DUSE_CLUSTER_UNIT $< $(CLUSTER_COLD_STARTUP_O) \
		$(CLUSTER_UNIT_PORT_LIBS) $(LDFLAGS) -o $@

D_COLD_REFAIL_O = test_cluster_cold_recovery_refail_plan_core.o $(CLUSTER_COLD_PLAN_SPLIT_O)

test_cluster_cold_recovery_refail_plan_core.o: $(top_srcdir)/src/backend/cluster/cluster_cold_recovery_plan.c \
		$(top_srcdir)/src/include/cluster/cluster_cold_recovery_plan_internal.h \
		$(top_srcdir)/src/include/cluster/cluster_cold_recovery.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -DUSE_CLUSTER_UNIT -c $< -o $@

test_cluster_cold_recovery_refail: test_cluster_cold_recovery_refail.c unit_test.h $(D_COLD_REFAIL_O) \
		cluster_unit_port_stubs.o $(top_srcdir)/src/include/cluster/cluster_cold_recovery.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -DUSE_CLUSTER_UNIT $< $(D_COLD_REFAIL_O) \
		$(CLUSTER_UNIT_PORT_LIBS) $(LDFLAGS) -o $@

D_COLD_REPLAY_O = test_cluster_cold_recovery_replay_core.o test_cluster_cold_recovery_replay_plan_core.o $(CLUSTER_COLD_PLAN_SPLIT_O)

test_cluster_cold_recovery_replay_core.o: $(top_srcdir)/src/backend/cluster/cluster_cold_recovery_replay.c \
		$(top_srcdir)/src/include/cluster/cluster_cold_recovery.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -DUSE_CLUSTER_UNIT -c $< -o $@

test_cluster_cold_recovery_replay_plan_core.o: $(top_srcdir)/src/backend/cluster/cluster_cold_recovery_plan.c \
		$(top_srcdir)/src/include/cluster/cluster_cold_recovery_plan_internal.h \
		$(top_srcdir)/src/include/cluster/cluster_cold_recovery.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -DUSE_CLUSTER_UNIT -c $< -o $@

test_cluster_cold_recovery_replay: test_cluster_cold_recovery_replay.c unit_test.h $(D_COLD_REPLAY_O) \
		cluster_unit_port_stubs.o $(top_srcdir)/src/include/cluster/cluster_cold_recovery.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -DUSE_CLUSTER_UNIT $< $(D_COLD_REPLAY_O) \
		$(CLUSTER_UNIT_PORT_LIBS) $(LDFLAGS) -o $@

# Native reader and typed block consumer; storage is an explicit fixture.
# Author: SqlRush <sqlrush@gmail.com>
test_cluster_typed_redo_reader.inc: $(top_srcdir)/src/backend/access/transam/xlogutils.c Makefile
	awk '/^XLogReadBufferForRedoExtended\(/ { print "XLogRedoAction"; emit=1; count++ } emit { print } /^}/ { emit=0 } END { if (count != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_typed_redo_fpi.inc: $(top_srcdir)/src/backend/access/transam/xlog.c Makefile
	awk 'BEGIN { print "static void test_native_fpi_redo(XLogReaderState *record) { uint8 info = XLogRecGetInfo(record) & ~XLR_INFO_MASK;" } \
	     /for \(uint8 block_id = 0; block_id <= XLogRecMaxBlockId\(record\); block_id\+\+\)/ { emit=1; count++ } \
	     emit { print; line=$$0; opens=gsub(/\{/, "", line); line=$$0; closes=gsub(/\}/, "", line); depth+=opens-closes; if (opens) started=1; if (started && depth==0) emit=0 } \
	     END { print "}"; if (count != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_typed_redo: test_cluster_typed_redo.c unit_test.h test_cluster_typed_redo_reader.inc \
		test_cluster_typed_redo_fpi.inc \
		$(top_srcdir)/src/backend/cluster/cluster_page_cold_redo.c \
		$(top_srcdir)/src/include/cluster/cluster_page_cold_redo.h
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_UNIT_PORT_LIBS) $(LDFLAGS) -o $@

# Original constructor bodies and page helpers; buffer I/O is the fixture.
test_cluster_cold_init_native.inc: $(top_srcdir)/src/backend/access/hash/hashutil.c \
		$(top_srcdir)/src/backend/access/hash/hashpage.c \
		$(top_srcdir)/src/backend/access/hash/hashovfl.c \
		$(top_srcdir)/src/backend/access/hash/hash_xlog.c \
		$(top_srcdir)/src/backend/access/brin/brin_pageops.c \
		$(top_srcdir)/src/backend/access/brin/brin_revmap.c \
		$(top_srcdir)/src/backend/access/brin/brin_xlog.c \
		$(top_srcdir)/src/backend/access/gin/ginutil.c \
		$(top_srcdir)/src/backend/access/gin/ginxlog.c \
		$(top_srcdir)/src/backend/access/gist/gistutil.c \
		$(top_srcdir)/src/backend/access/gist/gistxlog.c \
		$(top_srcdir)/src/backend/access/spgist/spgutils.c \
		$(top_srcdir)/src/backend/access/spgist/spgdoinsert.c \
		$(top_srcdir)/src/backend/access/spgist/spgxlog.c \
		$(top_srcdir)/src/backend/commands/sequence.c Makefile
	awk '/^(_hash_spareindex|_hash_get_totalbuckets|_hash_pageinit|_hash_initbuf|_hash_init_metabuffer|_hash_initbitmapbuffer|hash_xlog_init_meta_page|hash_xlog_init_bitmap_page|hash_xlog_add_ovfl_page|hash_xlog_split_allocate_page|brin_page_init|brin_metapage_init|brinSetHeapBlockItemptr|brin_xlog_createidx|brin_xlog_insert_update|brin_xlog_revmap_extend|GinInitPage|GinInitBuffer|GinInitMetabuffer|ginRedoCreatePTree|ginRedoUpdateMetapage|ginRedoInsertListPage|ginRedoDeleteListPages|gistinitpage|GISTInitBuffer|gistfillbuffer|gistRedoClearFollowRight|decodePageSplitRecord|gistRedoPageSplitRecord|SpGistInitPage|SpGistInitBuffer|spgFormDeadTuple|spgUpdateNodeLink|cmpOffsetNumbers|spgPageIndexMultiDelete|fillFakeState|addOrReplaceTuple|spgRedoAddLeaf|spgRedoMoveLeafs|spgRedoAddNode|spgRedoSplitTuple|spgRedoPickSplit|seq_redo)\(/ { print previous; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } { previous=$$0 } END { if (found != 43) exit 1 }' $(filter %.c,$^) > $@.tmp
	mv $@.tmp $@
test_cluster_cold_init_redo: test_cluster_cold_init_redo.c test_cluster_cold_init_native.inc unit_test.h \
		test_cluster_space_bufpage_product.o $(CLUSTER_UNIT_PORT_LIBS)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< test_cluster_space_bufpage_product.o \
		$(CLUSTER_UNIT_PORT_LIBS) $(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(LDFLAGS) -o $@

# D's typed-cold input validation and original I/O/completion owners.
test_cluster_cold_recovery_validate: test_cluster_cold_recovery_validate.c unit_test.h \
		$(CLUSTER_COLD_PLAN_O) cluster_unit_port_stubs.o \
		$(top_srcdir)/src/include/cluster/cluster_cold_recovery.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -DUSE_CLUSTER_UNIT $< $(CLUSTER_COLD_PLAN_O) \
		$(CLUSTER_UNIT_PORT_LIBS) $(LDFLAGS) -o $@

test_cluster_cold_recovery_io_core.o: $(top_srcdir)/src/backend/cluster/cluster_cold_recovery_io.c \
		$(top_srcdir)/src/include/cluster/cluster_cold_recovery.h \
		$(top_srcdir)/src/include/cluster/cluster_cold_recovery_census.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -DUSE_CLUSTER_UNIT -c $< -o $@

test_cluster_cold_recovery_io test_cluster_cold_recovery_complete: %: %.c unit_test.h \
		test_cluster_cold_recovery_io_boundary.h test_cluster_cold_recovery_io_core.o \
		$(CLUSTER_COLD_PLAN_O) cluster_unit_port_stubs.o \
		$(top_srcdir)/src/include/cluster/cluster_cold_recovery.h \
		$(top_srcdir)/src/include/cluster/cluster_cold_recovery_census.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -DUSE_CLUSTER_UNIT $< test_cluster_cold_recovery_io_core.o \
		$(CLUSTER_COLD_PLAN_O) $(CLUSTER_UNIT_PORT_LIBS) $(LDFLAGS) -o $@

test_cluster_recovery_merge_seal test_cluster_recovery_merge_complete: %: %.c unit_test.h \
		test_cluster_recovery_merge_seal_boundary.h test_cluster_recovery_merge_cold_fixture.h \
		$(top_srcdir)/src/backend/cluster/cluster_recovery_merge.c \
		$(top_srcdir)/src/include/cluster/cluster_recovery_merge.h \
		$(top_srcdir)/src/include/cluster/cluster_recovery_plan.h cluster_unit_port_stubs.o
	$(CC) $(CFLAGS) $(CPPFLAGS) -DUSE_CLUSTER_UNIT $< $(CLUSTER_UNIT_PORT_LIBS) $(LDFLAGS) -o $@

# The same fork/exec/wait path as original native creation, with real children.
test_cluster_initdb_cohort: test_cluster_initdb_cohort.c unit_test.h \
		$(top_srcdir)/src/backend/cluster/cluster_initdb_cohort.c \
		$(top_srcdir)/src/backend/cluster/cluster_initdb_tree.c \
		$(top_srcdir)/src/backend/cluster/cluster_initdb_origin.c \
		$(top_srcdir)/src/common/file_perm.c cluster_unit_port_stubs.o
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections $< \
		$(top_srcdir)/src/backend/cluster/cluster_initdb_tree.c \
		$(top_srcdir)/src/backend/cluster/cluster_initdb_origin.c \
		$(top_srcdir)/src/common/file_perm.c \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(LDFLAGS) \
		$(CLUSTER_UNIT_CRYPTOHASH_O) $(CLUSTER_UNIT_PORT_LIBS) $(filter-out -lpgcommon -lpgport,$(LIBS)) -o $@

# Original immutable claim/anchor persistence with syscall faults.
test_cluster_initdb_origin: test_cluster_initdb_origin.c unit_test.h \
		$(top_srcdir)/src/backend/cluster/cluster_initdb_origin.c \
		$(top_srcdir)/src/backend/cluster/cluster_initdb_origin_private.h \
		$(top_srcdir)/src/common/file_perm.c cluster_unit_port_stubs.o
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections $< \
		$(top_srcdir)/src/common/file_perm.c \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(LDFLAGS) $(CLUSTER_UNIT_PORT_LIBS) -o $@

# Real native control codec and frontend hash provider for pure cohort checks.
test_cluster_initdb_common: test_cluster_initdb_common.c unit_test.h \
		$(top_srcdir)/src/backend/cluster/cluster_initdb_common.c \
		$(top_srcdir)/src/backend/cluster/cluster_initdb_common_private.h \
		$(top_srcdir)/src/backend/cluster/cluster_cf_authority.c cluster_unit_port_stubs.o
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections $< \
		$(top_srcdir)/src/backend/cluster/cluster_initdb_common.c \
		$(top_srcdir)/src/backend/cluster/cluster_cf_authority.c \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(LDFLAGS) $(CLUSTER_UNIT_CRYPTOHASH_O) \
		$(CLUSTER_UNIT_PORT_LIBS) $(filter-out -lpgcommon -lpgport,$(LIBS)) -o $@

# Execute the complete production entry body, retaining all legacy branches.
test_cluster_catalog_startup_entry.inc: $(top_srcdir)/src/backend/cluster/cluster_catalog_bootstrap.c
	awk '/^cluster_catalog_startup_prepare\(void\)/ { print "void"; emit=1; n++ } emit { print } /^}/ { emit=0 } END { if(n!=1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_catalog_startup: test_cluster_catalog_startup.c unit_test.h \
		test_cluster_catalog_startup_entry.inc \
		$(top_srcdir)/src/include/cluster/cluster_catalog_startup.h \
		$(top_srcdir)/src/common/cluster_catalog_verify.c \
		$(top_srcdir)/src/common/cluster_catalog_init.c \
		$(top_srcdir)/src/common/cluster_catalog_manifest.c \
		$(top_srcdir)/src/backend/cluster/cluster_catalog_startup_input.c \
		$(top_srcdir)/src/backend/cluster/cluster_initdb_common.c \
		$(top_srcdir)/src/backend/cluster/cluster_cf_authority.c cluster_unit_port_stubs.o
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections $< \
		$(top_srcdir)/src/common/cluster_catalog_verify.c \
		$(top_srcdir)/src/common/cluster_catalog_init.c \
		$(top_srcdir)/src/common/cluster_catalog_manifest.c \
		$(top_srcdir)/src/backend/cluster/cluster_catalog_startup_input.c \
		$(top_srcdir)/src/backend/cluster/cluster_initdb_common.c \
		$(top_srcdir)/src/backend/cluster/cluster_cf_authority.c \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(LDFLAGS) $(top_builddir)/src/common/libpgcommon.a \
		$(CLUSTER_UNIT_PORT_LIBS) $(filter-out -lpgcommon -lpgport,$(LIBS)) -o $@

# Original allocator images through the unchanged authority consumers.
test_cluster_catalog_init: test_cluster_catalog_init.c unit_test.h \
		$(top_srcdir)/src/include/cluster/cluster_catalog_init.h \
		$(top_srcdir)/src/common/cluster_catalog_init.c \
		$(top_srcdir)/src/backend/cluster/cluster_oid_lease.c \
		$(top_srcdir)/src/backend/cluster/cluster_xid_authority.c \
		$(top_srcdir)/src/backend/cluster/cluster_xid_prehistory.c cluster_unit_port_stubs.o
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections $< \
		$(top_srcdir)/src/common/cluster_catalog_init.c \
		$(top_srcdir)/src/backend/cluster/cluster_oid_lease.c \
		$(top_srcdir)/src/backend/cluster/cluster_xid_authority.c \
		$(top_srcdir)/src/backend/cluster/cluster_xid_prehistory.c \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(LDFLAGS) $(CLUSTER_UNIT_PORT_LIBS) -o $@

# Strict initial manifest decoder with the actual original producer.
test_cluster_catalog_manifest: test_cluster_catalog_manifest.c unit_test.h \
		$(top_srcdir)/src/include/cluster/cluster_catalog_manifest.h \
		$(top_srcdir)/src/common/cluster_catalog_manifest.c \
		$(top_srcdir)/src/backend/cluster/cluster_initdb_common.c \
		$(top_srcdir)/src/backend/cluster/cluster_initdb_common_private.h \
		$(top_srcdir)/src/backend/cluster/cluster_cf_authority.c cluster_unit_port_stubs.o \
		$(top_builddir)/src/common/libpgcommon.a
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections $< \
		$(top_srcdir)/src/common/cluster_catalog_manifest.c \
		$(top_srcdir)/src/backend/cluster/cluster_initdb_common.c \
		$(top_srcdir)/src/backend/cluster/cluster_cf_authority.c \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(LDFLAGS) $(top_builddir)/src/common/libpgcommon.a \
		$(CLUSTER_UNIT_PORT_LIBS) $(filter-out -lpgcommon -lpgport,$(LIBS)) -o $@

# Bounded original-tree observation with real filesystem identities.
test_cluster_initdb_tree: test_cluster_initdb_tree.c unit_test.h \
		$(top_srcdir)/src/backend/cluster/cluster_initdb_tree.c \
		$(top_srcdir)/src/backend/cluster/cluster_initdb_tree_private.h cluster_unit_port_stubs.o
	$(CC) $(CFLAGS) $(CPPFLAGS) $< \
		$(LDFLAGS) $(CLUSTER_UNIT_CRYPTOHASH_O) $(CLUSTER_UNIT_PORT_LIBS) \
		$(filter-out -lpgcommon -lpgport,$(LIBS)) -o $@
# Compile the actual native entry bodies; no duplicated routing predicate.
test_cluster_storage_sql_route.inc: $(top_srcdir)/src/backend/tcop/postgres.c \
		$(top_srcdir)/src/backend/executor/execMain.c
	awk '/^start_xact_command\(void\)/ { print "static void"; emit=1; n++ } \
	     emit { print } /^}/ { emit=0 } END { if(n!=1) exit 1 }' $(word 1,$^) > $@.tmp
	awk '/^ExecutorStart\(QueryDesc / { print "void"; emit=1; n++ } \
	     emit { print } /^}/ { emit=0 } END { if(n!=1) exit 1 }' $(word 2,$^) >> $@.tmp
	mv $@.tmp $@

test_cluster_storage_sql_route: test_cluster_storage_sql_route.c unit_test.h \
		test_cluster_storage_sql_route.inc
	$(CC) $(CFLAGS) $(CPPFLAGS) $< -o $@

test_cluster_storage_backend: test_cluster_storage_backend.c unit_test.h \
		$(top_srcdir)/src/backend/cluster/cluster_storage_quorum_backend.c
	$(CC) $(CFLAGS) $(CPPFLAGS) $< -o $@

# Original catalog source I/O and exclusive publication use actual files.
test_cluster_initdb_catalog: test_cluster_initdb_catalog.c unit_test.h \
		$(top_srcdir)/src/backend/cluster/cluster_initdb_catalog.c \
		$(top_srcdir)/src/backend/cluster/cluster_initdb_catalog_private.h \
		$(top_srcdir)/src/backend/cluster/cluster_initdb_origin.c \
		$(top_srcdir)/src/common/cluster_catalog_init.c cluster_unit_port_stubs.o
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections $< \
		$(top_srcdir)/src/common/cluster_catalog_init.c $(top_srcdir)/src/common/file_perm.c \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(LDFLAGS) $(CLUSTER_UNIT_PORT_LIBS) -o $@

# Exact private bootstrap observation layout shared by backend and fixture.
$(top_builddir)/src/backend/cluster/cluster_control_bootstrap.o: \
	$(top_srcdir)/src/backend/cluster/cluster_control_bootstrap_private.h

.PHONY: generated-analysis-inputs
generated-analysis-inputs: $(CLUSTER_ANALYSIS_INPUTS)
	@for input in $(CLUSTER_ANALYSIS_INPUTS); do test -s "$$input" || exit 1; done

# Native index CR owner; boundaries have dedicated snapshot/buffer/R4 suites.
test_cluster_heap_cr_reuse: test_cluster_heap_cr_reuse.c unit_test.h test_cluster_heap_cr_reuse_owner.inc test_cluster_heap_cr_reuse_handler.inc test_cluster_heap_cr_reuse_scratch.inc test_cluster_heap_small_scn.inc
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(R4_RUNTIME_VIS_TEST_DEAD_STRIP) -o $@


test_cluster_heap_cr_reuse_owner.inc: $(top_srcdir)/src/backend/access/heap/heapam.c Makefile
	awk '/^(heap_index_cr_eligible|heap_index_cr_scope_matches|heap_index_cr_page_supported)\(/ { print "static bool"; emit=1; found++ } \
	     /^heap_index_cr_recheck\(/ { print "static void"; emit=1; found++ } \
	     /^heap_index_fetch_cr_result\(/ { print "bool"; emit=1; found++ } \
	     /^heap_index_publish_cr_result\(/ { print "void"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } END { if (found != 6) exit 1 }' $< > $@.tmp
	mv $@.tmp $@


test_cluster_heap_cr_reuse_handler.inc: $(top_srcdir)/src/backend/access/heap/heapam_handler.c Makefile
	awk '/^(heapam_index_fetch_reset|heapam_index_fetch_end)\(/ { print "static void"; emit=1; found++ } \
	     /^heapam_index_fetch_tuple_internal(_impl)?\(/ { print "static TableIndexFetchTupleResult"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } END { if (found != 4) exit 1 }' $< > $@.tmp
	mv $@.tmp $@


test_cluster_heap_cr_reuse_scratch.inc: $(top_srcdir)/src/backend/access/heap/heapam.c Makefile
	awk '/^(heap_hot_r4_scratch_page_valid|heap_hot_r4_search_scratch)\(/ { print "static bool"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } END { if (found != 2) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

# PGRAC: execute the real two-branch VACUUM scan and cutoff publication.
test_cluster_vacuum_shared_mx.inc: $(top_srcdir)/src/backend/access/heap/vacuumlazy.c $(srcdir)/extract_vacuum_mx_fixture.py Makefile
	python3 $(srcdir)/extract_vacuum_mx_fixture.py $< > $@

test_cluster_vacuum_shared_mx: test_cluster_vacuum_shared_mx.c test_cluster_heap_maintenance_policy.inc unit_test.h \
		$(srcdir)/cluster_vacuum_mx_test_stubs.h test_cluster_vacuum_shared_mx.inc
	$(CC) $(CFLAGS) $(CPPFLAGS) -I$(srcdir) $< $(CLUSTER_UNIT_PORT_LIBS) -o $@

test_cluster_heap_maintenance.inc: $(top_srcdir)/src/backend/access/heap/vacuumlazy.c \
		$(top_srcdir)/src/backend/access/heap/heapam_visibility.c \
		$(top_srcdir)/src/backend/access/heap/visibilitymap.c \
		$(top_srcdir)/src/backend/cluster/cluster_visibility_verdict.c \
		$(srcdir)/extract_heap_maintenance_fixture.py $(srcdir)/extract_vacuum_mx_fixture.py
	python3 $(srcdir)/extract_heap_maintenance_fixture.py $(top_srcdir)/src/backend > $@

test_cluster_heap_maintenance: test_cluster_heap_maintenance.c unit_test.h test_cluster_heap_maintenance.inc
	$(CC) $(CFLAGS) $(CPPFLAGS) -I$(srcdir) $< $(CLUSTER_UNIT_PORT_LIBS) -o $@

test_cluster_vm_read_visibility.inc: $(top_srcdir)/src/backend/access/heap/visibilitymap.c \
		$(top_srcdir)/src/backend/executor/nodeIndexonlyscan.c \
		$(top_srcdir)/src/backend/executor/nodeBitmapHeapscan.c \
		$(top_srcdir)/src/backend/access/heap/heapam.c \
		$(top_srcdir)/src/backend/access/heap/heapam_handler.c \
		$(top_srcdir)/src/backend/utils/adt/selfuncs.c \
		$(top_srcdir)/contrib/pgstattuple/pgstatapprox.c \
		$(srcdir)/extract_vm_read_fixture.py $(srcdir)/extract_vacuum_mx_fixture.py
	python3 $(srcdir)/extract_vm_read_fixture.py $(top_srcdir)/src/backend > $@

test_cluster_vm_read_visibility: test_cluster_vm_read_visibility.c unit_test.h test_cluster_vm_read_visibility.inc
	$(CC) $(CFLAGS) $(CPPFLAGS) -I$(srcdir) $< $(CLUSTER_UNIT_PORT_LIBS) -o $@

# PGRAC: reuse the actual pure relation policy in existing native fixtures.
test_cluster_heap_maintenance_policy.inc: $(top_srcdir)/src/backend/access/heap/visibilitymap.c Makefile
	awk '/^cluster_heap_maintenance_restricted\(/ { print "bool"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } END { if (found != 1) exit 1 }' $< > $@

# Real peer reader dispatch and the unchanged backend-only S rejection.
test_cluster_ko_space.inc: $(top_srcdir)/src/backend/cluster/cluster_space_storage.c \
        $(top_srcdir)/src/backend/cluster/cluster_pcm_lock.c \
        $(srcdir)/extract_ko_space_fixture.py $(srcdir)/extract_vacuum_mx_fixture.py
	python3 $(srcdir)/extract_ko_space_fixture.py $(top_srcdir)/src/backend > $@

# Exact holder observations run through the original GES work consumer.
test_cluster_ges_holder: test_cluster_ges_holder.c unit_test.h \
		$(top_srcdir)/src/backend/cluster/cluster_ges_holder.c \
		$(top_srcdir)/src/include/cluster/cluster_ges_holder.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections $< \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(CLUSTER_UNIT_PORT_LIBS) -o $@

# Focused object-drain registry observation, preserving the legacy structural tests.
test_cluster_ko_relation_scan test_cluster_ko_current_admission: %: %.c test_cluster_pcm_lock.c unit_test.h test_cluster_pcm_wait_consumer.inc \
		test_cluster_pcm_master_durable.inc \
		test_cluster_pcm_settlement_ingress.inc \
		test_cluster_page_wal_product.o test_cluster_page_data_stable.o \
		$(top_srcdir)/src/include/cluster/cluster_pi_write.h \
		test_cluster_pcm_stop_fields.inc \
		test_cluster_pcm_master_receipt.inc \
		test_cluster_pcm_predecessor_consumer.inc \
		test_cluster_pcm_source_owner_layout.inc \
		test_cluster_pcm_source_replay.inc \
		test_cluster_pcm_source_replay_consumer.inc \
		test_cluster_pcm_ready_scheduler.inc \
		test_cluster_pcm_lms_intent_pump.inc \
		test_cluster_pcm_lms_intent_wait.inc \
		$(CLUSTER_VERSION_O) test_cluster_pcm_lock_clock_product.o $(CLUSTER_RESOURCE_X_IDENTITY_O) \
		$(CLUSTER_RESOURCE_X_NODE_WIRE_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections \
		-DGCS_BLOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_gcs_block.c"' \
		-DPCM_LOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_pcm_lock.c"' \
		$< \
		test_cluster_page_wal_product.o test_cluster_page_data_stable.o \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) \
		$(CLUSTER_VERSION_O) test_cluster_pcm_lock_clock_product.o $(CLUSTER_RESOURCE_X_IDENTITY_O) \
		$(CLUSTER_RESOURCE_X_NODE_WIRE_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a \
		$(CLUSTER_UNIT_PORT_LIBS) -o $@

TESTS += test_cluster_ko_cancel test_cluster_ges_release test_cluster_grd_ko_cancel test_cluster_acquire_ko_cancel
TESTS += test_cluster_ko_ready_owner test_cluster_ko_drop_io
all: test_cluster_ko_cancel test_cluster_ges_release test_cluster_grd_ko_cancel test_cluster_acquire_ko_cancel \
		test_cluster_ko_ready_owner test_cluster_ko_drop_io

# Original S5 receipt -> LOCALLOCK registration -> KO binding reader.
TESTS += test_cluster_ax_binding
all: test_cluster_ax_binding
test_cluster_ax_binding: test_cluster_ax_binding_native.inc test_cluster_ax_binding_grant.inc
test_cluster_ax_binding_native.inc: $(top_srcdir)/src/backend/storage/lmgr/lock.c Makefile
	awk '/^cluster_lock_current_ax_binding\(/ { print "bool"; emit=1; n++ } \
	     /^pgrac_cluster_post_native_register\(/ { print "static void"; emit=1; n++ } \
	     emit { print } emit && /^}/ { emit=0 } END { if (n != 2 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
test_cluster_ax_binding_grant.inc: $(top_srcdir)/src/backend/cluster/cluster_ges.c Makefile
	awk '/^ges_request_(holder_epoch|holder_request_id|shard_master_generation)\(/ { print "static inline uint64"; emit=1; n++ } \
	     /^(ges_request_grant_is_current|ges_cf_request_is_canonical)\(/ { print "static bool"; emit=1; n++ } \
	     /^cluster_ges_(relation_grant_is_current|retained_grant_check)\(/ { print "bool"; emit=1; n++ } \
	     emit { print } emit && /^}/ { emit=0 } END { if (n != 7 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

# Native lifecycle consumers, copied verbatim; surrounding hash/GES are fixtures.
test_cluster_ko_native_upgrade.inc: $(top_srcdir)/src/backend/storage/lmgr/lock.c
	awk '/^pgrac_ko_retain_upgrade\(/ { print "static bool"; emit=1; n++ } emit {print} emit && /^}/ {emit=0} END {if (n != 1 || emit) exit 1}' $< > $@
test_cluster_ko_native_release_all.inc: $(top_srcdir)/src/backend/storage/lmgr/lock.c
	awk '/^LockReleaseAll\(/ { inside=1 } inside && /^\t\tif \(locallock->cluster_registered\)/ {emit=1; n++} emit && /^#endif/ {emit=0; inside=0} emit {print} END {if (n != 1 || emit) exit 1}' $< > $@
test_cluster_ko_native_release.inc: $(top_srcdir)/src/backend/storage/lmgr/lock.c
	awk '/^LockRelease\(/ { inside=1 } inside && /^\tif \(locallock->cluster_registered\)/ {emit=1; n++} emit && /^#endif/ {emit=0; inside=0} emit {print} END {if (n != 1 || emit) exit 1}' $< > $@
test_cluster_ko_cancel: test_cluster_ko_native_upgrade.inc test_cluster_ko_native_release_all.inc test_cluster_ko_native_release.inc

# Execute the same raw Resource-X storage reader as the original LMS owner.
test_cluster_ko_raw_io.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c
	awk '/^cluster_bufmgr_read_storage_image_for_resource_x\(/ { print "bool"; emit=1; n++ } \
	     emit { print } emit && /^}/ { emit=0 } END { if (n != 1 || emit) exit 1 }' $< > $@
test_cluster_ko_drop_io: test_cluster_ko_raw_io.inc

test_cluster_ko_raw_consumers.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c
	awk '/^cluster_bufmgr_(read_storage_scn|refresh_block_from_storage|block_is_extension)_for_gcs\(/ { print "bool"; emit=1; n++ } \
	     emit { print } emit && /^}/ { emit=0 } END { if (n != 3 || emit) exit 1 }' $< > $@
test_cluster_ko_drop_io: test_cluster_ko_raw_consumers.inc \
		$(top_srcdir)/src/include/storage/checksum.h $(top_srcdir)/src/include/storage/checksum_impl.h

# Original N/S source preparation and KO COMMIT reference, with physical
# descriptor/IO boundaries explicit. Author: SqlRush <sqlrush@gmail.com>
TESTS += test_cluster_ko_source_io
all: test_cluster_ko_source_io

test_cluster_ko_source_io: test_cluster_ko_source_io.inc $(CLUSTER_PCM_OWN_O)

test_cluster_ko_source_io.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^cluster_pcm_own_snapshot_(post_state_)?locked\(/ { print "static inline void"; emit=1; snapshots++ } \
	     /^(cluster_pcm_own_fence_matches_locked|cluster_bufmgr_pcm_current_image_locked)\(/ { print "static inline bool"; emit=1; predicates++ } \
	     /^typedef enum ClusterPcmOwnSSourceHardFailureReason/ { emit=1; types++ } \
	     /^cluster_bufmgr_pcm_own_copy_source_image_exact\(/ { print "static ClusterPcmOwnResult"; emit=1; copies++ } \
	     /^cluster_bufmgr_pcm_own_prepare_[ns]_source_image_internal\(/ { print "static ClusterPcmOwnResult"; emit=1 } \
	     /^cluster_bufmgr_pcm_own_(begin_s_revoke|prepare_[ns]_source_image|abort_[ns]_revoke)\(/ { print "ClusterPcmOwnResult"; emit=1; owners++ } \
	     /^cluster_bufmgr_pcm_own_s_conversion_exact\(/ { print "static bool"; emit=1 } \
	     /^cluster_bufmgr_pcm_own_(prepare_preempted_s_source_image|restore_s_conversion)\(/ { print "ClusterPcmOwnResult"; emit=1 } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (snapshots != 2 || predicates != 2 || types != 1 || copies != 1 || owners != 5 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

# Queued shared-file fsync and the original KO call/COMMIT boundary.
TESTS += test_cluster_ko_sync_io
all: test_cluster_ko_sync_io
test_cluster_ko_sync_io: test_cluster_ko_sync_io.inc test_cluster_ko_provider_io.inc
test_cluster_ko_sync_io.inc: $(top_srcdir)/src/backend/cluster/storage/cluster_smgr.c Makefile
	awk '/^cluster_smgr_syncfiletag\(/ { print "int"; emit=1; n++ } \
	     emit { print } emit && /^}/ { emit=0 } END { if (n != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

# Actual provider calls plus metadata/queue helpers; KO lifetime stays real.
test_cluster_ko_provider_io.inc: $(top_srcdir)/src/backend/cluster/storage/cluster_smgr.c Makefile
	awk '/^cluster_smgr_begin_write_io\(/ { print "static void"; emit=1 } \
	     /^cluster_smgr_(init_filetag|register_dirty)\(/ { print "static void"; emit=1; helpers++ } \
	     /^cluster_smgr_state_lookup\(/ { print "static ClusterSmgrRelationState *"; emit=1; helpers++ } \
	     /^cluster_smgr_ensure_handle\(/ { print "static ClusterSharedFsHandle *"; emit=1; helpers++ } \
	     /^cluster_smgr_(extend|zeroextend|write|truncate|immedsync)\(/ { print "void"; emit=1; calls++ } \
	     emit { print } emit && /^}/ { emit=0 } \
	     END { if (helpers != 4 || calls != 5 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

# Native advisory batching with real KO call/COMMIT ordering.
TESTS += test_cluster_ko_writeback_io
all: test_cluster_ko_writeback_io
test_cluster_ko_writeback_io: test_cluster_ko_writeback_io.inc test_cluster_ko_writeback_smgr.inc

test_cluster_ko_writeback_io.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^rlocator_comparator\(/ { print "static int"; emit=1; locator++ } \
	     /^buffertag_comparator\(/ { print "static inline int"; emit=1; comparator++ } \
	     /^(WritebackContextInit|ScheduleBufferTagForWriteback|IssuePendingWritebacks)\(/ { print "void"; emit=1; functions++ } \
	     /^#define ST_SORT sort_pending_writebacks/ { sort=1; templates++ } \
	     emit || sort { print } emit && /^}/ { emit=0 } \
	     sort && /^#include <lib\/sort_template.h>/ { sort=0 } \
	     END { if (locator != 1 || comparator != 1 || functions != 3 || templates != 1 || emit || sort) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_ko_writeback_smgr.inc: $(top_srcdir)/src/backend/cluster/storage/cluster_smgr.c Makefile
	awk '/^cluster_smgr_writeback\(/ { print "void"; emit=1; n++ } \
	     emit { print } emit && /^}/ { emit=0 } END { if (n != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

# Native origin publication with the original KO completion/AX owners.
TESTS += test_cluster_ko_origin_marker
all: test_cluster_ko_origin_marker

TESTS += test_cluster_pcm_object_retire
all: test_cluster_pcm_object_retire

TESTS += test_cluster_pi_drop_storage
all: test_cluster_pi_drop_storage

TESTS += test_cluster_space_committed_drop

TESTS += test_cluster_pcm_read_source test_cluster_pcm_read_grant
all: test_cluster_pcm_read_source test_cluster_pcm_read_grant

TESTS += test_cluster_pcm_read_exit
all: test_cluster_pcm_read_exit

# Execute the native startup wiring, persistent owners and PG LIFO operations.
test_cluster_pcm_read_exit.inc: $(top_srcdir)/src/backend/storage/ipc/ipc.c \
		$(top_srcdir)/src/backend/cluster/cluster_gcs_block.c \
		$(top_srcdir)/src/backend/cluster/cluster_gcs_block_dedup.c \
		$(top_srcdir)/src/backend/cluster/cluster_lock_owner.c \
		$(top_srcdir)/src/backend/cluster/cluster_pi_data.c \
		$(top_srcdir)/src/backend/cluster/cluster_pi_writeback.c \
		$(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^before_shmem_exit\(/ || /^cancel_before_shmem_exit\(/ \
	     { print "void"; emit=1; n++ } emit { print } emit && /^}/ { emit=0 } \
	     END { if (n != 2 || emit) exit 1 }' $< > $@.tmp
	awk '/^dedup_backend_exit_callback\(/ { print "static void"; emit=1; n++ } \
	     /^cluster_gcs_block_dedup_register_backend_exit_hook\(/ \
	     { print "void"; emit=1; n++ } emit { print } emit && /^}/ { emit=0 } \
	     END { if (n != 2 || emit) exit 1 }' \
	     $(top_srcdir)/src/backend/cluster/cluster_gcs_block_dedup.c >> $@.tmp
	awk '/^#define GCS_READ_SOURCE_LEDGER_MAX/ { emit=1; n++ } emit { print } \
	     /^static bool gcs_read_source_exit_registered;/ { emit=0; done++ } \
	     END { if (n != 1 || done != 1 || emit) exit 1 }' \
	     $(top_srcdir)/src/backend/cluster/cluster_gcs_block.c >> $@.tmp
	awk '/^gcs_read_source_key\(/ { print "static ClusterPcmReadGrantKey"; emit=1; n++ } \
	     /^gcs_read_source_backend_exit\(/ { print "static void"; emit=1; n++ } \
	     /^cluster_gcs_block_read_source_init_backend\(/ { print "void"; emit=1; init++ } \
	     /^gcs_read_source_arm\(/ { print "static bool"; emit=1; n++ } \
	     emit { print } emit && /^}/ { emit=0 } \
	     END { if (n != 3 || init > 1 || emit) exit 1 }' \
	     $(top_srcdir)/src/backend/cluster/cluster_gcs_block.c >> $@.tmp
	awk '/^static ClusterControlRequestOwner control_creator;|^static bool lock_owner_exit_registered;/ { print } \
	     /^lock_owner_exit\(/ { print "static void"; emit=1; n++ } \
	     /^cluster_lock_owner_register_exit_hook\(/ { print "void"; emit=1 } \
	     /^lock_owner_creator\(/ { print "static bool"; emit=1; n++ } \
	     emit { print } emit && /^}/ { emit=0 } \
	     END { if (n != 2 || emit) exit 1 }' \
	     $(top_srcdir)/src/backend/cluster/cluster_lock_owner.c >> $@.tmp
	awk '/^InitBufferPoolAccess\(/ { print "void"; emit=1; n++ } \
	     emit { print } emit && /^}/ { emit=0 } \
	     END { if (n != 1 || emit) exit 1 }' \
	     $(top_srcdir)/src/backend/storage/buffer/bufmgr.c >> $@.tmp
	awk '/^cluster_pi_data_register_cleanup_v1\(/ { print "void"; emit=1; n++ } \
	     emit { print } emit && /^}/ { emit=0 } END { if (n != 1 || emit) exit 1 }' \
	     $(top_srcdir)/src/backend/cluster/cluster_pi_data.c >> $@.tmp
	awk '/^wb_cleanup_register\(/ { print "static void"; emit=1; n++ } \
	     /^cluster_pi_writeback_service_identity_v1\(/ { print "void"; emit=1; n++ } \
	     emit { print } emit && /^}/ { emit=0 } END { if (n != 2 || emit) exit 1 }' \
	     $(top_srcdir)/src/backend/cluster/cluster_pi_writeback.c >> $@.tmp
	mv $@.tmp $@

test_cluster_pcm_read_exit: test_cluster_pcm_read_exit.c test_cluster_pcm_read_exit.inc unit_test.h
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_UNIT_PORT_LIBS) -o $@

test_cluster_pcm_read_source_owner.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^cluster_pcm_own_finish_grant_reservation\(/ { print "static ClusterPcmOwnResult"; emit=1; finish_owner++ } \
	     /^cluster_bufmgr_pcm_abort_shared_owned\(/ { print "static ClusterPcmOwnResult"; emit=1; abort_owner++ } \
	     /^cluster_bufmgr_pcm_acquire_shared_owned\(/ { print "static bool"; emit=1; found++ } \
	     /^cluster_bufmgr_block_grant_pending\(/ { print "bool"; emit=1; pending_owner++ } \
	     /^cluster_bufmgr_pending_s_aborted\(/ { print "bool"; emit=1; aborted_owner++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (found != 1 || abort_owner != 1 || finish_owner != 1 || pending_owner != 1 || aborted_owner != 1 || emit) exit 1 }' $< > $@.tmp
	awk '/^typedef struct ClusterBufmgrReadSource$$/ { emit=1; found++ } \
	     /^\/\* End legacy typed-source component guards/ && emit { emit=0 } emit { print } \
	     END { if (found != 1 || emit) exit 1 }' $< >> $@.tmp
	mv $@.tmp $@

test_cluster_pcm_read_source_stop.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^cluster_bufmgr_stop_held_lock\(/ { print "static void"; emit=1; held++ } \
	     /^cluster_bufmgr_stop_poll\(/ { print "static ClusterNormalStopPollResult"; emit=1; scan++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (held != 1 || scan != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_pcm_read_source: test_cluster_pcm_read_source.c test_cluster_pcm_own \
		test_cluster_pcm_read_source_stop.inc \
		test_cluster_pcm_read_source_owner.inc \
		$(top_srcdir)/src/backend/cluster/cluster_block_io_trace.c \
		$(top_srcdir)/src/include/cluster/cluster_block_io_trace.h
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-DBUFMGR_SOURCE_PATH='"$(top_srcdir)/src/backend/storage/buffer/bufmgr.c"' \
		$< $(CLUSTER_PCM_OWN_O) $(CLUSTER_UNIT_PORT_LIBS) -o $@
all: test_cluster_space_committed_drop

test_cluster_space_committed_drop: test_cluster_space_close_policy.inc test_cluster_space_drop_state.inc

# White-box binding faults use the exact private carriers, not a public test ABI.
test_cluster_space_drop_state.inc: $(top_srcdir)/src/backend/cluster/cluster_space_storage.c Makefile
	awk '/^struct ClusterSpaceTruncateState \{/ || /^struct ClusterSpaceDropState \{/ \
	     { emit=1; n++ } emit { print } emit && /^};/ { emit=0; done++ } \
	     END { if (n != 2 || done != 2 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_space_close_policy.inc: $(top_srcdir)/src/backend/storage/file/fd.c Makefile
	awk '/^data_sync_elevel\(/ { print "int"; emit=1; n++ } \
	     emit { print } emit && /^}/ { emit=0; done++ } \
	     END { if (n != 1 || done != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

clean distclean maintainer-clean: clean-space-close-policy
.PHONY: clean-space-close-policy
clean-space-close-policy:
	rm -f test_cluster_space_close_policy.inc test_cluster_space_close_policy.inc.tmp
	rm -f test_cluster_space_drop_state.inc test_cluster_space_drop_state.inc.tmp

# Link the original PCM and kernel fixture in a private symbol namespace.
test_cluster_z_pcm_probe.o: test_cluster_drop_z_pcm.c test_cluster_pcm_lock.c unit_test.h \
		test_cluster_pcm_source_owner_layout.inc \
		test_cluster_pcm_stop_fields.inc \
		test_cluster_pcm_master_receipt.inc \
		test_cluster_pcm_predecessor_consumer.inc \
		test_cluster_pcm_ready_scheduler.inc \
		test_cluster_pcm_wait_consumer.inc \
		test_cluster_pcm_source_replay.inc \
		test_cluster_pcm_source_replay_consumer.inc \
		test_cluster_pcm_settlement_ingress.inc \
		test_cluster_pcm_master_durable.inc \
		test_cluster_pcm_bootstrap_tick.inc \
		test_cluster_pcm_lms_intent_pump.inc \
		test_cluster_pcm_lms_intent_wait.inc
	$(CC) $(CFLAGS) $(CPPFLAGS) -DGCS_BLOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_gcs_block.c"' -DPCM_LOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_pcm_lock.c"' -c $< -o $@
test_cluster_z_pcm_symbols.inc: test_cluster_z_pcm_probe.o test_cluster_pcm_lock_clock_product.o cluster_drop_pcm_symbols.py
	python3 cluster_drop_pcm_symbols.py $@ test_cluster_z_pcm_probe.o test_cluster_pcm_lock_clock_product.o
test_cluster_z_pcm_runtime.o: $(top_srcdir)/src/backend/cluster/cluster_pcm_lock.c test_cluster_z_pcm_symbols.inc
	$(CC) $(CFLAGS) $(CPPFLAGS) -include test_cluster_z_pcm_symbols.inc -Dclock_gettime=cluster_test_pcm_clock_gettime -ffunction-sections -fdata-sections -c $< -o $@
test_cluster_z_pcm_fixture.o: test_cluster_drop_z_pcm.c test_cluster_pcm_lock.c test_cluster_z_pcm_symbols.inc
	$(CC) $(CFLAGS) $(CPPFLAGS) -include test_cluster_z_pcm_symbols.inc -DGCS_BLOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_gcs_block.c"' -DPCM_LOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_pcm_lock.c"' -ffunction-sections -fdata-sections -c $< -o $@
test_cluster_drop_lmon_observe.inc: $(top_srcdir)/src/backend/cluster/cluster_lmon.c Makefile
	awk '/^lmon_normal_stop_observe\(/ { print "static ClusterNormalStopPollResult"; emit=1; n++ } emit { print } /^}/ { emit=0 } END { if(n!=1 || emit) exit 1 }' $< > $@
test_cluster_drop_z_full: DROP_CHAIN_EXTRA_OBJS = test_cluster_z_pcm_runtime.o test_cluster_z_pcm_fixture.o $(CLUSTER_VERSION_O) test_cluster_page_wal_product.o $(CLUSTER_RESOURCE_X_IDENTITY_O) $(CLUSTER_RESOURCE_X_NODE_WIRE_O)
test_cluster_drop_z_full: test_cluster_drop_z_wb.c test_cluster_drop_z.c test_cluster_drop_lmon_observe.inc test_cluster_z_pcm_runtime.o test_cluster_z_pcm_fixture.o $(CLUSTER_VERSION_O) test_cluster_page_wal_product.o test_cluster_page_data_stable.o $(CLUSTER_RESOURCE_X_IDENTITY_O) $(CLUSTER_RESOURCE_X_NODE_WIRE_O)

test_cluster_drop_stop_gate.inc: $(top_srcdir)/src/backend/cluster/cluster_clean_leave.c Makefile
	awk '/^cluster_normal_stop_requested\(/ { print "bool"; emit=1; n++ } /^cluster_normal_stop_failure\(/ { print "ClusterNormalStopFailure"; emit=1; n++ } /^cluster_normal_stop_fail\(/ { print "void"; emit=1; n++ } /^cluster_normal_stop_continuation_allowed\(/ { print "bool"; emit=1; n++ } emit { print } /^}/ { emit=0 } END { if(n!=4 || emit) exit 1 }' $< > $@
test_cluster_drop_z_full: test_cluster_drop_stop_gate.inc

test_cluster_bgwriter_flush_cut.inc: $(top_srcdir)/src/backend/postmaster/bgwriter.c Makefile
	awk '/^\t\tif \(cluster_normal_stop_requested\(\)\) \{/ { emit=1; n++ } emit && !/^#endif/ { print } /can_hibernate = BgBufferSync\(&wb_context\);/ { emit=0 } END { if(n!=1 || emit) exit 1 }' $< > $@
test_cluster_pi_writeback: test_cluster_bgwriter_flush_cut.inc

test_cluster_bgwriter_snapshot_cut.inc: $(top_srcdir)/src/backend/postmaster/bgwriter.c Makefile
	awk '/^\t\tif \(XLogStandbyInfoActive\(/ { emit=1; n++ } emit { print } /^\t\t}/ { emit=0 } END { if(n!=1 || emit) exit 1 }' $< > $@
test_cluster_pi_writeback: test_cluster_bgwriter_snapshot_cut.inc

# Passive logger linked with native fixtures; all legacy fixtures default off.
cluster_catalog_trace_test.o: $(top_srcdir)/src/backend/cluster/cluster_catalog_trace.c $(top_srcdir)/src/include/cluster/cluster_catalog_trace.h $(top_srcdir)/src/include/cluster/cluster_visibility_trace_filter.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -c $< -o $@

test_cluster_catalog_trace: test_cluster_catalog_trace.c cluster_catalog_trace_test.o $(CLUSTER_UBA_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) $< cluster_catalog_trace_test.o $(CLUSTER_UBA_O) -o $@

# Cross-layer wait diagnostics: production collector with backend-private fixtures.
test_cluster_wait_resources.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^(probe_hold|probe_held_lock)\(/ { print "static void"; emit=1; held++ } \
	     /^cluster_buffer_probe_holds\(/ { print "void"; emit=1; holds++ } \
	     /^cluster_buffer_wait_trace_pin\(/ { print "static void"; emit=1; pin++ } \
	     /^cluster_buffer_trace_tx_wait\(/ { print "void"; emit=1; collect++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (pin != 1 || collect != 1 || held != 2 || holds != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_wait_resources: test_cluster_wait_resources.c test_cluster_wait_resources.inc \
		$(top_srcdir)/src/backend/cluster/cluster_wait_probe.c \
		$(top_srcdir)/src/include/cluster/cluster_wait_trace.h
	$(CC) $(CFLAGS) $(CPPFLAGS) $< -o $@

# Native wait reporters, unchanged bodies with backend-state fixtures.
test_cluster_content_trace_lw_wait.inc: $(top_srcdir)/src/backend/storage/lmgr/lwlock.c Makefile
	awk '/^LWLockReportWait(Start|End)\(/ { print "static inline void"; emit=1; n++ } \
	     emit { print } /^}/ { emit=0 } END { if (n != 2 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

# Read/publish the actual diagnostic owner table with backend-state fixtures.
test_cluster_content_trace: test_cluster_content_trace.c unit_test.h \
        test_cluster_content_trace_lw_wait.inc \
        $(top_srcdir)/src/backend/cluster/cluster_content_trace.c \
        $(top_srcdir)/src/include/cluster/cluster_content_trace.h \
        $(top_srcdir)/src/include/cluster/cluster_grd.h \
        $(top_srcdir)/src/include/cluster/cluster_wait_trace.h
	$(CC) $(CFLAGS) $(CPPFLAGS) $< -o $@

# Native snapshot layout dependencies for the diagnostic provider fixtures.
test_cluster_ko_extend_recovery test_cluster_pcm_lock test_cluster_pcm_lock_clock_product.o: $(top_srcdir)/src/include/cluster/cluster_wait_graph.h
test_cluster_grd: $(top_srcdir)/src/include/cluster/cluster_grd.h $(top_srcdir)/src/include/storage/spin.h

# Compile the actual publisher under the native pre-attach EXEC_BACKEND order.
test_cluster_content_trace_exec: test_cluster_content_trace_exec.c test_cluster_content_trace.c \
        test_cluster_content_trace_lw_wait.inc unit_test.h \
        $(top_srcdir)/src/backend/cluster/cluster_content_trace.c \
        $(top_srcdir)/src/include/cluster/cluster_content_trace.h \
        $(top_srcdir)/src/include/cluster/cluster_grd.h \
        $(top_srcdir)/src/include/cluster/cluster_wait_trace.h
	$(CC) $(CFLAGS) $(CPPFLAGS) $< -o $@

# Native PCM diagnostic stack copies share the process-owner layout.
test_cluster_pcm_lock_clock_product.o: $(top_srcdir)/src/include/cluster/cluster_content_trace.h \
		$(top_srcdir)/src/include/cluster/cluster_gcs_block.h

# Actual opt-in GCS service wrappers; native service work is a fixture boundary.
test_cluster_pcm_service_trace.inc: $(top_srcdir)/src/backend/cluster/cluster_gcs_block.c Makefile
	awk '/^gcs_block_pcm_service_(begin|admission)\(/ { print "static void"; emit=1; n++ } \
	     /^gcs_block_(pcm_x_resource_x_source_block_to_n|resource_x_source_finish_owned)_observed\(/ { print "static ResourceXApplyResult"; emit=1; n++ } \
	     emit { print } /^}/ { emit=0 } END { if (n != 4 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_pcm_service_trace: test_cluster_pcm_service_trace.c test_cluster_content_trace.c \
        test_cluster_content_trace_lw_wait.inc test_cluster_pcm_service_trace.inc unit_test.h \
        $(top_srcdir)/src/backend/cluster/cluster_content_trace.c \
        $(top_srcdir)/src/include/cluster/cluster_content_trace.h \
        $(top_srcdir)/src/include/cluster/cluster_wait_trace.h \
        $(top_srcdir)/src/include/cluster/cluster_semantic_activation.h \
        $(top_srcdir)/src/include/cluster/cluster_pcm_x_bufmgr.h \
        $(top_srcdir)/src/include/cluster/cluster_resource_x_node_wire.h
	$(CC) $(CFLAGS) $(CPPFLAGS) $< -o $@

# These native fixture objects contain the diagnostic value layout directly.
test_cluster_resource_x_terminal_ingress test_cluster_pcm_lock \
test_cluster_pcm_lock_clock_product.o test_cluster_ko_extend_recovery: \
        $(top_srcdir)/src/include/cluster/cluster_wait_trace.h

# Native TT/ITL recorder; real publisher with backend environment boundaries.
test_cluster_native_itl_trace: test_cluster_native_itl_trace.c unit_test.h \
        $(top_srcdir)/src/backend/cluster/cluster_native_itl_trace.c \
        $(top_srcdir)/src/include/cluster/cluster_native_itl_trace.h
	$(CC) $(CFLAGS) $(CPPFLAGS) $< -o $@

test_cluster_tt_terminal_trace: test_cluster_tt_terminal_trace.c test_cluster_tt_durable.c \
        unit_test.h $(top_srcdir)/src/backend/cluster/cluster_native_itl_trace.c \
        $(top_srcdir)/src/include/cluster/cluster_native_itl_trace.h $(CLUSTER_TT_DURABLE_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections $< \
		$(CLUSTER_TT_DURABLE_O) $(R4_RUNTIME_VIS_TEST_DEAD_STRIP) \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) -o $@

# Execute the production first-fill master decision with native PCM owners.
test_cluster_pcm_first_fill_master.inc: $(top_srcdir)/src/backend/cluster/cluster_gcs_block.c Makefile
	awk '/^gcs_first_fill_retired_notice\(/ { print "static bool"; emit=1; n++ } \
	     /^gcs_block_pending_s_carrier_current\(/ { print "static bool"; emit=1; n++ } \
	     emit { print } emit && /^}/ { emit=0 } END { if (n != 2 || emit) exit 1 }' $< > $@.tmp
	awk '/^#define GCS_FIRST_FILL_PARK_MAX/ { emit=1; n++ } \
	     /^void$$/ && emit { emit=0; done++ } emit { print } \
	     END { if (n != 1 || done != 1 || emit) exit 1 }' $< >> $@.tmp
	awk '/^cluster_gcs_block_pending_s_tick\(/ { print "void"; emit=1; n++ } \
	     emit { print } emit && /^}/ { emit=0 } END { if (n != 1 || emit) exit 1 }' $< >> $@.tmp
	awk '/^cluster_gcs_handle_block_done_envelope\(/ { print "static void"; emit=1; n++ } \
	     emit { print } emit && /^}/ { emit=0 } END { if (n != 1 || emit) exit 1 }' $< >> $@.tmp
	awk '/^cluster_gcs_handle_block_invalidate_ack_envelope\(/ { print "static void"; emit=1; n++ } \
	     emit && /if \(ack->ack_status == GCS_BLOCK_INVALIDATE_ACK_STATUS_RETRYABLE_BUSY\)/ { print "}"; emit=0; end++ } \
	     emit { print } END { if (n != 1 || end != 1 || emit) exit 1 }' $< >> $@.tmp
	mv $@.tmp $@
test_cluster_pcm_read_grant: test_cluster_pcm_first_fill_master.inc

TESTS += test_cluster_first_fill_ingress_tcp
all: test_cluster_first_fill_ingress_tcp

# Real TCP receive framing plus the production unadmitted master owner.
# Native grant/dedup admission is exercised separately by pcm_read_grant.
test_cluster_first_fill_ingress.inc: $(top_srcdir)/src/backend/cluster/cluster_gcs_block.c Makefile
	awk '/^\/\* GCS first-fill ingress owner begin/ { emit=1; n++ } \
	     emit { print } /^\/\* GCS first-fill ingress owner end/ { emit=0; done++ } \
	     END { if (n != 1 || done != 1 || emit) exit 1 }' $< > $@.tmp
	awk '/^gcs_block_first_fill_ingress\(/ { print "static void"; emit=1; n++ } \
	     emit { print } emit && /^}/ { emit=0 } END { if (n != 1 || emit) exit 1 }' $< >> $@.tmp
	awk '/^gcs_first_fill_returned_notice\(/ { print "static bool"; emit=1; n++ } \
	     emit { print } emit && /^}/ { emit=0 } END { if (n != 1 || emit) exit 1 }' $< >> $@.tmp
	awk '/^\/\* GCS first-fill return receipt begin/ { emit=1; n++ } \
	     emit { print } /^\/\* GCS first-fill return receipt end/ { emit=0; done++ } \
	     END { if (n != 1 || done != 1 || emit) exit 1 }' $< >> $@.tmp
	mv $@.tmp $@

test_cluster_first_fill_ingress_tcp: test_cluster_first_fill_ingress_tcp.c \
        test_cluster_first_fill_ingress.inc test_cluster_ic_tier1_partial.c unit_test.h \
        $(top_srcdir)/src/backend/cluster/cluster_ic_tier1.c $(CLUSTER_VERSION_O) \
        $(top_srcdir)/src/include/cluster/cluster_gcs_block_dedup.h \
        $(top_srcdir)/src/include/cluster/cluster_gcs_reqid.h \
        $(top_srcdir)/src/include/cluster/cluster_pcm_lock.h
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_VERSION_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) -o $@

clean distclean maintainer-clean: clean-first-fill-ingress
.PHONY: clean-first-fill-ingress
clean-first-fill-ingress:
	rm -f test_cluster_first_fill_ingress.inc test_cluster_first_fill_ingress.inc.tmp

TESTS += test_cluster_first_fill_wait
all: test_cluster_first_fill_wait
test_cluster_first_fill_bufmgr.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^cluster_bufmgr_first_fill_wait_begin\(/ { print "bool"; emit=1; n++ } \
	     /^cluster_bufmgr_first_fill_wait_ready\(/ { print "int"; emit=1; n++ } \
	     /^cluster_bufmgr_first_fill_service_wakeup\(/ { print "void"; emit=1; n++ } \
	     emit { print } emit && /^}/ { emit=0 } END { if (n != 3 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_first_fill_holder.inc: $(top_srcdir)/src/backend/cluster/cluster_gcs_block.c Makefile
	awk '/^typedef struct GcsFirstFillHolderPark/ { emit=1; n++ } \
	     /^void$$/ && emit { emit=0; end++ } emit { print } \
	     END { if (n != 1 || end != 1 || emit) exit 1 }' $< > $@.tmp
	awk '/^cluster_gcs_block_first_fill_tick\(/ { print "void"; emit=1; n++ } \
	     /^cluster_gcs_block_read_grant_holder_notify\(/ { print "bool"; emit=1; n++ } \
	     emit { print } emit && /^}/ { emit=0 } END { if (n != 2 || emit) exit 1 }' $< >> $@.tmp
	mv $@.tmp $@

test_cluster_first_fill_wait: test_cluster_first_fill_wait.c test_cluster_pcm_own test_cluster_pcm_own.c \
		test_cluster_first_fill_bufmgr.inc test_cluster_first_fill_holder.inc unit_test.h
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-DBUFMGR_SOURCE_PATH='"$(top_srcdir)/src/backend/storage/buffer/bufmgr.c"' \
		$< $(CLUSTER_PCM_OWN_O) $(CLUSTER_UNIT_PORT_LIBS) -o $@

TESTS += test_cluster_first_fill_send
all: test_cluster_first_fill_send
# Compile the whole production handler, not a replacement serve callback.
test_cluster_first_fill_send.inc: $(top_srcdir)/src/backend/cluster/cluster_gcs_block.c Makefile
	awk '/^typedef struct GcsFirstFillHolderPark/ { emit=1; n++ } \
	     /^void$$/ && emit { emit=0; done++ } emit { print } \
	     END { if (n != 1 || done != 1 || emit) exit 1 }' $< > $@.tmp
	awk '/^cluster_gcs_handle_block_forward_envelope\(/ { print "void"; emit=1; n++ } \
	     /^cluster_gcs_block_first_fill_tick\(/ { print "void"; emit=1; n++ } \
	     /^cluster_gcs_block_read_grant_holder_notify\(/ { print "bool"; emit=1; n++ } \
	     emit { print } emit && /^}/ { emit=0 } END { if (n != 3 || emit) exit 1 }' $< >> $@.tmp
	mv $@.tmp $@

test_cluster_first_fill_send: test_cluster_first_fill_send.c test_cluster_pcm_own test_cluster_pcm_own.c \
		test_cluster_first_fill_bufmgr.inc test_cluster_first_fill_send.inc unit_test.h
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-DBUFMGR_SOURCE_PATH='"$(top_srcdir)/src/backend/storage/buffer/bufmgr.c"' \
		$< $(CLUSTER_PCM_OWN_O) $(CLUSTER_UNIT_PORT_LIBS) -o $@

TESTS += test_cluster_first_fill_seal
TESTS += test_cluster_first_fill_holder_ingress
all: test_cluster_first_fill_holder_ingress
test_cluster_first_fill_holder_ingress: test_cluster_first_fill_holder_ingress.c \
		test_cluster_first_fill_send.c test_cluster_pcm_own test_cluster_pcm_own.c \
		test_cluster_first_fill_bufmgr.inc test_cluster_first_fill_send.inc unit_test.h \
		$(top_srcdir)/src/include/cluster/cluster_gcs_block.h
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-DBUFMGR_SOURCE_PATH='"$(top_srcdir)/src/backend/storage/buffer/bufmgr.c"' \
		$< $(CLUSTER_PCM_OWN_O) $(CLUSTER_UNIT_PORT_LIBS) -o $@
all: test_cluster_first_fill_seal
test_cluster_first_fill_seal: test_cluster_first_fill_seal.c test_cluster_first_fill_send.c \
		test_cluster_pcm_own test_cluster_pcm_own.c test_cluster_first_fill_bufmgr.inc \
		test_cluster_first_fill_send.inc unit_test.h \
		$(top_srcdir)/src/include/cluster/cluster_gcs_block.h
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-DBUFMGR_SOURCE_PATH='"$(top_srcdir)/src/backend/storage/buffer/bufmgr.c"' \
		$< $(CLUSTER_PCM_OWN_O) $(CLUSTER_UNIT_PORT_LIBS) -o $@

# Real TCP carrier progress with the production bounded holder ingress.
TESTS += test_cluster_first_fill_holder_ingress_tcp
all: test_cluster_first_fill_holder_ingress_tcp
test_cluster_first_fill_holder_ingress_tcp.inc: $(top_srcdir)/src/backend/cluster/cluster_gcs_block.c Makefile
	awk '/^typedef struct GcsFirstFillHolderPark/ { emit=1; n++ } \
	     emit { print } /^} GcsFirstFillHolderMasterState;/ { emit=0; done++ } \
	     END { if (n != 1 || done != 1 || emit) exit 1 }' $< > $@.tmp
	awk '/^gcs_first_fill_holder_master_state\(/ { print "static GcsFirstFillHolderMasterState"; emit=1; n++ } \
	     /^gcs_first_fill_same_forward\(/ { print "static bool"; emit=1; n++ } \
	     /^gcs_first_fill_holder_reserve\(/ { print "static GcsFirstFillHolderPark *"; emit=1; n++ } \
	     emit { print } emit && /^}/ { emit=0 } END { if (n != 3 || emit) exit 1 }' $< >> $@.tmp
	awk '/^\/\* GCS first-fill holder ingress begin/ { emit=1; n++ } \
	     emit { print } /^\/\* GCS first-fill holder ingress end/ { emit=0; done++ } \
	     END { if (n != 1 || done != 1 || emit) exit 1 }' $< >> $@.tmp
	mv $@.tmp $@
test_cluster_first_fill_holder_ingress_tcp: test_cluster_first_fill_holder_ingress_tcp.c \
		test_cluster_first_fill_ingress_tcp.c test_cluster_first_fill_ingress.inc \
		test_cluster_first_fill_holder_ingress_tcp.inc test_cluster_ic_tier1_partial.c unit_test.h \
		$(top_srcdir)/src/backend/cluster/cluster_ic_tier1.c $(CLUSTER_VERSION_O) \
		$(top_srcdir)/src/include/cluster/cluster_gcs_block.h \
		$(top_srcdir)/src/include/cluster/cluster_pcm_read_source.h
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_VERSION_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) -o $@
clean distclean maintainer-clean: clean-first-fill-holder-ingress
.PHONY: clean-first-fill-holder-ingress
clean-first-fill-holder-ingress:
	rm -f test_cluster_first_fill_holder_ingress_tcp.inc test_cluster_first_fill_holder_ingress_tcp.inc.tmp

# Native first-fill retirement and the real invalidate/transport handoff owner.
TESTS += test_cluster_first_fill_retire
all: test_cluster_first_fill_retire

test_cluster_first_fill_retire_types.inc: $(top_srcdir)/src/backend/cluster/cluster_gcs_block.c Makefile
	awk '/^typedef enum ClusterGcsBlockReplyDomain/ { emit=1; n++ } \
	     /^typedef struct GcsFirstFillReceipt/ { emit=1; n++ } \
	     emit { print } /^} ClusterGcsBlockReplyDomain;/ { emit=0; done++ } \
	     /^} ClusterGcsBlockBackendBlock;/ { emit=0; done++ } \
	     END { if (n != 2 || done != 2 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_first_fill_retire.inc: $(top_srcdir)/src/backend/cluster/cluster_gcs_block.c Makefile
	awk '/^#define GCS_READ_SOURCE_LEDGER_MAX/ { emit=1; n++ } emit { print } \
	     /^static bool gcs_read_source_exit_registered;/ { emit=0; done++ } \
	     END { if (n != 1 || done != 1 || emit) exit 1 }' $< > $@.tmp
	awk '/^gcs_block_slot_clear_current_mx_expectation\(/ { print "static void"; emit=1; n++ } \
	     /^gcs_block_wait_epoch_changed\(/ { print "static bool"; emit=1; n++ } \
	     /^gcs_block_capacity_note\(/ { print "static void"; emit=1; n++ } \
	     /^gcs_block_my_block\(/ { print "static ClusterGcsBlockBackendBlock *"; emit=1; n++ } \
	     /^gcs_block_reserve_slot(_until)?\(/ { print "static ClusterGcsBlockOutstandingSlot *"; emit=1; n++ } \
	     /^gcs_block_(clear_slot_locked|release_slot)\(/ { print "static void"; emit=1; n++ } \
	     /^gcs_block_compute_invalidate_ack_checksum\(/ { print "static uint32"; emit=1; n++ } \
	     /^gcs_block_pending_s_notify_(action_internal|action)\(/ { print "static bool"; emit=1; n++ } \
	     /^gcs_block_pending_s_notify\(/ { print "static void"; emit=1; n++ } \
	     /^gcs_first_fill_(arm_slot|receipt_matches|receipt_consumed)\(/ { print "static bool"; emit=1; n++ } \
	     /^gcs_block_pending_s_carrier_current\(/ { print "static bool"; emit=1; n++ } \
	     /^gcs_first_fill_receipt_count_locked\(/ { print "static unsigned"; emit=1; n++ } \
	     /^gcs_first_fill_(receipt_offer|receipt_tick|confirm_offer)\(/ { print "static void"; emit=1; n++ } \
	     /^gcs_first_fill_receipt_revoke\(/ { print "static int"; emit=1; n++ } \
	     /^gcs_read_source_key\(/ { print "static ClusterPcmReadGrantKey"; emit=1; n++ } \
	     /^gcs_read_source_arm\(/ { print "static bool"; emit=1; n++ } \
	     /^cluster_gcs_block_read_source_complete\(/ { print "void"; emit=1; n++ } \
	     /^cluster_gcs_block_read_source_(quiescent|quiesce)\(/ { print "bool"; emit=1; n++ } \
	     /^gcs_block_(pending_s_delivery_closed|invalidate_execute)\(/ { print "static bool"; emit=1; n++ } \
	     emit { print } emit && /^}/ { emit=0 } END { if (n != 28 || emit) exit 1 }' $< >> $@.tmp
	mv $@.tmp $@

test_cluster_first_fill_retire: test_cluster_first_fill_retire.c test_cluster_pcm_own test_cluster_pcm_own.c \
		test_cluster_first_fill_retire_types.inc test_cluster_first_fill_retire.inc unit_test.h
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-DBUFMGR_SOURCE_PATH='"$(top_srcdir)/src/backend/storage/buffer/bufmgr.c"' \
		$< $(CLUSTER_PCM_OWN_O) $(CLUSTER_UNIT_PORT_LIBS) -o $@

# Exercise the actual optional reader pause; no backend object is linked.
TESTS += test_cluster_first_fill_hot_block
all: test_cluster_first_fill_hot_block

check: check_first_fill_hot_block_order
.PHONY: check_first_fill_hot_block_order
check_first_fill_hot_block_order:
	$(PERL) $(srcdir)/test_cluster_first_fill_hot_block_order.pl

test_cluster_first_fill_hot_block.inc: $(top_srcdir)/src/test/modules/test_pcm_read_source/test_pcm_read_source.c Makefile
	awk '/^read_test_clock_us\(/ { print "static int64"; emit=1; n++ } \
	     /^test_pcm_read_source_monotonic_us\(/ { print "Datum"; emit=1; n++ } \
	     /^read_test_page\(/ { print "static bytea *"; emit=1; n++ } \
	     emit { print } emit && /^}/ { emit=0 } END { if (n != 3 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_first_fill_hot_block: test_cluster_first_fill_hot_block.c unit_test.h \
		test_cluster_first_fill_hot_block.inc
	$(CC) $(CFLAGS) $(CPPFLAGS) $< -o $@

# Execute the original native first-fill sender and passive CV wait.
TESTS += test_cluster_first_fill_request
all: test_cluster_first_fill_request

test_cluster_first_fill_request.inc: $(top_srcdir)/src/backend/cluster/cluster_gcs_block.c Makefile
	awk '/^gcs_first_fill_nonterminal_reply\(/ { print "static bool"; emit=1; n++ } \
	     /^gcs_first_fill_enqueue\(/ { print "static bool"; emit=1; n++ } \
	     /^gcs_first_fill_wait_authority_changed\(/ { print "static bool"; emit=1; n++ } \
	     /^gcs_first_fill_send_wait\(/ { print "static void"; emit=1; n++ } \
	     emit { print } emit && /^}/ { emit=0 } END { if (n != 4 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_first_fill_request: test_cluster_first_fill_request.c test_cluster_first_fill_retire.c \
		test_cluster_pcm_own test_cluster_pcm_own.c unit_test.h \
		test_cluster_first_fill_request.inc test_cluster_first_fill_reply.inc \
		test_cluster_first_fill_retire_types.inc test_cluster_first_fill_retire.inc
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-DBUFMGR_SOURCE_PATH='"$(top_srcdir)/src/backend/storage/buffer/bufmgr.c"' \
		$< $(CLUSTER_PCM_OWN_O) $(CLUSTER_UNIT_PORT_LIBS) -o $@

# Complete reply landing and local invalidate publication, with codec boundary controlled.
test_cluster_first_fill_reply.inc: $(top_srcdir)/src/backend/cluster/cluster_gcs_block.c Makefile
	awk '/^cluster_gcs_handle_block_reply_envelope\(/ { print "void"; emit=1; n++ } \
	     /^gcs_block_wake_local_pending_s_request\(/ { print "static bool"; emit=1; n++ } \
	     emit { print } emit && /^}/ { emit=0 } END { if (n != 2 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

# Complete acquisition ingress executes original GCS owners and the PCM queue.
TESTS += test_cluster_resource_x_acquire_ingress
all: test_cluster_resource_x_acquire_ingress

test_cluster_resource_x_acquire_ingress: test_cluster_resource_x_acquire_candidate.inc cluster_unit_port_stubs.o

test_cluster_resource_x_acquire_candidate.inc: $(top_srcdir)/src/backend/cluster/cluster_gcs_block.c Makefile
	awk '/^\/\* BEGIN resource-x data retain helpers \*\//,/^\/\* END resource-x data retain helpers \*\// { print; next } \
	     /^gcs_block_resource_x_payload_candidate\(/ { print "static bool"; emit=1; count++ } \
	     /^gcs_block_resource_x_acquire_(data_result|ingress)\(/ { print "static ResourceXApplyResult"; emit=1; count++ } \
	     /^gcs_block_resource_x_bootstrapped_assert_ingress\(/ { print "static ResourceXApplyResult"; emit=1; count++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (count != 4 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

clean distclean maintainer-clean: clean-acquire-ingress
.PHONY: clean-acquire-ingress
clean-acquire-ingress:
	rm -f test_cluster_resource_x_acquire_candidate.inc test_cluster_resource_x_acquire_candidate.inc.tmp

# Actual original master payload containers; no copied test layout.
TESTS += test_cluster_resource_x_decision_send
all: test_cluster_resource_x_decision_send

test_cluster_resource_x_decision_send: test_cluster_resource_x_decision_owner_layout.inc \
		cluster_unit_port_stubs.o cluster_catalog_trace_test.o

test_cluster_resource_x_decision_owner_layout.inc: $(top_srcdir)/src/backend/cluster/cluster_pcm_lock.c Makefile
	awk '/^#define PGRAC_RESOURCE_X_RETAINED_SENDER_GENERATION / { print; n++ } \
	     /^typedef struct ClusterPcmResourceXMasterRequest {/ { emit=1; n++ } \
	     /^typedef struct ClusterPcmResourceX(MasterRequest|BootstrapReceipt) / { skip=1 } \
	     emit && !skip { print } /^}/ { skip=0 } \
	     /^} ClusterPcmResourceXMasterState;/ { emit=0; n++ } \
	     END { if (n != 3 || emit || skip) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

clean distclean maintainer-clean: clean-decision-send
.PHONY: clean-decision-send
clean-decision-send:
	rm -f test_cluster_resource_x_decision_send test_cluster_resource_x_decision_owner_layout.inc test_cluster_resource_x_decision_owner_layout.inc.tmp

TESTS += test_cluster_resource_x_decision_publish
all: test_cluster_resource_x_decision_publish
test_cluster_resource_x_decision_publish: test_cluster_resource_x_acquire_ingress.c \
		test_cluster_resource_x_acquire_fixture.inc \
		test_cluster_resource_x_acquire_candidate.inc test_cluster_resource_x_decision_owner_layout.inc \
		cluster_unit_port_stubs.o cluster_catalog_trace_test.o
test_cluster_resource_x_acquire_fixture.inc: test_cluster_resource_x_acquire_ingress.c Makefile
	awk '/^int$$/ { end++; exit } /^UT_TEST\(/ { skip=1; tests++; next } \
	     skip && /^}/ { skip=0; next } !skip { print } \
	     END { if (end != 1 || tests != 94 || skip) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
clean distclean maintainer-clean: clean-decision-publish
.PHONY: clean-decision-publish
clean-decision-publish:
	rm -f test_cluster_resource_x_decision_publish test_cluster_resource_x_acquire_fixture.inc test_cluster_resource_x_acquire_fixture.inc.tmp

# Original DATA owner plus the real complete acquisition codec. The older
# ring suite keeps its marker codec; this companion runs actual wire bytes.
TESTS += test_cluster_resource_x_transport
all: test_cluster_resource_x_transport
test_cluster_resource_x_transport: test_cluster_resource_x_transport.c \
		test_cluster_lms_outbound.c unit_test.h test_cluster_r4_refusal_handoff.inc \
		test_cluster_resource_x_transport_frames.inc \
		$(top_srcdir)/src/include/cluster/cluster_resource_x_node_wire.h \
		$(CLUSTER_VERSION_O) cluster_lms_outbound_test.o \
		$(CLUSTER_RESOURCE_X_NODE_WIRE_O) $(CLUSTER_RESOURCE_X_IDENTITY_O) \
		cluster_unit_port_stubs.o cluster_catalog_trace_test.o
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_VERSION_O) cluster_lms_outbound_test.o \
		$(CLUSTER_RESOURCE_X_NODE_WIRE_O) $(CLUSTER_RESOURCE_X_IDENTITY_O) \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) -o $@

# Share only the original independent typed-frame builders, never test cases
# or a copied product implementation; fail if any expected builder vanishes.
test_cluster_resource_x_transport_frames.inc: test_cluster_resource_x_node_wire.c Makefile
	awk '/^(make_control_frame|make_typed_frame|make_wal_image|witness_attach|make_witness_bytes|make_ship_bytes)\(/ \
	       { print "static ResourceXDecodedFrame"; emit=1; frames++ } \
	     /^(test_put_u32_be|test_put_u64_be|test_reseal|make_acquire_bytes|make_decision_bytes)\(/ \
	       { print "static void"; emit=1; helpers++ } \
	     /^(ship_crc|ship_get_u32)\(/ { print "static uint32"; emit=1; crc++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (frames != 6 || helpers != 5 || crc != 2 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

cluster_lms_outbound_test.o test_cluster_lms_outbound: \
		$(top_srcdir)/src/include/cluster/cluster_resource_x_node_wire.h

clean distclean maintainer-clean: clean-resource-x-transport
.PHONY: clean-resource-x-transport
clean-resource-x-transport:
	rm -f test_cluster_resource_x_transport test_cluster_resource_x_transport_frames.inc test_cluster_resource_x_transport_frames.inc.tmp

# The real holder containers and actual PCM send lifecycle, with only the
# future conditional native publisher replaced by explicit typed input.
TESTS += test_cluster_resource_x_holder_send
all: test_cluster_resource_x_holder_send
test_cluster_resource_x_holder_send: test_cluster_resource_x_decision_owner_layout.inc \
		test_cluster_resource_x_transport_frames.inc \
		cluster_unit_port_stubs.o cluster_catalog_trace_test.o
clean distclean maintainer-clean: clean-resource-x-holder-send
.PHONY: clean-resource-x-holder-send
clean-resource-x-holder-send:
	rm -f test_cluster_resource_x_holder_send

TESTS += test_cluster_resource_x_master_ack
all: test_cluster_resource_x_master_ack
test_cluster_resource_x_master_ack: test_cluster_resource_x_decision_publish.c \
		test_cluster_resource_x_master_ack_fixture.inc \
		test_cluster_resource_x_acquire_fixture.inc test_cluster_resource_x_acquire_candidate.inc \
		test_cluster_resource_x_decision_owner_layout.inc \
		cluster_unit_port_stubs.o cluster_catalog_trace_test.o
test_cluster_resource_x_master_ack_fixture.inc: test_cluster_resource_x_decision_publish.c Makefile
	awk '/^main\(void\)/ { end++; exit } /^int$$/ { pending=1; next } \
	     pending { print "int"; pending=0 } /^UT_TEST\(/ { skip=1; tests++; next } \
	     skip && /^}/ { skip=0; next } !skip { print } \
	     END { if (end != 1 || tests != 29 || skip) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
clean distclean maintainer-clean: clean-resource-x-master-ack
.PHONY: clean-resource-x-master-ack
clean-resource-x-master-ack:
	rm -f test_cluster_resource_x_master_ack test_cluster_resource_x_master_ack_fixture.inc test_cluster_resource_x_master_ack_fixture.inc.tmp

TESTS += test_cluster_resource_x_source_ack
all: test_cluster_resource_x_source_ack
test_cluster_resource_x_source_ack: test_cluster_resource_x_master_ack_fixture.inc \
		test_cluster_resource_x_acquire_fixture.inc test_cluster_resource_x_acquire_candidate.inc \
		test_cluster_resource_x_decision_owner_layout.inc \
		cluster_unit_port_stubs.o cluster_catalog_trace_test.o
clean distclean maintainer-clean: clean-resource-x-source-ack
.PHONY: clean-resource-x-source-ack
clean-resource-x-source-ack:
	rm -f test_cluster_resource_x_source_ack

TESTS += test_cluster_resource_x_source_done
all: test_cluster_resource_x_source_done
test_cluster_resource_x_source_done: test_cluster_resource_x_source_ack_fixture.inc \
		test_cluster_resource_x_master_done_ingress.inc test_cluster_resource_x_master_ack_fixture.inc \
		test_cluster_resource_x_acquire_fixture.inc test_cluster_resource_x_acquire_candidate.inc \
		test_cluster_resource_x_decision_owner_layout.inc \
		cluster_unit_port_stubs.o cluster_catalog_trace_test.o
test_cluster_resource_x_source_ack_fixture.inc: test_cluster_resource_x_source_ack.c Makefile
	awk '/^UT_TEST\(/ { stop=1 } !stop { print; lines++ } \
	     END { if (!stop || lines < 50) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
clean distclean maintainer-clean: clean-resource-x-source-done
.PHONY: clean-resource-x-source-done
clean-resource-x-source-done:
	rm -f test_cluster_resource_x_source_done test_cluster_resource_x_source_ack_fixture.inc \
		test_cluster_resource_x_source_ack_fixture.inc.tmp

TESTS += test_cluster_resource_x_clean_settlement
all: test_cluster_resource_x_clean_settlement
test_cluster_resource_x_clean_settlement: test_cluster_resource_x_source_done_fixture.inc \
		test_cluster_resource_x_source_ack_fixture.inc test_cluster_resource_x_master_done_ingress.inc \
		test_cluster_resource_x_master_ack_fixture.inc test_cluster_resource_x_acquire_fixture.inc \
		test_cluster_resource_x_acquire_candidate.inc test_cluster_resource_x_decision_owner_layout.inc \
		cluster_unit_port_stubs.o cluster_catalog_trace_test.o
test_cluster_resource_x_source_done_fixture.inc: test_cluster_resource_x_source_done.c Makefile
	awk '/^UT_TEST\(/ { stop=1 } !stop { print; lines++ } \
	     END { if (!stop || lines < 70) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
TESTS += test_cluster_resource_x_local_done
all: test_cluster_resource_x_local_done
test_cluster_resource_x_local_done: test_cluster_resource_x_source_done_fixture.inc \
		test_cluster_resource_x_source_done test_cluster_resource_x_consumed_ring.inc \
		test_cluster_resource_x_consumed_lms.inc
clean distclean maintainer-clean: clean-resource-x-local-done
.PHONY: clean-resource-x-local-done
clean-resource-x-local-done:
	rm -f test_cluster_resource_x_local_done

# Disk-X completion keeps the original master and physical receipt owners.
TESTS += test_cluster_resource_x_disk_x_done
all: test_cluster_resource_x_disk_x_done
test_cluster_resource_x_disk_x_done: test_cluster_resource_x_master_consumed_fixture.inc \
		test_cluster_resource_x_master_consumed
clean distclean maintainer-clean: clean-resource-x-disk-x-done
.PHONY: clean-resource-x-disk-x-done
clean-resource-x-disk-x-done:
	rm -f test_cluster_resource_x_disk_x_done

clean distclean maintainer-clean: clean-resource-x-clean-settlement
.PHONY: clean-resource-x-clean-settlement
clean-resource-x-clean-settlement:
	rm -f test_cluster_resource_x_clean_settlement test_cluster_resource_x_source_done_fixture.inc \
		test_cluster_resource_x_source_done_fixture.inc.tmp

TESTS += test_cluster_resource_x_pi_carrier
all: test_cluster_resource_x_pi_carrier
test_cluster_resource_x_pi_carrier: RESOURCE_X_PCM_TEST_O += $(CLUSTER_PCM_OWN_O)
test_cluster_resource_x_pi_carrier test_cluster_resource_x_pi_replace: $(CLUSTER_PCM_OWN_O)
test_cluster_resource_x_pi_carrier: test_cluster_resident_preserved.h test_cluster_pi_rebind_endpoints.h
test_cluster_resource_x_pi_carrier: test_cluster_resource_x_clean_fixture.inc \
		test_cluster_resource_x_source_done_fixture.inc test_cluster_resource_x_source_ack_fixture.inc \
		test_cluster_resource_x_master_done_ingress.inc test_cluster_resource_x_master_ack_fixture.inc \
		test_cluster_resource_x_acquire_fixture.inc test_cluster_resource_x_acquire_candidate.inc \
		test_cluster_resource_x_decision_owner_layout.inc cluster_unit_port_stubs.o cluster_catalog_trace_test.o
test_cluster_resource_x_clean_fixture.inc: test_cluster_resource_x_clean_settlement.c Makefile
	awk '/^UT_TEST\(/ { stop=1 } !stop { print; lines++ } \
	     END { if (!stop || lines < 100) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
clean distclean maintainer-clean: clean-resource-x-pi-carrier
.PHONY: clean-resource-x-pi-carrier
clean-resource-x-pi-carrier:
	rm -f test_cluster_resource_x_pi_carrier test_cluster_resource_x_clean_fixture.inc \
		test_cluster_resource_x_clean_fixture.inc.tmp

TESTS += test_cluster_resource_x_x_source_carrier
all: test_cluster_resource_x_x_source_carrier
test_cluster_resource_x_x_source_carrier: test_cluster_resource_x_pi_fixture.inc \
		test_cluster_resource_x_clean_fixture.inc test_cluster_resource_x_source_done_fixture.inc \
		test_cluster_resource_x_source_ack_fixture.inc test_cluster_resource_x_master_done_ingress.inc \
		test_cluster_resource_x_master_ack_fixture.inc test_cluster_resource_x_acquire_fixture.inc \
		test_cluster_resource_x_acquire_candidate.inc test_cluster_resource_x_decision_owner_layout.inc \
		cluster_unit_port_stubs.o cluster_catalog_trace_test.o
test_cluster_resource_x_pi_fixture.inc: test_cluster_resource_x_pi_carrier.c Makefile
	awk '/^UT_TEST\(/ { stop=1 } !stop { print; lines++ } \
	     END { if (!stop || lines < 140) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
clean distclean maintainer-clean: clean-resource-x-x-source-carrier
.PHONY: clean-resource-x-x-source-carrier
clean-resource-x-x-source-carrier:
	rm -f test_cluster_resource_x_x_source_carrier test_cluster_resource_x_pi_fixture.inc \
		test_cluster_resource_x_pi_fixture.inc.tmp

TESTS += test_cluster_resource_x_s_source
all: test_cluster_resource_x_s_source
test_cluster_resource_x_s_source: test_cluster_resource_x_master_ack_fixture.inc \
		test_cluster_resource_x_acquire_fixture.inc test_cluster_resource_x_acquire_candidate.inc \
		test_cluster_resource_x_decision_owner_layout.inc \
		cluster_unit_port_stubs.o cluster_catalog_trace_test.o
clean distclean maintainer-clean: clean-resource-x-s-source
.PHONY: clean-resource-x-s-source
clean-resource-x-s-source:
	rm -f test_cluster_resource_x_s_source

# Same original PCM requester owner and independent complete-wire builders.
TESTS += test_cluster_resource_x_requester_evidence
all: test_cluster_resource_x_requester_evidence
test_cluster_resource_x_requester_evidence: test_cluster_resource_x_requester_evidence.c \
		test_cluster_pcm_lock test_cluster_resource_x_transport_frames.inc
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-DGCS_BLOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_gcs_block.c"' \
		-DPCM_LOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_pcm_lock.c"' \
		$< test_cluster_page_wal_product.o test_cluster_page_data_stable.o \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(CLUSTER_VERSION_O) \
		test_cluster_pcm_lock_clock_product.o $(CLUSTER_RESOURCE_X_IDENTITY_O) \
		$(CLUSTER_RESOURCE_X_NODE_WIRE_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) -o $@
clean distclean maintainer-clean: clean-requester-evidence
.PHONY: clean-requester-evidence
clean-requester-evidence:
	rm -f test_cluster_resource_x_requester_evidence

# Original receiver and requester admission, with the real codec/PCM owners.
TESTS += test_cluster_resource_x_requester_ingress
all: test_cluster_resource_x_requester_ingress
test_cluster_resource_x_requester_ingress: test_cluster_resource_x_requester_ingress.c \
		test_cluster_resource_x_master_done_ingress.inc \
		test_cluster_resource_x_master_ack_fixture.inc \
		test_cluster_resource_x_acquire_fixture.inc test_cluster_resource_x_acquire_candidate.inc \
		test_cluster_resource_x_decision_owner_layout.inc \
		test_cluster_resource_x_requester_evidence_fixture.inc \
		test_cluster_resource_x_requester_ingress.inc \
		test_cluster_resource_x_transport_frames.inc test_cluster_pcm_lock
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-DGCS_BLOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_gcs_block.c"' \
		-DPCM_LOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_pcm_lock.c"' \
		$< test_cluster_page_wal_product.o test_cluster_page_data_stable.o \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(CLUSTER_VERSION_O) \
		test_cluster_pcm_lock_clock_product.o $(CLUSTER_RESOURCE_X_IDENTITY_O) \
		$(CLUSTER_RESOURCE_X_NODE_WIRE_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) -o $@

test_cluster_resource_x_requester_evidence_fixture.inc: test_cluster_resource_x_requester_evidence.c Makefile
	awk '/^typedef struct EvidenceFixture / { emit=1; begin++ } \
	     /^UT_TEST\(/ { end++; exit } emit { print } \
	     END { if (begin != 1 || end != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_resource_x_requester_ingress.inc: $(top_srcdir)/src/backend/cluster/cluster_gcs_block.c Makefile
	awk '/^\/\* BEGIN holder source diagnostics \*\//,/^\/\* END holder source diagnostics \*\// { print; next } \
	     /^\/\* BEGIN resource-x data retain helpers \*\//,/^\/\* END resource-x data retain helpers \*\// { print; next } \
	     /^typedef enum GcsBlockResourceXDiagnostic / { emit=1; types++ } \
	     /^gcs_block_resource_x_frame_diagnostic\(/ { print "static GcsBlockResourceXDiagnostic"; emit=1; bodies++ } \
	     /^gcs_block_resource_x_(defer_requester_join|requester_join_ingress)\(/ { print "static ResourceXApplyResult"; emit=1; bodies++ } \
	     /^gcs_block_resource_x_gate_session_recheck_result\(/ { print "static ResourceXApplyResult"; emit=1; bodies++ } \
	     /^gcs_block_try_resource_x_frame\(/ { print "static bool"; emit=1; bodies++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (types != 1 || bodies != 5 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

clean distclean maintainer-clean: clean-requester-ingress
.PHONY: clean-requester-ingress
clean-requester-ingress:
	rm -f test_cluster_resource_x_requester_ingress \
		test_cluster_resource_x_requester_evidence_fixture.inc test_cluster_resource_x_requester_evidence_fixture.inc.tmp \
		test_cluster_resource_x_requester_ingress.inc test_cluster_resource_x_requester_ingress.inc.tmp

# Original GCS canonical handoff through conditional A and send scheduling.
TESTS += test_cluster_resource_x_master_publish_tick
all: test_cluster_resource_x_master_publish_tick
test_cluster_resource_x_master_publish_tick: test_cluster_resource_x_master_publish_tick.c \
		test_cluster_resource_x_master_ack_fixture.inc \
		test_cluster_resource_x_acquire_fixture.inc test_cluster_resource_x_acquire_candidate.inc \
		test_cluster_resource_x_decision_owner_layout.inc test_cluster_pcm_lock
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-DGCS_BLOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_gcs_block.c"' \
		-DPCM_LOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_pcm_lock.c"' \
		$< test_cluster_page_wal_product.o test_cluster_page_data_stable.o \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(CLUSTER_VERSION_O) \
		test_cluster_pcm_lock_clock_product.o $(CLUSTER_RESOURCE_X_IDENTITY_O) \
		$(CLUSTER_RESOURCE_X_NODE_WIRE_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) -o $@
clean distclean maintainer-clean: clean-master-publish-tick
.PHONY: clean-master-publish-tick
clean-master-publish-tick:
	rm -f test_cluster_resource_x_master_publish_tick

# Original native reservation -> process-local complete acquisition identity.
TESTS += test_cluster_native_acquire_intent
all: test_cluster_native_acquire_intent
test_cluster_native_acquire_intent: test_cluster_native_acquire_intent.c \
		test_cluster_native_acquire_intent.inc test_cluster_pcm_own
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-DBUFMGR_SOURCE_PATH='"$(top_srcdir)/src/backend/storage/buffer/bufmgr.c"' \
		$< $(CLUSTER_PCM_OWN_O) $(CLUSTER_UNIT_PORT_LIBS) -o $@
test_cluster_native_acquire_intent.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^cluster_bufmgr_acquire_process_backend_id\(/ { print "static int32"; emit=1 } \
	     /^cluster_bufmgr_acquire_process_matches\(/ { print "static bool"; emit=1 } \
	     /^cluster_bufmgr_acquire_s_output\(/ { print "static bool"; emit=1 } \
	     /^cluster_bufmgr_pcm_own_observe_acquire_intent\(/ { print "ClusterPcmOwnResult"; emit=1; found++ } \
	     /^cluster_bufmgr_pcm_own_acquire_intent_exact\(/ { print "ClusterPcmOwnResult"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (found != 2 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
clean distclean maintainer-clean: clean-native-acquire-intent
.PHONY: clean-native-acquire-intent
clean-native-acquire-intent:
	rm -f test_cluster_native_acquire_intent test_cluster_native_acquire_intent.inc test_cluster_native_acquire_intent.inc.tmp

# Original pinned reservation through the actual requester physical handoff.
TESTS += test_cluster_native_request_send
all: test_cluster_native_request_send
test_cluster_native_request_send: test_cluster_native_request_send.c \
		test_cluster_native_request_send.inc test_cluster_native_request_ring.inc \
		test_cluster_native_acquire_intent.inc test_cluster_pcm_snapshot_owner.inc \
		test_cluster_pcm_lock $(CLUSTER_PCM_OWN_O) unit_test.h \
		$(top_srcdir)/src/include/cluster/cluster_lms.h \
		$(top_srcdir)/src/include/cluster/cluster_pcm_x_bufmgr.h
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-DGCS_BLOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_gcs_block.c"' \
		-DPCM_LOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_pcm_lock.c"' \
		$< test_cluster_page_wal_product.o test_cluster_page_data_stable.o \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(CLUSTER_VERSION_O) \
		test_cluster_pcm_lock_clock_product.o $(CLUSTER_RESOURCE_X_IDENTITY_O) \
		$(CLUSTER_RESOURCE_X_NODE_WIRE_O) $(CLUSTER_PCM_OWN_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) -o $@
test_cluster_native_request_send.inc: $(top_srcdir)/src/backend/cluster/cluster_lms_outbound.c Makefile
	awk '/^cluster_lms_outbound_enqueue_resource_x_acquire(_until)?\(/ { print "ClusterLmsEnqueueResult"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (found != 2 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
test_cluster_native_request_ring.inc: $(top_srcdir)/src/backend/cluster/cluster_lms_outbound.c Makefile
	awk '/^#define PGRAC_LMS_OUTBOUND_(CAPACITY|PAYLOAD_MAX|COMPLETION_RESERVE) / { print; constants++ } \
	     /^typedef enum ClusterLmsOutboundKind / { emit=1; types++ } \
	     /^typedef struct ClusterLmsOutbound(Slot|State|SharedState) / { emit=1; types++ } \
	     /^static ClusterLmsOutbound(SharedState|State) \*cluster_lms_outbound_/ { print; globals++ } \
	     /^static LWLock \*cluster_lms_outbound_locks/ { print; globals++ } \
	     /^#define OB_(RING|LOCK)\(/ { print; constants++ } \
	     /^lms_outbound_resource_x_transport_mutation_mark\(/ { print "static bool"; emit=1; bodies++ } \
	     /^lms_outbound_wait_epoch_changed\(/ { print "static bool"; emit=1; bodies++ } \
	     /^lms_outbound_wait_capacity\(/ { print "static bool"; emit=1; bodies++ } \
	     /^lms_outbound_enqueue_resource_x_requester_until\(/ { print "static ClusterLmsEnqueueResult"; emit=1; bodies++ } \
	     /^cluster_lms_outbound_enqueue_resource_x_requester\(/ { print "ClusterLmsEnqueueResult"; emit=1; bodies++ } \
	     /^cluster_lms_outbound_resource_x_send_complete\(/ { print "void"; emit=1; bodies++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (constants != 5 || types != 4 || globals != 3 || bodies != 6 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
clean distclean maintainer-clean: clean-native-request-send
.PHONY: clean-native-request-send
clean-native-request-send:
	rm -f test_cluster_native_request_send test_cluster_native_request_send.inc test_cluster_native_request_send.inc.tmp \
		test_cluster_native_request_ring.inc test_cluster_native_request_ring.inc.tmp

# Original native identity -> complete acquisition materials, without native C.
TESTS += test_cluster_native_acquire_input
all: test_cluster_native_acquire_input
test_cluster_native_acquire_input: test_cluster_native_acquire_input.c \
        test_cluster_native_acquire_input.inc test_cluster_native_request_fixture.inc \
        test_cluster_acquire_evidence_fixture.inc test_cluster_resource_x_transport_frames.inc \
        test_cluster_native_request_send $(CLUSTER_PCM_OWN_O) \
        $(top_srcdir)/src/include/cluster/cluster_pcm_lock.h \
        $(top_srcdir)/src/include/cluster/cluster_pcm_x_bufmgr.h
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-DGCS_BLOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_gcs_block.c"' \
		-DPCM_LOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_pcm_lock.c"' \
		$< test_cluster_page_wal_product.o test_cluster_page_data_stable.o \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(CLUSTER_VERSION_O) \
		test_cluster_pcm_lock_clock_product.o $(CLUSTER_RESOURCE_X_IDENTITY_O) \
		$(CLUSTER_RESOURCE_X_NODE_WIRE_O) $(CLUSTER_PCM_OWN_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) -o $@
test_cluster_native_acquire_input.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^cluster_bufmgr_acquire_resident_base\(/ { print "static ResourceXApplyResult"; emit=1; found++ } \
	     /^cluster_bufmgr_acquire_wire_episode\(/ { print "static bool"; emit=1; found++ } \
	     /^cluster_bufmgr_pcm_own_acquire_input_exact\(/ { print "ResourceXApplyResult"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } END { if (found != 3 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
test_cluster_native_request_fixture.inc: test_cluster_native_request_send.c Makefile
	awk '/^UT_TEST\(/ { stop=1 } !stop { print; lines++ } \
	     END { if (!stop || lines < 100) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
test_cluster_acquire_evidence_fixture.inc: test_cluster_resource_x_requester_evidence.c Makefile
	awk '/^typedef struct EvidenceFixture / { emit=1; found++ } /^UT_TEST\(/ { emit=0; stop=1 } \
	     emit && !stop { print } END { if (found != 1 || !stop) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
clean distclean maintainer-clean: clean-native-acquire-input
.PHONY: clean-native-acquire-input
clean-native-acquire-input:
	rm -f test_cluster_native_acquire_input test_cluster_native_acquire_input.inc test_cluster_native_acquire_input.inc.tmp \
		test_cluster_native_request_fixture.inc test_cluster_native_request_fixture.inc.tmp \
		test_cluster_acquire_evidence_fixture.inc test_cluster_acquire_evidence_fixture.inc.tmp

# Complete original materials -> one pre-native executor, without IO/C.
TESTS += test_cluster_native_acquire_claim
all: test_cluster_native_acquire_claim
test_cluster_native_acquire_claim: test_cluster_native_acquire_claim.c \
        test_cluster_native_acquire_claim.inc test_cluster_native_acquire_input_fixture.inc \
        test_cluster_native_acquire_input $(CLUSTER_PCM_OWN_O) \
        $(top_srcdir)/src/include/cluster/cluster_pcm_lock.h \
        $(top_srcdir)/src/include/cluster/cluster_pcm_x_bufmgr.h
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-DGCS_BLOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_gcs_block.c"' \
		-DPCM_LOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_pcm_lock.c"' \
		$< test_cluster_page_wal_product.o test_cluster_page_data_stable.o \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(CLUSTER_VERSION_O) \
		test_cluster_pcm_lock_clock_product.o $(CLUSTER_RESOURCE_X_IDENTITY_O) \
		$(CLUSTER_RESOURCE_X_NODE_WIRE_O) $(CLUSTER_PCM_OWN_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) -o $@
test_cluster_native_acquire_claim.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^cluster_bufmgr_pcm_own_acquire_claim_exact\(/ { print "ResourceXApplyResult"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } END { if (found != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
test_cluster_native_acquire_input_fixture.inc: test_cluster_native_acquire_input.c Makefile
	awk '/^UT_TEST\(/ { stop=1 } !stop { print; lines++ } \
	     END { if (!stop || lines < 100) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
clean distclean maintainer-clean: clean-native-acquire-claim
.PHONY: clean-native-acquire-claim
clean-native-acquire-claim:
	rm -f test_cluster_native_acquire_claim test_cluster_native_acquire_claim.inc test_cluster_native_acquire_claim.inc.tmp \
		test_cluster_native_acquire_input_fixture.inc test_cluster_native_acquire_input_fixture.inc.tmp

# Original native preparation only; no physical operation or native C.
TESTS += test_cluster_native_acquire_stage
all: test_cluster_native_acquire_stage
test_cluster_native_acquire_stage: test_cluster_native_acquire_stage.c \
        test_cluster_native_acquire_stage.inc test_cluster_native_acquire_claim_fixture.inc \
        test_cluster_native_acquire_claim $(CLUSTER_PCM_OWN_O) \
        $(top_srcdir)/src/include/cluster/cluster_pcm_lock.h \
        $(top_srcdir)/src/include/cluster/cluster_pcm_x_bufmgr.h
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-DGCS_BLOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_gcs_block.c"' \
		-DPCM_LOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_pcm_lock.c"' \
		$< test_cluster_page_wal_product.o test_cluster_page_data_stable.o \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(CLUSTER_VERSION_O) \
		test_cluster_pcm_lock_clock_product.o $(CLUSTER_RESOURCE_X_IDENTITY_O) \
		$(CLUSTER_RESOURCE_X_NODE_WIRE_O) $(CLUSTER_PCM_OWN_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) -o $@
test_cluster_native_acquire_stage.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^\/\* Original staged acquisition preparation/ { emit=1; found++ } \
	     /^static bool$$/ && emit { pending=1; next } \
	     /^cluster_bufmgr_resource_x_wait_retry\(/ && pending { emit=0; stop=1 } \
	     emit { if (pending) { print "static bool"; pending=0 } print } \
	     END { if (found != 1 || !stop) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
test_cluster_native_acquire_claim_fixture.inc: test_cluster_native_acquire_claim.c Makefile
	awk '/^UT_TEST\(/ { stop=1 } !stop { print; lines++ } \
	     END { if (!stop || lines < 50) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
clean distclean maintainer-clean: clean-native-acquire-stage
.PHONY: clean-native-acquire-stage
clean-native-acquire-stage:
	rm -f test_cluster_native_acquire_stage test_cluster_native_acquire_stage.inc test_cluster_native_acquire_stage.inc.tmp \
		test_cluster_native_acquire_claim_fixture.inc test_cluster_native_acquire_claim_fixture.inc.tmp

# Original execution ownership and exact native ResourceOwner IO membership.
TESTS += test_cluster_native_acquire_execution
all: test_cluster_native_acquire_execution
test_cluster_native_acquire_execution: test_cluster_native_acquire_execution.c \
        test_cluster_native_acquire_execution.inc test_cluster_native_acquire_stage_fixture.inc \
        test_cluster_acquire_resowner_types.inc test_cluster_acquire_resowner.inc \
        test_cluster_native_acquire_stage $(CLUSTER_PCM_OWN_O) \
        $(top_srcdir)/src/include/cluster/cluster_pcm_lock.h \
        $(top_srcdir)/src/include/cluster/cluster_pcm_x_bufmgr.h
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-DGCS_BLOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_gcs_block.c"' \
		-DPCM_LOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_pcm_lock.c"' \
		$< test_cluster_page_wal_product.o test_cluster_page_data_stable.o \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(CLUSTER_VERSION_O) \
		test_cluster_pcm_lock_clock_product.o $(CLUSTER_RESOURCE_X_IDENTITY_O) \
		$(CLUSTER_RESOURCE_X_NODE_WIRE_O) $(CLUSTER_PCM_OWN_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) -o $@
test_cluster_native_acquire_execution.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^\/\* Original acquisition execution ownership/ { emit=1; found++ } \
	     /^\/\* End original acquisition execution ownership/ { emit=0; stop=1 } \
	     emit { print } END { if (found != 1 || !stop) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
test_cluster_native_acquire_stage_fixture.inc: test_cluster_native_acquire_stage.c Makefile
	awk '/^UT_TEST\(/ { stop=1 } !stop { print; lines++ } \
	     END { if (!stop || lines < 50) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
clean distclean maintainer-clean: clean-native-acquire-execution clean-native-acquire-execution-resowner
.PHONY: clean-native-acquire-execution
clean-native-acquire-execution:
	rm -f test_cluster_native_acquire_execution test_cluster_native_acquire_execution.inc test_cluster_native_acquire_execution.inc.tmp \
		test_cluster_native_acquire_stage_fixture.inc test_cluster_native_acquire_stage_fixture.inc.tmp

test_cluster_acquire_resowner_types.inc: $(top_srcdir)/src/backend/utils/resowner/resowner.c Makefile
	awk '/^#define FileGetDatum/ { emit=1; found++ } emit { print } \
	     /^}.*ResourceOwnerData;/ { emit=0; stop=1 } \
	     END { if (found != 1 || !stop) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
test_cluster_acquire_resowner.inc: $(top_srcdir)/src/backend/utils/resowner/resowner.c Makefile
	awk 'BEGIN { print "static void ResourceArrayAdd(ResourceArray *, Datum);" } \
	     /^ResourceArray(Init|Enlarge|Add)\(/ { print "static void"; emit=1; found++ } \
	     /^ResourceArrayRemove\(/ { print "static bool"; emit=1; found++ } \
	     /^ResourceOwnerCreate\(/ { print "ResourceOwner"; emit=1; found++ } \
	     /^ResourceOwner(EnlargeBufferIOs|RememberBufferIO|ForgetBufferIO)\(/ { print "void"; emit=1; found++ } \
	     /^ResourceOwnerHasBufferIO\(/ { print "bool"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } END { if (found != 9 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
.PHONY: clean-native-acquire-execution-resowner
clean-native-acquire-execution-resowner:
	rm -f test_cluster_acquire_resowner_types.inc test_cluster_acquire_resowner_types.inc.tmp \
		test_cluster_acquire_resowner.inc test_cluster_acquire_resowner.inc.tmp

# Original first-fill disk execution and actual page verification.
TESTS += test_cluster_native_disk_read
all: test_cluster_native_disk_read
test_cluster_native_disk_read: test_cluster_native_disk_read.c \
        test_cluster_native_disk_read.inc test_cluster_native_acquire_execution_fixture.inc \
        test_cluster_acquire_resowner_types.inc test_cluster_acquire_resowner.inc \
        test_cluster_native_acquire_execution test_cluster_space_bufpage_product.o $(CLUSTER_PCM_OWN_O) \
        $(top_srcdir)/src/include/cluster/cluster_pcm_lock.h \
        $(top_srcdir)/src/include/cluster/cluster_pcm_x_bufmgr.h
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-DGCS_BLOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_gcs_block.c"' \
		-DPCM_LOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_pcm_lock.c"' \
		$< test_cluster_space_bufpage_product.o test_cluster_page_wal_product.o test_cluster_page_data_stable.o \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(CLUSTER_VERSION_O) \
		test_cluster_pcm_lock_clock_product.o $(CLUSTER_RESOURCE_X_IDENTITY_O) \
		$(CLUSTER_RESOURCE_X_NODE_WIRE_O) $(CLUSTER_PCM_OWN_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) -o $@
test_cluster_native_disk_read.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^\/\* Original first-fill disk execution/ { emit=1; found++ } \
	     /^\/\* End original first-fill disk execution/ { emit=0; stop=1 } \
	     emit { print } END { if (found != 1 || !stop) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
test_cluster_native_acquire_execution_fixture.inc: test_cluster_native_acquire_execution.c Makefile
	awk '/^UT_TEST\(/ { stop=1 } !stop { print; lines++ } \
	     END { if (!stop || lines < 50) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
clean distclean maintainer-clean: clean-native-disk-read
.PHONY: clean-native-disk-read
clean-native-disk-read:
	rm -f test_cluster_native_disk_read test_cluster_native_disk_read.inc test_cluster_native_disk_read.inc.tmp \
		test_cluster_native_acquire_execution_fixture.inc test_cluster_native_acquire_execution_fixture.inc.tmp

# Exact native read-executor transition; generic commits remain fenced.
TESTS += test_cluster_native_read_commit
all: test_cluster_native_read_commit
test_cluster_native_read_commit: test_cluster_native_read_commit.c unit_test.h \
        $(CLUSTER_PCM_OWN_O) $(top_srcdir)/src/include/cluster/cluster_pcm_own.h
	$(CC) $(CFLAGS) $(CPPFLAGS) $< $(CLUSTER_PCM_OWN_O) $(CLUSTER_UNIT_PORT_LIBS) -o $@
clean distclean maintainer-clean: clean-native-read-commit
.PHONY: clean-native-read-commit
clean-native-read-commit:
	rm -f test_cluster_native_read_commit

# Actual shared staging of the original verified first-fill DISK source.
TESTS += test_cluster_native_disk_stage
all: test_cluster_native_disk_stage
test_cluster_native_disk_stage: test_cluster_native_disk_stage.c \
        test_cluster_native_disk_stage.inc test_cluster_native_disk_read_fixture.inc \
        test_cluster_native_disk_read
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-DGCS_BLOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_gcs_block.c"' \
		-DPCM_LOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_pcm_lock.c"' \
		$< test_cluster_space_bufpage_product.o test_cluster_page_wal_product.o test_cluster_page_data_stable.o \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(CLUSTER_VERSION_O) \
		test_cluster_pcm_lock_clock_product.o $(CLUSTER_RESOURCE_X_IDENTITY_O) \
		$(CLUSTER_RESOURCE_X_NODE_WIRE_O) $(CLUSTER_PCM_OWN_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) -o $@
test_cluster_native_disk_stage.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^\/\* Original first-fill shared disk staging/ { emit=1; found++ } \
	     /^\/\* End original first-fill shared disk staging/ { emit=0; stop=1 } \
	     emit { print } END { if (found != 1 || !stop) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
test_cluster_native_disk_read_fixture.inc: test_cluster_native_disk_read.c Makefile
	awk '/^UT_TEST\(/ { stop=1 } !stop { print; lines++ } \
	     END { if (!stop || lines < 100) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
clean distclean maintainer-clean: clean-native-disk-stage
.PHONY: clean-native-disk-stage
clean-native-disk-stage:
	rm -f test_cluster_native_disk_stage test_cluster_native_disk_stage.inc test_cluster_native_disk_stage.inc.tmp \
		test_cluster_native_disk_read_fixture.inc test_cluster_native_disk_read_fixture.inc.tmp

# Original disk S native/IO completion and exact same-E receipt.
TESTS += test_cluster_native_disk_complete
all: test_cluster_native_disk_complete
test_cluster_native_disk_complete: test_cluster_native_disk_complete.c \
        test_cluster_native_disk_complete.inc test_cluster_native_disk_terminate.inc \
        test_cluster_native_disk_stage_fixture.inc test_cluster_native_disk_stage
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-DGCS_BLOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_gcs_block.c"' \
		-DPCM_LOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_pcm_lock.c"' \
		$< test_cluster_space_bufpage_product.o test_cluster_page_wal_product.o test_cluster_page_data_stable.o \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(CLUSTER_VERSION_O) \
		test_cluster_pcm_lock_clock_product.o $(CLUSTER_RESOURCE_X_IDENTITY_O) \
		$(CLUSTER_RESOURCE_X_NODE_WIRE_O) $(CLUSTER_PCM_OWN_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) -o $@
test_cluster_native_disk_complete.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^\/\* Original first-fill disk completion/ { emit=1; found++ } \
	     /^\/\* End original first-fill disk completion/ { emit=0; stop=1 } \
	     emit { print } END { if (found != 1 || !stop) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
test_cluster_native_disk_terminate.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^TerminateBufferIO\(BufferDesc \*buf, bool clear_dirty, uint32 set_flag_bits\)/ \
	     { print "static void"; emit=1; found++ } emit { print } /^}/ && emit { emit=0; stop=1 } \
	     END { if (found != 1 || !stop || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
test_cluster_native_disk_stage_fixture.inc: test_cluster_native_disk_stage.c Makefile
	awk '/^UT_TEST\(/ { stop=1 } !stop { print; lines++ } \
	     END { if (!stop || lines < 100) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
clean distclean maintainer-clean: clean-native-disk-complete
.PHONY: clean-native-disk-complete
clean-native-disk-complete:
	rm -f test_cluster_native_disk_complete test_cluster_native_disk_complete.inc test_cluster_native_disk_complete.inc.tmp \
		test_cluster_native_disk_terminate.inc test_cluster_native_disk_terminate.inc.tmp \
		test_cluster_native_disk_stage_fixture.inc test_cluster_native_disk_stage_fixture.inc.tmp

# Original completed disk S to the retained requester DONE owner.
TESTS += test_cluster_native_disk_done
all: test_cluster_native_disk_done
test_cluster_native_disk_done: test_cluster_native_disk_done.c \
        test_cluster_native_disk_complete_fixture.inc test_cluster_native_disk_done.inc \
		test_cluster_native_disk_done_candidate.inc test_cluster_native_disk_done_lms.inc \
        test_cluster_resource_x_decision_owner_layout.inc test_cluster_native_disk_complete
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-DGCS_BLOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_gcs_block.c"' \
		-DPCM_LOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_pcm_lock.c"' \
		$< test_cluster_space_bufpage_product.o test_cluster_page_wal_product.o test_cluster_page_data_stable.o \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(CLUSTER_VERSION_O) \
		test_cluster_pcm_lock_clock_product.o $(CLUSTER_RESOURCE_X_IDENTITY_O) \
		$(CLUSTER_RESOURCE_X_NODE_WIRE_O) $(CLUSTER_PCM_OWN_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) -o $@
test_cluster_native_disk_complete_fixture.inc: test_cluster_native_disk_complete.c Makefile
	awk '/^UT_TEST\(/ { stop=1 } !stop { print; lines++ } \
	     END { if (!stop || lines < 150) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
test_cluster_native_disk_done.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^\/\* Original disk completion DONE/ { emit=1; found++ } \
	     /^\/\* End original disk completion DONE/ { emit=0; stop=1 } \
	     emit { print } END { if (found != 1 || !stop) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
clean distclean maintainer-clean: clean-native-disk-done
.PHONY: clean-native-disk-done
clean-native-disk-done:
	rm -f test_cluster_native_disk_done test_cluster_native_disk_done.inc test_cluster_native_disk_done.inc.tmp \
		test_cluster_native_disk_done_candidate.inc test_cluster_native_disk_done_candidate.inc.tmp \
		test_cluster_native_disk_done_lms.inc test_cluster_native_disk_done_lms.inc.tmp \
		test_cluster_native_disk_complete_fixture.inc test_cluster_native_disk_complete_fixture.inc.tmp

test_cluster_native_disk_done_candidate.inc: $(top_srcdir)/src/backend/cluster/cluster_gcs_block.c Makefile
	awk '/^gcs_block_resource_x_payload_candidate\(/ { print "static bool"; emit=1; found++ } \
	     emit { print } /^}/ && emit { emit=0; stop=1 } \
	     END { if (found != 1 || !stop || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_native_disk_done_lms.inc: $(top_srcdir)/src/backend/cluster/cluster_lms_outbound.c Makefile
	awk '/^lms_outbound_resource_x_intent_(valid|payload_valid)\(/ { print "static bool"; emit=1; found++ } \
	     /^lms_outbound_resource_x_intent_msg_type\(/ { print "static uint8"; emit=1; found++ } \
	     /^cluster_lms_outbound_enqueue_resource_x_intent\(/ { print "ClusterLmsEnqueueResult"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (found != 4 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

# Original authenticated master normal completion, including the early arrival.
TESTS += test_cluster_resource_x_master_done
all: test_cluster_resource_x_master_done
test_cluster_resource_x_master_done: test_cluster_resource_x_master_done.c \
		test_cluster_resource_x_master_ack_fixture.inc test_cluster_resource_x_master_done_ingress.inc \
		test_cluster_resource_x_acquire_fixture.inc test_cluster_resource_x_acquire_candidate.inc \
		test_cluster_resource_x_decision_owner_layout.inc \
		cluster_unit_port_stubs.o cluster_catalog_trace_test.o
test_cluster_resource_x_master_done_ingress.inc: $(top_srcdir)/src/backend/cluster/cluster_gcs_block.c Makefile
	awk '/^\/\* Original authenticated master DISK\/S DONE ingress/ { emit=1; found++ } \
	     /^\/\* End original authenticated master DISK\/S DONE ingress/ { emit=0; stop=1 } \
	     emit { print } END { if (found != 1 || !stop) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
clean distclean maintainer-clean: clean-resource-x-master-done
.PHONY: clean-resource-x-master-done
clean-resource-x-master-done:
	rm -f test_cluster_resource_x_master_done test_cluster_resource_x_master_done_ingress.inc \
		test_cluster_resource_x_master_done_ingress.inc.tmp

# Master consumed-notification uses the original grant transport owner.
TESTS += test_cluster_resource_x_master_consumed
all: test_cluster_resource_x_master_consumed
test_cluster_resource_x_master_consumed: test_cluster_resource_x_master_done_fixture.inc \
		test_cluster_resource_x_consumed_lms.inc test_cluster_resource_x_consumed_ring.inc \
		test_cluster_resource_x_master_done_ingress.inc test_cluster_resource_x_master_ack_fixture.inc \
		test_cluster_resource_x_decision_owner_layout.inc test_cluster_resource_x_acquire_fixture.inc \
		test_cluster_resource_x_acquire_candidate.inc cluster_unit_port_stubs.o cluster_catalog_trace_test.o
test_cluster_resource_x_master_done_fixture.inc: test_cluster_resource_x_master_done.c Makefile
	awk '/^UT_TEST\(/ { stop=1 } !stop { print; lines++ } \
	     END { if (!stop || lines < 50) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
test_cluster_resource_x_consumed_lms.inc: $(top_srcdir)/src/backend/cluster/cluster_lms_outbound.c Makefile
	awk '/^lms_outbound_resource_x_intent_(valid|payload_valid)\(/ { print "static bool"; emit=1; found++ } \
	     /^lms_outbound_resource_x_intent_msg_type\(/ { print "static uint8"; emit=1; found++ } \
	     /^cluster_lms_outbound_enqueue_resource_x_intent\(/ { print "ClusterLmsEnqueueResult"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (found != 4 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
clean distclean maintainer-clean: clean-resource-x-master-consumed
.PHONY: clean-resource-x-master-consumed
clean-resource-x-master-consumed:
	rm -f test_cluster_resource_x_master_consumed test_cluster_resource_x_master_done_fixture.inc \
		test_cluster_resource_x_master_done_fixture.inc.tmp test_cluster_resource_x_consumed_lms.inc \
		test_cluster_resource_x_consumed_lms.inc.tmp test_cluster_resource_x_consumed_ring.inc \
		test_cluster_resource_x_consumed_ring.inc.tmp

test_cluster_resource_x_consumed_ring.inc: test_cluster_native_request_ring.inc Makefile
	awk '/^(static )?ClusterLmsEnqueueResult$$/ { stop=1 } !stop { print; lines++ } \
	     END { if (!stop || lines < 50) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

# Original requester receipt and native S retirement after master consumption.
TESTS += test_cluster_native_read_settle
all: test_cluster_native_read_settle
test_cluster_native_read_settle: test_cluster_native_read_settle.c \
		test_cluster_native_disk_done_fixture.inc test_cluster_native_read_settle_ingress.inc \
		test_cluster_native_disk_complete_fixture.inc test_cluster_native_disk_done.inc \
		test_cluster_native_disk_done_candidate.inc test_cluster_native_disk_done_lms.inc \
		test_cluster_resource_x_decision_owner_layout.inc test_cluster_native_disk_done
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-DGCS_BLOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_gcs_block.c"' \
		-DPCM_LOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_pcm_lock.c"' \
		$< test_cluster_space_bufpage_product.o test_cluster_page_wal_product.o test_cluster_page_data_stable.o \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(CLUSTER_VERSION_O) \
		test_cluster_pcm_lock_clock_product.o $(CLUSTER_RESOURCE_X_IDENTITY_O) \
		$(CLUSTER_RESOURCE_X_NODE_WIRE_O) $(CLUSTER_PCM_OWN_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) -o $@
test_cluster_native_disk_done_fixture.inc: test_cluster_native_disk_done.c Makefile
	awk '/^UT_TEST\(/ { stop=1 } !stop { print; lines++ } \
	     END { if (!stop || lines < 100) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
test_cluster_native_read_settle_ingress.inc: $(top_srcdir)/src/backend/cluster/cluster_gcs_block.c Makefile
	awk '/^\/\* BEGIN resource-x data retain helpers \*\//,/^\/\* END resource-x data retain helpers \*\// { print; next } \
	     /^gcs_block_resource_x_gate_session_recheck_result\(/ { print "static ResourceXApplyResult"; emit=1; found++ } \
	     /^gcs_block_resource_x_(defer_requester_join|requester_join_ingress)\(/ { print "static ResourceXApplyResult"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (found != 3 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
clean distclean maintainer-clean: clean-native-read-settle
.PHONY: clean-native-read-settle
clean-native-read-settle:
	rm -f test_cluster_native_read_settle test_cluster_native_disk_done_fixture.inc \
		test_cluster_native_disk_done_fixture.inc.tmp test_cluster_native_read_settle_ingress.inc \
		test_cluster_native_read_settle_ingress.inc.tmp

# Same original execution recovery; actual native/PCM/DONE owner dependencies.
TESTS += test_cluster_native_read_resume
all: test_cluster_native_read_resume
test_cluster_native_read_resume: test_cluster_native_read_resume.c \
		test_cluster_native_read_settle_fixture.inc test_cluster_native_read_settle
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-DGCS_BLOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_gcs_block.c"' \
		-DPCM_LOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_pcm_lock.c"' \
		$< test_cluster_space_bufpage_product.o test_cluster_page_wal_product.o test_cluster_page_data_stable.o \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(CLUSTER_VERSION_O) \
		test_cluster_pcm_lock_clock_product.o $(CLUSTER_RESOURCE_X_IDENTITY_O) \
		$(CLUSTER_RESOURCE_X_NODE_WIRE_O) $(CLUSTER_PCM_OWN_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) -o $@
test_cluster_native_read_settle_fixture.inc: test_cluster_native_read_settle.c Makefile
	awk '/^UT_TEST\(/ { stop=1 } !stop { print; lines++ } \
	     END { if (!stop || lines < 100) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
clean distclean maintainer-clean: clean-native-read-resume
.PHONY: clean-native-read-resume
clean-native-read-resume:
	rm -f test_cluster_native_read_resume test_cluster_native_read_settle_fixture.inc \
		test_cluster_native_read_settle_fixture.inc.tmp

# Exact ARMED continuation through the original native and IO owners.
TESTS += test_cluster_native_read_continue
all: test_cluster_native_read_continue
test_cluster_native_read_continue: test_cluster_native_read_continue.c \
		test_cluster_native_read_continue.inc test_cluster_native_read_resume_fixture.inc \
		test_cluster_native_read_resume $(top_srcdir)/src/include/cluster/cluster_pcm_x_bufmgr.h
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-DGCS_BLOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_gcs_block.c"' \
		-DPCM_LOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_pcm_lock.c"' \
		$< test_cluster_space_bufpage_product.o test_cluster_page_wal_product.o test_cluster_page_data_stable.o \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(CLUSTER_VERSION_O) \
		test_cluster_pcm_lock_clock_product.o $(CLUSTER_RESOURCE_X_IDENTITY_O) \
		$(CLUSTER_RESOURCE_X_NODE_WIRE_O) $(CLUSTER_PCM_OWN_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) -o $@
test_cluster_native_read_resume_fixture.inc: test_cluster_native_read_resume.c Makefile
	awk '/^UT_TEST\(/ { stop=1 } !stop { print; lines++ } \
	     END { if (!stop || lines < 60) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
test_cluster_native_read_continue.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^\/\* Original armed disk continuation/ { emit=1; found++ } \
	     /^\/\* End original armed disk continuation/ { emit=0; stop=1 } \
	     emit { print } END { if (found != 1 || !stop) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
clean distclean maintainer-clean: clean-native-read-continue
.PHONY: clean-native-read-continue
clean-native-read-continue:
	rm -f test_cluster_native_read_continue test_cluster_native_read_resume_fixture.inc \
		test_cluster_native_read_resume_fixture.inc.tmp test_cluster_native_read_continue.inc \
		test_cluster_native_read_continue.inc.tmp

# Original uninstalled disk cancellation uses real native and input-IO owners.
TESTS += test_cluster_native_disk_quiet
all: test_cluster_native_disk_quiet
test_cluster_native_disk_quiet: test_cluster_native_disk_quiet.c \
		test_cluster_native_disk_quiet.inc test_cluster_native_read_continue_fixture.inc \
		test_cluster_native_disk_abort.inc test_cluster_native_read_continue \
		$(top_srcdir)/src/include/cluster/cluster_pcm_x_bufmgr.h
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-DGCS_BLOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_gcs_block.c"' \
		-DPCM_LOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_pcm_lock.c"' \
		$< test_cluster_space_bufpage_product.o test_cluster_page_wal_product.o test_cluster_page_data_stable.o \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(CLUSTER_VERSION_O) \
		test_cluster_pcm_lock_clock_product.o $(CLUSTER_RESOURCE_X_IDENTITY_O) \
		$(CLUSTER_RESOURCE_X_NODE_WIRE_O) $(CLUSTER_PCM_OWN_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) -o $@
test_cluster_native_read_continue_fixture.inc: test_cluster_native_read_continue.c Makefile
	awk '/^UT_TEST\(/ { stop=1 } !stop { print; lines++ } \
	     END { if (!stop || lines < 90) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
test_cluster_native_disk_abort.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^AbortBufferIO\(Buffer buffer\)/ { print "void"; emit=1; found++ } \
	     emit { print } /^}/ && emit { emit=0; stop=1 } \
	     END { if (found != 1 || !stop || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
test_cluster_native_disk_quiet.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^\/\* Original disk quiet handoff/ { emit=1; found++ } \
	     /^\/\* End original disk quiet handoff/ { emit=0; stop=1 } \
	     emit { print } END { if (found != 1 || !stop) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
clean distclean maintainer-clean: clean-native-disk-quiet
.PHONY: clean-native-disk-quiet
clean-native-disk-quiet:
	rm -f test_cluster_native_disk_quiet test_cluster_native_read_continue_fixture.inc \
		test_cluster_native_read_continue_fixture.inc.tmp test_cluster_native_disk_abort.inc \
		test_cluster_native_disk_abort.inc.tmp test_cluster_native_disk_quiet.inc \
		test_cluster_native_disk_quiet.inc.tmp

# Original quiet receipt uses retained send slots and passive LMS probes.
TESTS += test_cluster_native_quiet_notice test_cluster_resource_x_master_quiet
all: test_cluster_native_quiet_notice test_cluster_resource_x_master_quiet
test_cluster_native_quiet_notice: test_cluster_native_quiet_notice.c \
		test_cluster_native_disk_quiet_fixture.inc test_cluster_native_disk_quiet
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-DGCS_BLOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_gcs_block.c"' \
		-DPCM_LOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_pcm_lock.c"' \
		$< test_cluster_space_bufpage_product.o test_cluster_page_wal_product.o test_cluster_page_data_stable.o \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(CLUSTER_VERSION_O) \
		test_cluster_pcm_lock_clock_product.o $(CLUSTER_RESOURCE_X_IDENTITY_O) \
		$(CLUSTER_RESOURCE_X_NODE_WIRE_O) $(CLUSTER_PCM_OWN_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) -o $@
test_cluster_native_disk_quiet_fixture.inc: test_cluster_native_disk_quiet.c Makefile
	awk '/^UT_TEST\(/ { stop=1 } !stop { print; lines++ } \
	     END { if (!stop || lines < 150) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
test_cluster_resource_x_master_quiet: test_cluster_resource_x_master_consumed_fixture.inc \
		test_cluster_resource_x_master_consumed
test_cluster_resource_x_master_consumed_fixture.inc: test_cluster_resource_x_master_consumed.c Makefile
	awk '/^UT_TEST\(/ { stop=1 } !stop { print; lines++ } \
	     END { if (!stop || lines < 50) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
clean distclean maintainer-clean: clean-native-quiet-notice
.PHONY: clean-native-quiet-notice
clean-native-quiet-notice:
	rm -f test_cluster_native_quiet_notice test_cluster_native_disk_quiet_fixture.inc \
		test_cluster_native_disk_quiet_fixture.inc.tmp test_cluster_resource_x_master_quiet \
		test_cluster_resource_x_master_consumed_fixture.inc \
		test_cluster_resource_x_master_consumed_fixture.inc.tmp

# Original unarmed disk cancellation retains explicit absent-image evidence.
TESTS += test_cluster_native_unarmed_quiet test_cluster_resource_x_master_unarmed
all: test_cluster_native_unarmed_quiet test_cluster_resource_x_master_unarmed
test_cluster_native_unarmed_quiet: test_cluster_native_unarmed_quiet.c \
		test_cluster_native_quiet_notice_fixture.inc test_cluster_native_quiet_notice \
		test_cluster_native_unarmed_quiet.inc
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-DGCS_BLOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_gcs_block.c"' \
		-DPCM_LOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_pcm_lock.c"' \
		$< test_cluster_space_bufpage_product.o test_cluster_page_wal_product.o test_cluster_page_data_stable.o \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(CLUSTER_VERSION_O) \
		test_cluster_pcm_lock_clock_product.o $(CLUSTER_RESOURCE_X_IDENTITY_O) \
		$(CLUSTER_RESOURCE_X_NODE_WIRE_O) $(CLUSTER_PCM_OWN_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) -o $@
test_cluster_native_unarmed_quiet.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^\/\* Original unarmed disk quiet handoff/ { emit=1; found++ } \
	     /^\/\* End original unarmed disk quiet/ { emit=0; stop=1 } \
	     emit { print } END { if (found != 1 || !stop) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
test_cluster_native_quiet_notice_fixture.inc: test_cluster_native_quiet_notice.c Makefile
	awk '/^UT_TEST\(/ { stop=1 } !stop { print; lines++ } \
	     END { if (!stop || lines < 100) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
test_cluster_resource_x_master_unarmed: test_cluster_resource_x_master_consumed_fixture.inc \
		test_cluster_resource_x_master_consumed
clean distclean maintainer-clean: clean-native-unarmed-quiet
.PHONY: clean-native-unarmed-quiet
clean-native-unarmed-quiet:
	rm -f test_cluster_native_unarmed_quiet test_cluster_native_quiet_notice_fixture.inc \
		test_cluster_native_quiet_notice_fixture.inc.tmp test_cluster_resource_x_master_unarmed \
		test_cluster_native_unarmed_quiet.inc test_cluster_native_unarmed_quiet.inc.tmp

# Pre-decision cancellation retains late material under the original LMS.
TESTS += test_cluster_native_wait_cancel
all: test_cluster_native_wait_cancel
test_cluster_native_wait_cancel: test_cluster_native_wait_cancel.c \
		test_cluster_native_quiet_notice_fixture.inc test_cluster_native_quiet_notice \
		test_cluster_native_unarmed_quiet.inc test_cluster_native_wait_cancel.inc
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-DGCS_BLOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_gcs_block.c"' \
		-DPCM_LOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_pcm_lock.c"' \
		$< test_cluster_space_bufpage_product.o test_cluster_page_wal_product.o test_cluster_page_data_stable.o \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(CLUSTER_VERSION_O) \
		test_cluster_pcm_lock_clock_product.o $(CLUSTER_RESOURCE_X_IDENTITY_O) \
		$(CLUSTER_RESOURCE_X_NODE_WIRE_O) $(CLUSTER_PCM_OWN_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) -o $@
test_cluster_native_wait_cancel.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^\/\* Original pre-decision first-fill cancellation/ { emit=1; found++ } \
	     /^\/\* End original pre-decision first-fill cancellation/ { emit=0; stop=1 } \
	     emit { print } END { if (found != 1 || !stop) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
clean distclean maintainer-clean: clean-native-wait-cancel
.PHONY: clean-native-wait-cancel
clean-native-wait-cancel:
	rm -f test_cluster_native_wait_cancel test_cluster_native_wait_cancel.inc \
		test_cluster_native_wait_cancel.inc.tmp

# Ordinary miss composition retains the actual original cancellation bodies.
TESTS += test_cluster_native_first_fill
all: test_cluster_native_first_fill
test_cluster_native_first_fill: test_cluster_native_first_fill.c test_cluster_native_wait_cancel \
		test_cluster_native_resident_preserve.inc \
		test_cluster_native_wait_fixture.inc test_cluster_native_disk_guard.inc \
		test_cluster_native_disk_episode.inc test_cluster_native_image_episode.inc \
		test_cluster_native_first_fill_gcs.inc test_cluster_native_first_fill_native.inc \
		test_cluster_native_first_fill_cleanup.inc test_cluster_native_first_fill_evidence.inc
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-DGCS_BLOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_gcs_block.c"' \
		-DPCM_LOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_pcm_lock.c"' \
		$< test_cluster_space_bufpage_product.o test_cluster_page_wal_product.o test_cluster_page_data_stable.o \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(CLUSTER_VERSION_O) \
		test_cluster_pcm_lock_clock_product.o $(CLUSTER_RESOURCE_X_IDENTITY_O) \
		$(CLUSTER_RESOURCE_X_NODE_WIRE_O) $(CLUSTER_PCM_OWN_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) -o $@
test_cluster_native_wait_fixture.inc: test_cluster_native_wait_cancel.c Makefile
	awk '/^UT_TEST\(/ { stop=1 } !stop { print }' $< > $@.tmp
	mv $@.tmp $@
test_cluster_native_first_fill_gcs.inc test_cluster_native_first_fill_fixture.inc: test_cluster_native_peer_hello.inc
test_cluster_native_peer_hello.inc: $(top_srcdir)/src/backend/cluster/cluster_sf_dep.c Makefile
	awk '/^sf_peer_capability_wake\(/ { print "static void"; emit=1; found++ } \
	     /^cluster_sf_note_peer_hello_capabilities_gen\(/ { print "void"; emit=1; found++ } \
	     /^cluster_sf_peer_hello_observe\(/ { print "bool"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } END { if (found != 3 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
test_cluster_native_first_fill_gcs.inc: $(top_srcdir)/src/backend/cluster/cluster_gcs_block.c Makefile
	awk '/^\/\* Ordinary first-fill request driver/ { emit=1; found++ } \
	     /^\/\* End ordinary first-fill request driver/ { emit=0; stop=1 } \
	     emit { print } END { if (found != 1 || !stop) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
test_cluster_native_resident_preserve.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^cluster_bufmgr_pcm_own_acquire_preserve_resident_exact\(/ { print "ResourceXApplyResult"; emit=1; n++ } \
	     emit { print } /^}/ { emit=0 } END { if (n != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
clean distclean maintainer-clean: clean-native-resident-preserve
.PHONY: clean-native-resident-preserve
clean-native-resident-preserve:
	rm -f test_cluster_native_resident_preserve.inc test_cluster_native_resident_preserve.inc.tmp
test_cluster_native_first_fill_native.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^\/\* Ordinary first-fill owns one native reservation/ { emit=1; found++ } \
	     /^\/\* End ordinary first-fill native driver/ { emit=0; stop=1 } \
	     emit { print } END { if (found != 1 || !stop) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
test_cluster_native_first_fill_cleanup.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^\/\* The enclosing ordinary scope/ { emit=1; found++ } \
	     /^\/\* End ordinary first-fill executor cleanup/ { emit=0; stop=1 } \
	     emit { print } END { if (found != 1 || !stop) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
test_cluster_native_first_fill_evidence.inc: test_cluster_acquire_evidence_fixture.inc Makefile
	awk '/^evidence_begin\(/ { print "static bool"; emit=1; found++ } \
	     emit { print } /^}/ && emit { emit=0; stop=1 } \
	     END { if (found != 1 || !stop) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
clean distclean maintainer-clean: clean-native-first-fill
.PHONY: clean-native-first-fill
clean-native-first-fill:
	rm -f test_cluster_native_first_fill test_cluster_native_peer_hello.inc test_cluster_native_peer_hello.inc.tmp \
		test_cluster_native_wait_fixture.inc \
		test_cluster_native_wait_fixture.inc.tmp test_cluster_native_first_fill_gcs.inc \
		test_cluster_native_first_fill_gcs.inc.tmp test_cluster_native_first_fill_native.inc \
		test_cluster_native_first_fill_native.inc.tmp test_cluster_native_first_fill_cleanup.inc \
		test_cluster_native_first_fill_cleanup.inc.tmp test_cluster_native_first_fill_evidence.inc \
		test_cluster_native_first_fill_evidence.inc.tmp

# Original pre-C disk execution is bracketed before native IO/pin cleanup.
TESTS += test_cluster_native_resident_lock
all: test_cluster_native_resident_lock
test_cluster_native_resident_lock: test_cluster_native_resident_lock.c test_cluster_native_resident_fill \
		test_cluster_native_resident_fill_fixture.inc test_cluster_native_resident_lock_reserve.inc \
		test_cluster_native_resident_lock.inc test_cluster_native_resident_unlock.inc
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-DGCS_BLOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_gcs_block.c"' \
		-DPCM_LOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_pcm_lock.c"' \
		$< test_cluster_space_bufpage_product.o test_cluster_page_wal_product.o test_cluster_page_data_stable.o \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(CLUSTER_VERSION_O) \
		test_cluster_pcm_lock_clock_product.o $(CLUSTER_RESOURCE_X_IDENTITY_O) \
		$(CLUSTER_RESOURCE_X_NODE_WIRE_O) $(CLUSTER_PCM_OWN_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) -o $@
test_cluster_native_resident_fill_fixture.inc: test_cluster_native_resident_fill.c Makefile
	awk '/^UT_TEST\(/ { stop=1 } !stop { print }' $< > $@.tmp
	mv $@.tmp $@
test_cluster_native_resident_lock_reserve.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^cluster_bufmgr_pcm_own_snapshot\(/ { print "#ifndef NATIVE_RESIDENT_LOCK_REUSE_FIXTURE"; print "ClusterPcmOwnResult"; emit=1; snapshot++; snapshot_body=1 } \
	     /^cluster_pcm_own_begin_grant_reservation\(/ { print "static ClusterPcmOwnResult"; emit=1; begin++ } \
	     /^cluster_pcm_own_abort_grant_reservation\(/ { print "static ClusterPcmOwnResult"; emit=1; cancel++ } \
	     /^cluster_bufmgr_pcm_own_wake_waiters\(/ { print "static void"; emit=1; publisher++ } \
	     /^cluster_bufmgr_wait_native_slot\(/ { print "static ResourceXApplyResult"; emit=1; nativewait++ } \
	     /^cluster_bufmgr_pcm_begin_grant_reservation_wait\(/ { print "static ClusterPcmOwnResult"; emit=1; wait++ } \
	     emit { print } /^}/ { if (snapshot_body) { print "#endif"; snapshot_body=0 } emit=0 } \
	     END { if (publisher != 1 || nativewait != 1 || snapshot != 1 || begin != 1 || cancel != 1 || wait != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
test_cluster_native_resident_lock.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^\/\* Ordinary resident SHARE driver/ { emit=1; found++ } \
	     /^\/\* End ordinary resident SHARE driver/ { emit=0; stop=1 } \
	     emit { print } END { if (found != 1 || !stop) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
test_cluster_native_resident_unlock.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk 'BEGIN { print "static void rl_actual_unlock(BufferDesc *buf) {"; \
	       print "const int mode = BUFFER_LOCK_UNLOCK;"; \
	       print "ClusterPcmXWriterLedgerEntry *pcm_x_writer = NULL;"; \
	       print "bool pcm_x_writer_managed = false, pcm_shared_read_unlock = false;"; \
	       print "uint64 pcm_read_image_released_generation = 0;"; \
	       print "ClusterPcmOwnResult pcm_read_image_release_result = CLUSTER_PCM_OWN_STALE;"; \
	       print "bool pcm_read_image_release_attempted = false;"; \
	       print "(void)pcm_shared_read_unlock; if (mode == BUFFER_LOCK_UNLOCK) {" } \
	     /^\t\tpcm_x_writer = cluster_bufmgr_pcm_x_writer_find\(buf\);/ { emit=1; body++ } \
	     /^\telse if \(cluster_pcm_is_active\(\)/ && emit { emit=0; done++ } \
	     /^\tif \(mode == BUFFER_LOCK_UNLOCK$$/ { emit=1; tail++ } \
	     /^\treturn;$$/ && tail && emit { emit=0; stop++ } \
	     emit { print } END { print "}"; if (body != 1 || done != 1 || tail != 1 || stop != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
clean distclean maintainer-clean: clean-native-resident-lock
.PHONY: clean-native-resident-lock
clean-native-resident-lock:
	rm -f test_cluster_native_resident_lock test_cluster_native_resident_fill_fixture.inc \
		test_cluster_native_resident_fill_fixture.inc.tmp test_cluster_native_resident_lock_reserve.inc \
		test_cluster_native_resident_lock_reserve.inc.tmp test_cluster_native_resident_lock.inc \
		test_cluster_native_resident_lock.inc.tmp test_cluster_native_resident_unlock.inc \
		test_cluster_native_resident_unlock.inc.tmp

TESTS += test_cluster_native_resident_request
TESTS += test_cluster_native_resident_fill
all: test_cluster_native_resident_fill
test_cluster_native_resident_fill: test_cluster_native_resident_fill.c test_cluster_native_resident_request \
		test_cluster_native_resident_fixture.inc test_cluster_native_resident_fill.inc
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-DGCS_BLOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_gcs_block.c"' \
		-DPCM_LOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_pcm_lock.c"' \
		$< test_cluster_space_bufpage_product.o test_cluster_page_wal_product.o test_cluster_page_data_stable.o \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(CLUSTER_VERSION_O) \
		test_cluster_pcm_lock_clock_product.o $(CLUSTER_RESOURCE_X_IDENTITY_O) \
		$(CLUSTER_RESOURCE_X_NODE_WIRE_O) $(CLUSTER_PCM_OWN_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) -o $@
test_cluster_native_resident_fixture.inc: test_cluster_native_resident_request.c Makefile
	awk '/^UT_TEST\(/ { stop=1 } !stop { print }' $< > $@.tmp
	mv $@.tmp $@
test_cluster_native_resident_fill.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^\/\* Original resident input-IO handoff/ { emit=1; found++ } \
	     /^\/\* End original resident input-IO handoff/ { emit=0; stop=1 } \
	     emit { print } END { if (found != 1 || !stop) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
clean distclean maintainer-clean: clean-native-resident-fill
.PHONY: clean-native-resident-fill
clean-native-resident-fill:
	rm -f test_cluster_native_resident_fill test_cluster_native_resident_fixture.inc \
		test_cluster_native_resident_fixture.inc.tmp test_cluster_native_resident_fill.inc \
		test_cluster_native_resident_fill.inc.tmp

all: test_cluster_native_resident_request
test_cluster_native_resident_request: test_cluster_native_resident_request.c test_cluster_native_first_fill \
		test_cluster_native_first_fill_fixture.inc test_cluster_native_resident_wait_cancel.inc
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-DGCS_BLOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_gcs_block.c"' \
		-DPCM_LOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_pcm_lock.c"' \
		$< test_cluster_space_bufpage_product.o test_cluster_page_wal_product.o test_cluster_page_data_stable.o \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(CLUSTER_VERSION_O) \
		test_cluster_pcm_lock_clock_product.o $(CLUSTER_RESOURCE_X_IDENTITY_O) \
		$(CLUSTER_RESOURCE_X_NODE_WIRE_O) $(CLUSTER_PCM_OWN_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) -o $@
test_cluster_native_first_fill_fixture.inc: test_cluster_native_first_fill.c Makefile
	awk '/^UT_TEST\(/ { stop=1 } !stop { print }' $< > $@.tmp
	mv $@.tmp $@
test_cluster_native_resident_wait_cancel.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^\/\* Original resident read cancellation/ { emit=1; found++ } \
	     /^\/\* End original resident read cancellation/ { emit=0; stop=1 } \
	     emit { print } END { if (found != 1 || !stop) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
clean distclean maintainer-clean: clean-native-resident-request
.PHONY: clean-native-resident-request
clean-native-resident-request:
	rm -f test_cluster_native_resident_request test_cluster_native_first_fill_fixture.inc \
		test_cluster_native_first_fill_fixture.inc.tmp test_cluster_native_resident_wait_cancel.inc \
		test_cluster_native_resident_wait_cancel.inc.tmp

# Resident X shares the original disk/image native completion owners.
TESTS += test_cluster_native_resident_x
all: test_cluster_native_resident_x
test_cluster_writer_report_failure.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c
	awk '/^cluster_bufmgr_writer_failure_at\(/ { print "static void"; emit=1; n++ } \
	     emit { print } emit && /^}/ { emit=0 } END { if (n != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_cleanout_lock.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c
	awk '/^static uint64 cleaner_(deferred|final_refused)_count;/ {print; counters++} \
	     /^ClusterLockBufferForCleanout\(/ {print "bool"; emit=1; found++} \
	     emit {print} emit && /^}/ {emit=0} END {if (found!=1 || counters!=2 || emit) exit 1}' $< > $@.tmp
	mv $@.tmp $@

test_cluster_native_resident_x: test_cluster_cleanout_lock.inc
test_cluster_native_resident_x test_cluster_native_resident_x_fixture.inc: test_cluster_writer_report_failure.inc
test_cluster_native_resident_x: test_cluster_native_resident_x.c test_cluster_native_cancel_gate.inc test_cluster_native_resident_fill \
		test_cluster_native_resident_fill_fixture.inc test_cluster_native_x_writer_gcs.inc \
		test_cluster_native_x_writer_ledger.inc test_cluster_native_resident_x_driver.inc
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-DGCS_BLOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_gcs_block.c"' \
		-DPCM_LOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_pcm_lock.c"' \
		$< test_cluster_space_bufpage_product.o test_cluster_page_wal_product.o test_cluster_page_data_stable.o \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(CLUSTER_VERSION_O) \
		test_cluster_pcm_lock_clock_product.o $(CLUSTER_RESOURCE_X_IDENTITY_O) \
		$(CLUSTER_RESOURCE_X_NODE_WIRE_O) $(CLUSTER_PCM_OWN_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) -o $@
test_cluster_native_resident_x_driver.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^cluster_bufmgr_pcm_current_image_locked\(/ { print "static inline bool"; emit=1; shape++ } \
	     /^cluster_bufmgr_pcm_own_wake_waiters\(/ { print "void"; emit=1; wake++ } \
	     /^cluster_bufmgr_pcm_own_(begin_x_reservation|begin_s_revoke|abort_s_revoke|handoff_revoke_to_x_reservation|handoff_s_revoke_to_x_reservation)\(/ { print "ClusterPcmOwnResult"; emit=1; native++ } \
	     /^cluster_bufmgr_pcm_begin_s_x_reservation\(/ { print "static ClusterPcmOwnResult"; emit=1; convert++ } \
	     /^cluster_bufmgr_native_gate_changed\(/ { print "static bool"; emit=1; gate++ } \
	     /^cluster_bufmgr_pcm_wait_native_change\(/ { print "ResourceXApplyResult"; emit=1; wait++ } \
	     /^cluster_bufmgr_resident_x_remaining\(/ { print "static uint64"; emit=1; remaining++ } \
	     /^cluster_bufmgr_wait_native_slot\(/ { print "#ifndef PGRAC_UNIT_NATIVE_SLOT_WAIT_DEFINED"; print "#define PGRAC_UNIT_NATIVE_SLOT_WAIT_DEFINED"; print "static ResourceXApplyResult"; emit=1; nativewait++; waitbody=1 } \
	     /^cluster_bufmgr_pcm_acquire_resident_x\(/ { print "static ResourceXApplyResult"; emit=1; driver++ } \
	     emit { print } /^}/ { if (waitbody) { print "#endif"; waitbody=0 } emit=0 } \
	     END { if (wake != 1 || shape != 1 || native != 5 || convert != 1 || driver != 1 || gate != 1 || wait != 1 || nativewait != 1 || remaining != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
clean distclean maintainer-clean: clean-native-resident-x
.PHONY: clean-native-resident-x
clean-native-resident-x:
	rm -f test_cluster_native_resident_x test_cluster_native_resident_x_driver.inc \
		test_cluster_native_resident_x_driver.inc.tmp

# Full X requester intent and original waiting-phase cancellation.
TESTS += test_cluster_native_x_request
all: test_cluster_native_x_request
test_cluster_native_x_request: test_cluster_native_x_request.c test_cluster_native_resident_request \
		test_cluster_native_x_request_fixture.inc $(top_srcdir)/src/include/cluster/cluster_gcs_block.h
	$(CC) $(CFLAGS) $(CPPFLAGS) $(X_REQUEST_TEST_CPPFLAGS) \
		-DGCS_BLOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_gcs_block.c"' \
		-DPCM_LOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_pcm_lock.c"' \
		$< test_cluster_space_bufpage_product.o test_cluster_page_wal_product.o test_cluster_page_data_stable.o \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(CLUSTER_VERSION_O) \
		test_cluster_pcm_lock_clock_product.o $(CLUSTER_RESOURCE_X_IDENTITY_O) \
		$(CLUSTER_RESOURCE_X_NODE_WIRE_O) $(CLUSTER_PCM_OWN_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) -o $@
test_cluster_native_x_request_fixture.inc: test_cluster_native_resident_request.c Makefile
	awk '/^UT_TEST\(/ { stop=1 } !stop { print }' $< > $@.tmp
	mv $@.tmp $@
clean distclean maintainer-clean: clean-native-x-request
.PHONY: clean-native-x-request
clean-native-x-request:
	rm -f test_cluster_native_x_request test_cluster_native_x_request_fixture.inc \
		test_cluster_native_x_request_fixture.inc.tmp

# Full-E X uses the original progress and native activation owners.
TESTS += test_cluster_native_x_phase
all: test_cluster_native_x_phase
test_cluster_native_x_phase: test_cluster_native_x_phase.c test_cluster_native_disk_read \
		test_cluster_native_acquire_execution_fixture.inc
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-DGCS_BLOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_gcs_block.c"' \
		-DPCM_LOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_pcm_lock.c"' \
		$< test_cluster_page_wal_product.o test_cluster_page_data_stable.o \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(CLUSTER_VERSION_O) \
		test_cluster_pcm_lock_clock_product.o $(CLUSTER_RESOURCE_X_IDENTITY_O) \
		$(CLUSTER_RESOURCE_X_NODE_WIRE_O) $(CLUSTER_PCM_OWN_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) -o $@
clean distclean maintainer-clean: clean-native-x-phase
.PHONY: clean-native-x-phase
clean-native-x-phase:
	rm -f test_cluster_native_x_phase

# Physical first-fill disk X, using the original IO and cleanup scopes.
TESTS += test_cluster_native_x_disk
all: test_cluster_native_x_disk
test_cluster_native_x_disk: test_cluster_native_x_disk.c test_cluster_native_disk_episode \
		test_cluster_native_disk_episode_fixture.inc
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-DGCS_BLOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_gcs_block.c"' \
		-DPCM_LOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_pcm_lock.c"' \
		$< test_cluster_space_bufpage_product.o test_cluster_page_wal_product.o test_cluster_page_data_stable.o \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(CLUSTER_VERSION_O) \
		test_cluster_pcm_lock_clock_product.o $(CLUSTER_RESOURCE_X_IDENTITY_O) \
		$(CLUSTER_RESOURCE_X_NODE_WIRE_O) $(CLUSTER_PCM_OWN_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) -o $@
clean distclean maintainer-clean: clean-native-x-disk
.PHONY: clean-native-x-disk
clean-native-x-disk:
	rm -f test_cluster_native_x_disk

# Installed full-E X through the ordinary target writer/use owner.
TESTS += test_cluster_native_x_writer
all: test_cluster_native_x_writer
test_cluster_native_x_disk_fixture.inc: test_cluster_native_x_disk.c Makefile
	awk '/^UT_TEST\(/ { exit } { print }' $< > $@.tmp
	mv $@.tmp $@
test_cluster_native_x_writer_gcs.inc: $(top_srcdir)/src/backend/cluster/cluster_gcs_block.c Makefile
	awk '/^typedef struct GcsWriterDiagnostic/ { diag=1 } diag { print } /^static GcsWriterDiagnostic gcs_resource_x_acquire_diagnostic;/ { diag=0 } \
	     /^gcs_block_cached_writer_refused\(/ { print "static ResourceXApplyResult"; emit=1 } \
	     /^gcs_block_resource_x_acquire_cached_x_ref_exact\(/ { print "static ResourceXApplyResult"; emit=1; cache++ } \
	     /^gcs_block_resource_x_target_acquire_internal\(/ { print "static ResourceXApplyResult"; emit=1; driver++ } \
	     /^cluster_gcs_resource_x_target_(acquire_until_exact|acquire_reobserve_exact|context_recheck_result_exact|context_observe_exact|itl_recycle_cancel_exact)\(/ { print "ResourceXApplyResult"; emit=1; public++ } \
	     /^cluster_gcs_resource_x_target_context_recheck_exact\(/ { print "bool"; emit=1; boolean++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (cache != 1 || driver != 1 || public != 5 || boolean != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
# Both native fixtures may be composed into one process.
test_cluster_native_own_snapshot.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk 'BEGIN { print "#ifndef TEST_CLUSTER_NATIVE_OWN_SNAPSHOT"; print "#define TEST_CLUSTER_NATIVE_OWN_SNAPSHOT" } \
	     /^cluster_bufmgr_pcm_own_snapshot\(/ { print "ClusterPcmOwnResult"; emit=1; n++ } \
	     emit { print } /^}/ { emit=0 } END { print "#endif"; if (n != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
test_cluster_native_x_writer_ledger.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile test_cluster_native_own_snapshot.inc
	awk 'BEGIN { print "#include \"test_cluster_native_own_snapshot.inc\"" } \
	     /^typedef (enum ClusterPcmXWriterLedgerPhase|struct ClusterPcmXWriterLedgerEntry)/ { emit=1; types++ } \
	     /^static ClusterPcmXWriterLedgerEntry cluster_bufmgr_pcm_x_writer_ledger\[/ { print; array++ } \
	     /^cluster_bufmgr_pcm_x_writer_(find|free_entry|prepare_target)\(/ { print "static ClusterPcmXWriterLedgerEntry *"; emit=1; pointer++ } \
	     /^cluster_bufmgr_pcm_x_writer_(entry_exact|activate)\(/ { print "static bool"; emit=1; boolean++ } \
	     /^cluster_bufmgr_pcm_x_writer_(clear|object_sample|mark_releasing|release|exception_cleanup_all)\(/ { print "static void"; emit=1; action++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (types != 2 || array != 1 || pointer != 3 || boolean != 2 || action != 5) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
test_cluster_native_x_writer: test_cluster_native_x_writer.c test_cluster_native_x_disk \
		test_cluster_native_x_disk_fixture.inc test_cluster_native_x_writer_gcs.inc \
		test_cluster_native_x_writer_ledger.inc
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-DGCS_BLOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_gcs_block.c"' \
		-DPCM_LOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_pcm_lock.c"' \
		$< test_cluster_space_bufpage_product.o test_cluster_page_wal_product.o test_cluster_page_data_stable.o \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(CLUSTER_VERSION_O) \
		test_cluster_pcm_lock_clock_product.o $(CLUSTER_RESOURCE_X_IDENTITY_O) \
		$(CLUSTER_RESOURCE_X_NODE_WIRE_O) $(CLUSTER_PCM_OWN_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) -o $@
clean distclean maintainer-clean: clean-native-x-writer
.PHONY: clean-native-x-writer
clean-native-x-writer:
	rm -f test_cluster_native_x_writer test_cluster_native_x_disk_fixture.inc \
		test_cluster_native_x_disk_fixture.inc.tmp test_cluster_native_x_writer_gcs.inc \
		test_cluster_native_x_writer_gcs.inc.tmp test_cluster_native_x_writer_ledger.inc \
		test_cluster_native_x_writer_ledger.inc.tmp test_cluster_native_own_snapshot.inc test_cluster_native_own_snapshot.inc.tmp

TESTS += test_cluster_native_disk_guard
all: test_cluster_native_disk_guard
test_cluster_native_disk_guard: test_cluster_native_disk_guard.c \
		test_cluster_native_unarmed_quiet_fixture.inc test_cluster_native_unarmed_quiet \
		test_cluster_native_disk_guard.inc
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-DGCS_BLOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_gcs_block.c"' \
		-DPCM_LOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_pcm_lock.c"' \
		$< test_cluster_space_bufpage_product.o test_cluster_page_wal_product.o test_cluster_page_data_stable.o \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(CLUSTER_VERSION_O) \
		test_cluster_pcm_lock_clock_product.o $(CLUSTER_RESOURCE_X_IDENTITY_O) \
		$(CLUSTER_RESOURCE_X_NODE_WIRE_O) $(CLUSTER_PCM_OWN_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) -o $@
test_cluster_native_unarmed_quiet_fixture.inc: test_cluster_native_unarmed_quiet.c Makefile
	awk '/^UT_TEST\(/ { stop=1 } !stop { print; lines++ } \
	     END { if (!stop || lines < 100) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
test_cluster_native_disk_guard.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^\/\* Original pre-C disk error guard/ { emit=1; found++ } \
	     /^\/\* End original pre-C disk error guard/ { emit=0; stop=1 } \
	     emit { print } END { if (found != 1 || !stop) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
clean distclean maintainer-clean: clean-native-disk-guard
.PHONY: clean-native-disk-guard
clean-native-disk-guard:
	rm -f test_cluster_native_disk_guard test_cluster_native_unarmed_quiet_fixture.inc \
		test_cluster_native_unarmed_quiet_fixture.inc.tmp test_cluster_native_disk_guard.inc \
		test_cluster_native_disk_guard.inc.tmp

# Reuse the actual disk/IO/error boundary fixture, before its case methods.
test_cluster_native_disk_guard_fixture.inc: test_cluster_native_disk_guard.c Makefile
	awk '/^UT_TEST\(/ { stop=1 } !stop { print; lines++ } \
	     END { if (!stop || lines < 100) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

TESTS += test_cluster_native_disk_episode
all: test_cluster_native_disk_episode
test_cluster_native_disk_episode: test_cluster_native_disk_episode.c \
		test_cluster_native_disk_guard_fixture.inc test_cluster_native_disk_guard \
		test_cluster_native_disk_episode.inc
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-DGCS_BLOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_gcs_block.c"' \
		-DPCM_LOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_pcm_lock.c"' \
		$< test_cluster_space_bufpage_product.o test_cluster_page_wal_product.o test_cluster_page_data_stable.o \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(CLUSTER_VERSION_O) \
		test_cluster_pcm_lock_clock_product.o $(CLUSTER_RESOURCE_X_IDENTITY_O) \
		$(CLUSTER_RESOURCE_X_NODE_WIRE_O) $(CLUSTER_PCM_OWN_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) -o $@
test_cluster_native_disk_episode.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^\/\* Original disk episode lifecycle/ { emit=1; found++ } \
	     /^\/\* End original disk episode lifecycle/ { emit=0; stop=1 } \
	     emit { print } END { if (found != 1 || !stop) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
clean distclean maintainer-clean: clean-native-disk-episode
.PHONY: clean-native-disk-episode
clean-native-disk-episode:
	rm -f test_cluster_native_disk_episode test_cluster_native_disk_guard_fixture.inc \
		test_cluster_native_disk_guard_fixture.inc.tmp test_cluster_native_disk_episode.inc \
		test_cluster_native_disk_episode.inc.tmp

# Full current-source receipts use the original requester send/ACK owners.
TESTS += test_cluster_source_read_receipts
all: test_cluster_source_read_receipts
test_cluster_source_read_receipts: test_cluster_source_read_receipts.c \
		test_cluster_native_read_settle_fixture.inc test_cluster_native_read_settle
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-DGCS_BLOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_gcs_block.c"' \
		-DPCM_LOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_pcm_lock.c"' \
		$< test_cluster_space_bufpage_product.o test_cluster_page_wal_product.o test_cluster_page_data_stable.o \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(CLUSTER_VERSION_O) \
		test_cluster_pcm_lock_clock_product.o $(CLUSTER_RESOURCE_X_IDENTITY_O) \
		$(CLUSTER_RESOURCE_X_NODE_WIRE_O) $(CLUSTER_PCM_OWN_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) -o $@
clean distclean maintainer-clean: clean-source-read-receipts
.PHONY: clean-source-read-receipts
clean-source-read-receipts:
	rm -f test_cluster_source_read_receipts

# Import the original native IO and error scope before its case methods.
test_cluster_native_disk_episode_fixture.inc: test_cluster_native_disk_episode.c Makefile
	awk '/^UT_TEST\(/ { stop=1 } !stop { print; lines++ } \
	     END { if (!stop || lines < 150) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

TESTS += test_cluster_native_image_episode
all: test_cluster_native_image_episode
test_cluster_native_image_episode: test_cluster_native_image_episode.c \
		test_cluster_native_disk_episode_fixture.inc test_cluster_native_disk_episode \
		test_cluster_native_image_episode.inc
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-DGCS_BLOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_gcs_block.c"' \
		-DPCM_LOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_pcm_lock.c"' \
		$< test_cluster_space_bufpage_product.o test_cluster_page_wal_product.o test_cluster_page_data_stable.o \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(CLUSTER_VERSION_O) \
		test_cluster_pcm_lock_clock_product.o $(CLUSTER_RESOURCE_X_IDENTITY_O) \
		$(CLUSTER_RESOURCE_X_NODE_WIRE_O) $(CLUSTER_PCM_OWN_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) -o $@
test_cluster_native_image_episode.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^\/\* Original first-fill current-image lifecycle/ { emit=1; found++ } \
	     /^\/\* End original first-fill current-image lifecycle/ { emit=0; stop=1 } \
	     emit { print } END { if (found != 1 || !stop) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
clean distclean maintainer-clean: clean-native-image-episode
.PHONY: clean-native-image-episode
clean-native-image-episode:
	rm -f test_cluster_native_image_episode test_cluster_native_disk_episode_fixture.inc \
		test_cluster_native_disk_episode_fixture.inc.tmp test_cluster_native_image_episode.inc \
		test_cluster_native_image_episode.inc.tmp

TESTS += test_cluster_resource_x_pi_handoff
all: test_cluster_resource_x_pi_handoff
test_cluster_resource_x_pi_handoff: test_cluster_resource_x_pi_fixture.inc \
		test_cluster_resource_x_clean_fixture.inc test_cluster_resource_x_source_done_fixture.inc \
		test_cluster_resource_x_source_ack_fixture.inc test_cluster_resource_x_master_done_ingress.inc \
		test_cluster_resource_x_master_ack_fixture.inc test_cluster_resource_x_acquire_fixture.inc \
		test_cluster_resource_x_acquire_candidate.inc test_cluster_resource_x_decision_owner_layout.inc \
		cluster_unit_port_stubs.o cluster_catalog_trace_test.o
clean distclean maintainer-clean: clean-resource-x-pi-handoff
.PHONY: clean-resource-x-pi-handoff
clean-resource-x-pi-handoff:
	rm -f test_cluster_resource_x_pi_handoff

test_cluster_resource_x_settlement_dispatch.inc: $(top_srcdir)/src/backend/cluster/cluster_gcs_block.c Makefile
	awk '/^\/\* BEGIN holder source diagnostics \*\//,/^\/\* END holder source diagnostics \*\// { print; next } \
	     /^\/\* BEGIN resource-x data retain helpers \*\//,/^\/\* END resource-x data retain helpers \*\// { print; next } \
	     /^gcs_block_resource_x_fail_closed_current\(/ { print "static void"; emit=1; fence++ } \
	     /^gcs_block_try_resource_x_frame\(/ { print "static bool"; emit=1; dispatch++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (fence != 1 || dispatch != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

TESTS += test_cluster_resource_x_write_settlement
all: test_cluster_resource_x_write_settlement
test_cluster_resource_x_write_settlement: test_cluster_resource_x_settlement_dispatch.inc test_cluster_resource_x_pi_fixture.inc \
		test_cluster_resource_x_consumed_ring.inc test_cluster_resource_x_consumed_lms.inc \
		test_cluster_resource_x_clean_fixture.inc test_cluster_resource_x_source_done_fixture.inc \
		test_cluster_resource_x_source_ack_fixture.inc test_cluster_resource_x_master_done_ingress.inc \
		test_cluster_resource_x_master_ack_fixture.inc test_cluster_resource_x_acquire_fixture.inc \
		test_cluster_resource_x_acquire_candidate.inc test_cluster_resource_x_decision_owner_layout.inc \
		cluster_unit_port_stubs.o cluster_catalog_trace_test.o
clean distclean maintainer-clean: clean-resource-x-write-settlement
.PHONY: clean-resource-x-write-settlement
clean-resource-x-write-settlement:
	rm -f test_cluster_resource_x_write_settlement test_cluster_resource_x_settlement_dispatch.inc test_cluster_resource_x_settlement_dispatch.inc.tmp

TESTS += test_cluster_resource_x_pi_replace test_cluster_resource_x_source_prepare
all: test_cluster_resource_x_pi_replace test_cluster_resource_x_source_prepare
test_cluster_resource_x_source_prepare: test_cluster_source_coverage_replace.inc
test_cluster_resource_x_pi_replace test_cluster_resource_x_source_prepare: test_cluster_pi_replace_pcm.o test_cluster_resource_x_pi_fixture.inc \
		test_cluster_resource_x_clean_fixture.inc test_cluster_resource_x_source_done_fixture.inc \
		test_cluster_resource_x_source_ack_fixture.inc test_cluster_resource_x_master_done_ingress.inc \
		test_cluster_resource_x_master_ack_fixture.inc test_cluster_resource_x_acquire_fixture.inc \
		test_cluster_resource_x_acquire_candidate.inc test_cluster_resource_x_decision_owner_layout.inc \
		cluster_unit_port_stubs.o cluster_catalog_trace_test.o $(CLUSTER_PAGE_ONLINE_PLAN_O) \
		$(CLUSTER_UNIT_CRYPTOHASH_O) $(top_builddir)/src/common/libpgcommon_srv.a
# This component executes the actual immutable PAGE plan together with PCM.
# Hash bytes with the real frontend implementation: this standalone fixture
# supplies its own tracked allocator and has no backend ResourceOwner lifetime.
test_cluster_resource_x_pi_replace test_cluster_resource_x_source_prepare: RESOURCE_X_PCM_TEST_COMMON_LIB = $(CLUSTER_UNIT_CRYPTOHASH_O) $(top_builddir)/src/common/libpgcommon_srv.a
test_cluster_resource_x_pi_replace test_cluster_resource_x_source_prepare: CLUSTER_VERSION_O += $(CLUSTER_PAGE_ONLINE_PLAN_O)
test_cluster_resource_x_pi_replace test_cluster_resource_x_source_prepare: RESOURCE_X_PCM_TEST_O = test_cluster_pi_replace_pcm.o $(CLUSTER_PCM_OWN_O)
test_cluster_pi_replace_pcm.o: $(top_srcdir)/src/backend/cluster/cluster_pcm_lock.c Makefile \
		$(top_srcdir)/src/include/cluster/cluster_page_image_compare.h \
		$(top_srcdir)/src/include/cluster/cluster_pcm_lock.h \
		$(top_srcdir)/src/include/cluster/cluster_resource_x_node_wire.h \
		$(top_srcdir)/src/include/cluster/cluster_page_online_plan.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -ffunction-sections -fdata-sections \
		-Dclock_gettime=cluster_test_pcm_clock_gettime \
		-Dcluster_page_wal_ref_retain_v1=replace_ref_retain \
		-Dcluster_page_wal_ref_release_v1=replace_ref_release -c $< -o $@
clean distclean maintainer-clean: clean-resource-x-pi-replace
.PHONY: clean-resource-x-pi-replace
clean-resource-x-pi-replace:
	rm -f test_cluster_resource_x_pi_replace test_cluster_resource_x_source_prepare test_cluster_pi_replace_pcm.o

# Join actual holder BufferDesc operations to the conditional PCM pair.
TESTS += test_cluster_native_holder
all: test_cluster_native_holder
test_cluster_native_holder: test_cluster_native_holder.c test_cluster_native_first_fill \
		test_cluster_native_first_fill_fixture.inc test_cluster_resource_x_acquire_fixture.inc \
		test_cluster_resource_x_master_ack_fixture.inc test_cluster_resource_x_acquire_candidate.inc \
		test_cluster_native_holder_bufmgr.inc test_cluster_native_holder_gcs.inc test_cluster_native_holder_itl.inc \
		test_cluster_native_holder_unlock.inc
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-DGCS_BLOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_gcs_block.c"' \
		-DPCM_LOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_pcm_lock.c"' \
		$< test_cluster_space_bufpage_product.o test_cluster_page_wal_product.o test_cluster_page_data_stable.o \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(CLUSTER_VERSION_O) \
		test_cluster_pcm_lock_clock_product.o $(CLUSTER_RESOURCE_X_IDENTITY_O) \
		$(CLUSTER_RESOURCE_X_NODE_WIRE_O) $(CLUSTER_PCM_OWN_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) -o $@
test_cluster_native_holder_bufmgr.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile test_cluster_native_own_snapshot.inc
	awk 'BEGIN { print "#include \"test_cluster_native_own_snapshot.inc\"" } \
	     /^cluster_bufmgr_pcm_current_image_locked\(/ { print "static inline bool"; emit=1; shape++ } \
	     /^typedef enum ClusterPcmOwnSSourceHardFailureReason/ { emit=1; types++ } \
	     /^} ClusterPcmOwnSSourceHardFailureReason;/ { print; emit=0; next } \
	     /^cluster_bufmgr_pcm_own_(snapshot_by_tag|begin_s_revoke|abort_s_revoke|begin_x_revoke|abort_x_revoke|prepare_x_source_image|finish_x_source|prepare_s_source_image|finish_s_source|finish_revoke_retain|finish_s_holder_revoke|release_pi_carrier_exact|release_retained_fence_preserve_pi)\(/ { print "ClusterPcmOwnResult"; emit=1; pub++ } \
	     /^cluster_bufmgr_pcm_own_(finish_x_to_s_downgrade|capture_x_source_locked|prepare_x_source_image_internal|prepare_s_source_image_internal|copy_source_image_exact|finish_revoke_drop_unpinned|finish_revoke_retain_internal)\(/ { print "static ClusterPcmOwnResult"; emit=1; priv++ } \
	     /^cluster_bufmgr_(downgrade_record_pi|revoke_wal_retained_locked|gcs_copy_defer_data)\(/ { print "static bool"; emit=1; pi++ } \
	     /^cluster_bufmgr_pcm_own_s_conversion_exact\(/ { print "static bool"; emit=1 } \
	     /^cluster_bufmgr_pcm_own_(prepare_preempted_s_source_image|finish_preempted_s_source|restore_s_conversion)\(/ { print "ClusterPcmOwnResult"; emit=1 } \
	     /^cluster_bufmgr_pcm_own_pi_release_matches\(/ { print "static bool"; emit=1 } \
	     /^cluster_bufmgr_pcm_own_release_pi_carrier_rearm_exact\(/ { print "ClusterPcmOwnResult"; emit=1 } \
	     /^cluster_bufmgr_pcm_own_(lend_control_s_revoke|finish_remote_s_rearm_exact|finish_remote_s_block_to_n|n_assertion_candidate_exact|s_holder_candidate_exact)\(/ { print "ClusterPcmOwnResult"; emit=1 } \
	     /^cluster_bufmgr_pcm_control_s_receipt_resident\(/ { print "bool"; emit=1 } \
	     emit { print } /^}/ { emit=0 } END { if (shape != 1 || types != 1 || pi != 3 || pub != 13 || priv != 7) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
test_cluster_native_control_s.inc: $(top_srcdir)/src/backend/cluster/cluster_gcs_block.c Makefile
	awk '/^typedef (enum ResourceXSourceSettlementStage|struct ResourceXFirstFailureEvidence)/ { emit=1; n++ } \
	     /^gcs_block_resource_x_control_s_(prepare|abort)\(/ { print "static ClusterPcmOwnResult"; emit=1; n++ } \
	     /^gcs_block_resource_x_remote_s_own_result\(/ { print "static ResourceXApplyResult"; emit=1; n++ } \
	     /^gcs_block_resource_x_pre_mutation_domain\(/ { print "static ResourceXFailureDomain"; emit=1; n++ } \
	     /^gcs_block_pcm_x_resource_x_remote_s_holder_block_to_n\(/ { print "static ResourceXApplyResult"; emit=1; n++ } \
	     /^gcs_block_pcm_x_resource_x_dependency_crc\(/ { print "static uint32"; emit=1; n++ } \
	     /^gcs_block_pcm_x_resource_x_build_source_frames\(/ { print "static bool"; emit=1; n++ } \
	     /^gcs_block_resource_x_control_s_release\(/ { print "static ClusterPcmOwnResult"; emit=1; n++ } \
	     emit { print } /^}/ { emit=0 } END { if (n != 10 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
test_cluster_native_holder: test_cluster_native_control_s.inc
test_cluster_native_holder_gcs.inc: $(top_srcdir)/src/backend/cluster/cluster_gcs_block.c Makefile
	awk '/^\/\* BEGIN holder source diagnostics \*\//,/^\/\* END holder source diagnostics \*\// { print; next } \
	     /^gcs_block_resource_x_acquire_s_(read_finish_owned|native_handoff_owned|source_finish_owned)\(/ { print "static ResourceXApplyResult"; emit=1; n++ } \
	     /^gcs_block_resource_x_acquire_s_source_capture_(owned|with_plan)\(/ { print "static ResourceXApplyResult"; emit=1; n++ } \
	     emit { print } /^}/ { emit=0 } END { if (n != 5) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
clean distclean maintainer-clean: clean-native-holder
.PHONY: clean-native-holder
clean-native-holder:
	rm -f test_cluster_native_control_s.inc test_cluster_native_control_s.inc.tmp
	rm -f test_cluster_native_holder test_cluster_native_holder_itl.inc \
		test_cluster_native_holder_itl.inc.tmp test_cluster_native_holder_bufmgr.inc \
		test_cluster_native_holder_bufmgr.inc.tmp test_cluster_native_holder_gcs.inc \
		test_cluster_native_holder_gcs.inc.tmp test_cluster_native_holder_unlock.inc \
		test_cluster_native_holder_unlock.inc.tmp

test_cluster_native_holder_unlock.inc: $(top_srcdir)/src/backend/storage/lmgr/lwlock.c Makefile
	awk '/^LWLockRelease(WithoutSourceProgress)?\(/ { print "static void"; emit=1; n++ } \
	     emit { print } /^}/ && emit { emit=0 } END { if (n != 2 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_native_holder_itl.inc: $(top_srcdir)/src/backend/cluster/cluster_itl.c Makefile
	awk '/^cluster_itl_page_has_active_slot\(/ { print "bool"; emit=1; n++ } \
	     emit { print } emit && /^}/ { emit=0; exit } END { if (n != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

TESTS += test_cluster_native_holder_writeback
all: test_cluster_native_holder_writeback
test_cluster_native_holder_writeback: test_cluster_native_holder_writeback.c test_cluster_native_holder \
		test_cluster_native_holder_writeback_fixture.inc test_cluster_native_holder_flush_guard.inc \
		test_cluster_pcm_flush_owner.inc test_cluster_native_holder_content_release.inc $(CLUSTER_SCN_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-DGCS_BLOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_gcs_block.c"' \
		-DPCM_LOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_pcm_lock.c"' \
		$< test_cluster_space_bufpage_product.o test_cluster_page_wal_product.o test_cluster_page_data_stable.o \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(CLUSTER_VERSION_O) \
		test_cluster_pcm_lock_clock_product.o $(CLUSTER_RESOURCE_X_IDENTITY_O) \
		$(CLUSTER_RESOURCE_X_NODE_WIRE_O) $(CLUSTER_PCM_OWN_O) \
		$(CLUSTER_SCN_O) $(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) -o $@
clean distclean maintainer-clean: clean-native-holder-writeback
.PHONY: clean-native-holder-writeback
clean-native-holder-writeback:
	rm -f test_cluster_native_holder_writeback test_cluster_native_holder_flush_guard.inc \
		test_cluster_native_holder_flush_guard.inc.tmp test_cluster_native_holder_content_release.inc \
		test_cluster_native_holder_content_release.inc.tmp

test_cluster_native_holder_flush_guard.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^cluster_bufmgr_pcm_x_retained_image_locked\(/ { print "static inline bool"; emit=1; n++ } \
	     emit { print } emit && /^}/ { emit=0 } END { if (n != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_native_holder_content_release.inc: $(top_srcdir)/src/backend/storage/lmgr/lwlock.c Makefile
	awk '/^\tif \(lock->tranche == LWTRANCHE_BUFFER_CONTENT && source_progress\)/ { print; getline; print; n++ } \
	     END { if (n != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

# Actual requester/master frame and native completion composition.
TESTS += test_cluster_native_master
all: test_cluster_native_master
test_cluster_native_master: test_cluster_native_master.c test_cluster_native_first_fill \
		test_cluster_native_first_fill_fixture.inc test_cluster_resource_x_acquire_fixture.inc \
		test_cluster_resource_x_master_ack_fixture.inc test_cluster_resource_x_acquire_candidate.inc \
		test_cluster_resource_x_master_done_ingress.inc
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-DGCS_BLOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_gcs_block.c"' \
		-DPCM_LOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_pcm_lock.c"' \
		$< test_cluster_space_bufpage_product.o test_cluster_page_wal_product.o test_cluster_page_data_stable.o \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(CLUSTER_VERSION_O) \
		test_cluster_pcm_lock_clock_product.o $(CLUSTER_RESOURCE_X_IDENTITY_O) \
		$(CLUSTER_RESOURCE_X_NODE_WIRE_O) $(CLUSTER_PCM_OWN_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) -o $@
clean distclean maintainer-clean: clean-native-master
.PHONY: clean-native-master
clean-native-master:
	rm -f test_cluster_native_master

# Real current-source production through requester and master retirement.
TESTS += test_cluster_native_current
all: test_cluster_native_current
test_cluster_native_current: test_cluster_native_current.c test_cluster_native_holder test_cluster_native_master \
		test_cluster_native_first_fill_fixture.inc test_cluster_resource_x_acquire_fixture.inc \
		test_cluster_resource_x_master_ack_fixture.inc test_cluster_resource_x_acquire_candidate.inc \
		test_cluster_resource_x_master_done_ingress.inc test_cluster_native_master_fixture.inc
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-DGCS_BLOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_gcs_block.c"' \
		-DPCM_LOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_pcm_lock.c"' \
		$< test_cluster_space_bufpage_product.o test_cluster_page_wal_product.o test_cluster_page_data_stable.o \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(CLUSTER_VERSION_O) \
		test_cluster_pcm_lock_clock_product.o $(CLUSTER_RESOURCE_X_IDENTITY_O) \
		$(CLUSTER_RESOURCE_X_NODE_WIRE_O) $(CLUSTER_PCM_OWN_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) -o $@
test_cluster_native_master_fixture.inc: test_cluster_native_master.c Makefile
	awk '/^UT_TEST\(/ { stop=1 } !stop { print }' $< > $@.tmp
	mv $@.tmp $@
clean distclean maintainer-clean: clean-native-current
.PHONY: clean-native-current
clean-native-current:
	rm -f test_cluster_native_current test_cluster_native_master_fixture.inc \
		test_cluster_native_master_fixture.inc.tmp

# Independent R/M/H current acquisition with original frame ownership.
TESTS += test_cluster_native_three_role
all: test_cluster_native_three_role
test_cluster_native_three_role: test_cluster_native_three_role.c test_cluster_native_current test_cluster_native_holder test_cluster_native_master \
		test_cluster_native_first_fill_fixture.inc test_cluster_resource_x_acquire_fixture.inc \
		test_cluster_resource_x_master_ack_fixture.inc test_cluster_resource_x_acquire_candidate.inc \
		test_cluster_resource_x_master_done_ingress.inc test_cluster_native_master_fixture.inc test_cluster_native_current_fixture.inc
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-DGCS_BLOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_gcs_block.c"' \
		-DPCM_LOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_pcm_lock.c"' \
		$< test_cluster_space_bufpage_product.o test_cluster_page_wal_product.o test_cluster_page_data_stable.o \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(CLUSTER_VERSION_O) \
		test_cluster_pcm_lock_clock_product.o $(CLUSTER_RESOURCE_X_IDENTITY_O) \
		$(CLUSTER_RESOURCE_X_NODE_WIRE_O) $(CLUSTER_PCM_OWN_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) -o $@
test_cluster_native_current_fixture.inc: test_cluster_native_current.c Makefile
	awk '/^UT_TEST\(/ { stop=1 } !stop { print }' $< > $@.tmp
	mv $@.tmp $@
clean distclean maintainer-clean: clean-native-three-role
.PHONY: clean-native-three-role
clean-native-three-role:
	rm -f test_cluster_native_three_role test_cluster_native_current_fixture.inc \
		test_cluster_native_current_fixture.inc.tmp

# Real two-holder X completion and per-holder exact retirement.
TESTS += test_cluster_native_multi_holder
all: test_cluster_native_multi_holder
test_cluster_native_multi_holder: test_cluster_native_multi_holder.c test_cluster_native_resident_x test_cluster_native_three_role test_cluster_native_current test_cluster_native_holder test_cluster_native_master \
		test_cluster_native_first_fill_fixture.inc test_cluster_resource_x_acquire_fixture.inc \
		test_cluster_resource_x_master_ack_fixture.inc test_cluster_resource_x_acquire_candidate.inc \
		test_cluster_resource_x_master_done_ingress.inc test_cluster_native_master_fixture.inc test_cluster_native_current_fixture.inc test_cluster_native_resident_x_fixture.inc
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-DGCS_BLOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_gcs_block.c"' \
		-DPCM_LOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_pcm_lock.c"' \
		$< test_cluster_space_bufpage_product.o test_cluster_page_wal_product.o test_cluster_page_data_stable.o \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(CLUSTER_VERSION_O) \
		test_cluster_pcm_lock_clock_product.o $(CLUSTER_RESOURCE_X_IDENTITY_O) \
		$(CLUSTER_RESOURCE_X_NODE_WIRE_O) $(CLUSTER_PCM_OWN_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) -o $@
test_cluster_native_resident_x_fixture.inc: test_cluster_native_resident_x.c Makefile
	awk '/^UT_TEST\(/ { stop=1 } !stop { print }' $< > $@.tmp
	mv $@.tmp $@
clean distclean maintainer-clean: clean-cleanout-lock
.PHONY: clean-cleanout-lock
clean-cleanout-lock:
	rm -f test_cluster_cleanout_lock.inc test_cluster_cleanout_lock.inc.tmp

clean distclean maintainer-clean: clean-native-multi-holder
.PHONY: clean-native-multi-holder
clean-native-multi-holder:
	rm -f test_cluster_native_multi_holder test_cluster_native_resident_x_fixture.inc \
		test_cluster_native_resident_x_fixture.inc.tmp

# Independent current-X writer, actual writeback and later S/X acquisition.
TESTS += test_cluster_native_remote_x
all: test_cluster_native_remote_x
test_cluster_native_remote_x: test_cluster_native_remote_x.c test_cluster_native_multi_holder \
		test_cluster_native_holder_writeback test_cluster_native_three_role_fixture.inc test_cluster_native_cancel_gate.inc
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-DGCS_BLOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_gcs_block.c"' \
		-DPCM_LOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_pcm_lock.c"' \
		$< test_cluster_space_bufpage_product.o test_cluster_page_wal_product.o test_cluster_page_data_stable.o \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(CLUSTER_VERSION_O) \
		test_cluster_pcm_lock_clock_product.o $(CLUSTER_RESOURCE_X_IDENTITY_O) \
		$(CLUSTER_RESOURCE_X_NODE_WIRE_O) $(CLUSTER_PCM_OWN_O) $(CLUSTER_SCN_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) -o $@
# Use the real shared header prefix for the successor-formation injection.
test_cluster_native_cancel_gate.inc: $(top_srcdir)/src/backend/cluster/cluster_pcm_lock.c Makefile
	awk '/^typedef struct ClusterPcmShared {/{ print "typedef struct {"; emit=1; next } \
	     emit { print } emit && /resource_x_gate_formation;/ { print "} LegacyCancelGate;"; done=1; exit } \
	     END { if (!done) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
test_cluster_native_three_role_fixture.inc: test_cluster_native_three_role.c Makefile
	awk '/^UT_TEST\(/ { stop=1 } !stop { print; lines++ } \
		END { if (!stop || lines < 150) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
clean distclean maintainer-clean: clean-native-remote-x
.PHONY: clean-native-remote-x
clean-native-remote-x:
	rm -f test_cluster_native_remote_x test_cluster_native_cancel_gate.inc test_cluster_native_cancel_gate.inc.tmp \
		test_cluster_native_three_role_fixture.inc \
		test_cluster_native_three_role_fixture.inc.tmp

# Original failed-fill/native cleanup and an independently owned master.
TESTS += test_cluster_native_cancel_master
all: test_cluster_native_cancel_master
test_cluster_native_cancel_master: test_cluster_native_cancel_master.c test_cluster_native_current \
		test_cluster_native_master_fixture.inc
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-DGCS_BLOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_gcs_block.c"' \
		-DPCM_LOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_pcm_lock.c"' \
		$< test_cluster_space_bufpage_product.o test_cluster_page_wal_product.o test_cluster_page_data_stable.o \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(CLUSTER_VERSION_O) \
		test_cluster_pcm_lock_clock_product.o $(CLUSTER_RESOURCE_X_IDENTITY_O) \
		$(CLUSTER_RESOURCE_X_NODE_WIRE_O) $(CLUSTER_PCM_OWN_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) -o $@
clean distclean maintainer-clean: clean-native-cancel-master
.PHONY: clean-native-cancel-master
clean-native-cancel-master:
	rm -f test_cluster_native_cancel_master

# Ordinary resident cancellation with the original independent master.
TESTS += test_cluster_native_resident_read_cancel_master test_cluster_native_resident_write_cancel_master
all: test_cluster_native_resident_read_cancel_master test_cluster_native_resident_write_cancel_master
test_cluster_native_resident_read_cancel_master test_cluster_native_resident_write_cancel_master: test_cluster_native_resident_cancel_master.c test_cluster_native_cancel_master test_cluster_native_resident_lock test_cluster_native_resident_x \
		test_cluster_native_resident_lock_fixture.inc test_cluster_native_resident_x_fixture.inc test_cluster_native_master_fixture.inc
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		$(if $(filter test_cluster_native_resident_write_cancel_master,$@),-DRESIDENT_CANCEL_WRITE) \
		-DGCS_BLOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_gcs_block.c"' \
		-DPCM_LOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_pcm_lock.c"' \
		$< test_cluster_space_bufpage_product.o test_cluster_page_wal_product.o test_cluster_page_data_stable.o \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(CLUSTER_VERSION_O) \
		test_cluster_pcm_lock_clock_product.o $(CLUSTER_RESOURCE_X_IDENTITY_O) \
		$(CLUSTER_RESOURCE_X_NODE_WIRE_O) $(CLUSTER_PCM_OWN_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) -o $@
test_cluster_native_resident_lock_fixture.inc: test_cluster_native_resident_lock.c Makefile
	awk '/^UT_TEST\(/ { stop=1 } !stop { print }' $< > $@.tmp
	mv $@.tmp $@
clean distclean maintainer-clean: clean-native-resident-cancel-master
.PHONY: clean-native-resident-cancel-master
clean-native-resident-cancel-master:
	rm -f test_cluster_native_resident_read_cancel_master test_cluster_native_resident_write_cancel_master \
		test_cluster_native_resident_lock_fixture.inc test_cluster_native_resident_lock_fixture.inc.tmp

# Independent ordinary remote-image cancellation and source retirement.
TESTS += test_cluster_native_remote_read_cancel test_cluster_native_remote_write_cancel
all: test_cluster_native_remote_read_cancel test_cluster_native_remote_write_cancel
test_cluster_native_remote_read_cancel test_cluster_native_remote_write_cancel: test_cluster_native_remote_cancel.c \
		test_cluster_native_remote_x test_cluster_native_holder test_cluster_native_resident_lock test_cluster_native_resident_x \
		test_cluster_native_remote_x_fixture.inc \
		test_cluster_native_three_role_fixture.inc test_cluster_native_current_fixture.inc \
		test_cluster_native_resident_lock_fixture.inc test_cluster_native_resident_x_fixture.inc
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		$(if $(filter test_cluster_native_remote_write_cancel,$@),-DREMOTE_CANCEL_WRITE) \
		-DGCS_BLOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_gcs_block.c"' \
		-DPCM_LOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_pcm_lock.c"' \
		$< test_cluster_space_bufpage_product.o test_cluster_page_wal_product.o test_cluster_page_data_stable.o \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(CLUSTER_VERSION_O) \
		test_cluster_pcm_lock_clock_product.o $(CLUSTER_RESOURCE_X_IDENTITY_O) \
		$(CLUSTER_RESOURCE_X_NODE_WIRE_O) $(CLUSTER_PCM_OWN_O) \
		$(CLUSTER_SCN_O) $(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) -o $@
clean distclean maintainer-clean: clean-native-remote-cancel
.PHONY: clean-native-remote-cancel
clean-native-remote-cancel:
	rm -f test_cluster_native_remote_read_cancel test_cluster_native_remote_write_cancel

# Ordinary remote-image acquisition across the original R8 freeze.
TESTS += test_cluster_native_read_reconfig test_cluster_native_write_reconfig
all: test_cluster_native_read_reconfig test_cluster_native_write_reconfig
test_cluster_native_read_reconfig test_cluster_native_write_reconfig: test_cluster_native_reconfig.c \
		test_cluster_native_remote_x test_cluster_native_holder test_cluster_native_resident_lock test_cluster_native_resident_x \
		test_cluster_native_remote_x_fixture.inc \
		test_cluster_native_three_role_fixture.inc test_cluster_native_current_fixture.inc \
		test_cluster_native_resident_lock_fixture.inc test_cluster_native_resident_x_fixture.inc
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		$(if $(filter test_cluster_native_write_reconfig,$@),-DNATIVE_RECONFIG_WRITE) \
		-DGCS_BLOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_gcs_block.c"' \
		-DPCM_LOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_pcm_lock.c"' \
		$< test_cluster_space_bufpage_product.o test_cluster_page_wal_product.o test_cluster_page_data_stable.o \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(CLUSTER_VERSION_O) \
		test_cluster_pcm_lock_clock_product.o $(CLUSTER_RESOURCE_X_IDENTITY_O) \
		$(CLUSTER_RESOURCE_X_NODE_WIRE_O) $(CLUSTER_PCM_OWN_O) \
		$(CLUSTER_SCN_O) $(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) -o $@
clean distclean maintainer-clean: clean-native-reconfig
.PHONY: clean-native-reconfig
clean-native-reconfig:
	rm -f test_cluster_native_read_reconfig test_cluster_native_write_reconfig

# Real prior S, ordinary S-to-X ERROR cleanup and independent master.
TESTS += test_cluster_native_s_x_cancel_master
all: test_cluster_native_s_x_cancel_master
test_cluster_native_s_x_cancel_master: test_cluster_native_s_x_cancel_master.c \
		test_cluster_native_master test_cluster_native_resident_x \
		test_cluster_native_master_fixture.inc test_cluster_native_resident_x_fixture.inc \
		test_cluster_native_s_release.inc test_cluster_vm_writer_entries.inc $(CLUSTER_PCM_DIRECT_INIT_O)
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-DGCS_BLOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_gcs_block.c"' \
		-DPCM_LOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_pcm_lock.c"' \
		$< $(CLUSTER_PCM_DIRECT_INIT_O) test_cluster_space_bufpage_product.o test_cluster_page_wal_product.o test_cluster_page_data_stable.o \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(CLUSTER_VERSION_O) \
		test_cluster_pcm_lock_clock_product.o $(CLUSTER_RESOURCE_X_IDENTITY_O) \
		$(CLUSTER_RESOURCE_X_NODE_WIRE_O) $(CLUSTER_PCM_OWN_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) -o $@
clean distclean maintainer-clean: clean-native-s-x-cancel-master
.PHONY: clean-native-s-x-cancel-master
test_cluster_native_s_release.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^cluster_pcm_own_(bump_failure|bump_locked)\(/ { print "static inline ClusterPcmOwnResult"; emit=1; helpers++ } \
	     /^cluster_bufmgr_pcm_own_finish_s_release_to_n\(/ { print "ClusterPcmOwnResult"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } END { if (helpers != 2 || found != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
test_cluster_vm_writer_entries.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^typedef enum ClusterBufmgrPcmDirectInitArmResult/ { emit=1; n++ } \
	     /^cluster_bufmgr_pcm_direct_init_snapshot_locked\(/ { print "static void"; emit=1; n++ } \
	     /^cluster_bufmgr_pcm_arm_direct_init\(/ { print "static ClusterBufmgrPcmDirectInitArmResult"; emit=1; n++ } \
	     /^LockBuffer\(/ { print "void"; emit=1; n++ } \
	     /^ClusterLockBufferExclusiveAuxiliary(Alias)?Aware\(/ { print "bool"; emit=1; n++ } \
	     /^LockBufferForAuxiliaryPageInit\(/ { print "static Buffer"; emit=1; n++ } \
	     /^LockBufferForVisibilityMapPageInit\(/ { print "Buffer"; emit=1; n++ } \
	     emit { print } /^}/ { emit=0 } END { if (n != 8 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
clean-native-s-x-cancel-master:
	rm -f test_cluster_vm_writer_entries.inc test_cluster_vm_writer_entries.inc.tmp
	rm -f test_cluster_native_s_x_cancel_master test_cluster_native_s_release.inc test_cluster_native_s_release.inc.tmp

# Real prior S and independent master across ordinary acquisition domain loss.
TESTS += test_cluster_native_s_x_domain
all: test_cluster_native_s_x_domain
test_cluster_native_s_x_domain: test_cluster_native_s_x_domain.c \
		test_cluster_native_s_x_cancel_master test_cluster_native_master_fixture.inc \
		test_cluster_native_resident_x_fixture.inc
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-DGCS_BLOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_gcs_block.c"' \
		-DPCM_LOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_pcm_lock.c"' \
		$< test_cluster_space_bufpage_product.o test_cluster_page_wal_product.o test_cluster_page_data_stable.o \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(CLUSTER_VERSION_O) \
		test_cluster_pcm_lock_clock_product.o $(CLUSTER_RESOURCE_X_IDENTITY_O) \
		$(CLUSTER_RESOURCE_X_NODE_WIRE_O) $(CLUSTER_PCM_OWN_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) -o $@
clean distclean maintainer-clean: clean-native-s-x-domain
.PHONY: clean-native-s-x-domain
clean-native-s-x-domain:
	rm -f test_cluster_native_s_x_domain

# Actual invalidation followed by a new ordinary SHARE on the same descriptor.
TESTS += test_cluster_native_s_read_successor
all: test_cluster_native_s_read_successor
test_cluster_native_mapping_check.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c
	awk '/^cluster_bufmgr_pcm_resident_mapping_absent\(/ { print "bool"; emit=1; count++ } \
	     emit { print } /^}/ { emit=0 } END { if (count != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
test_cluster_native_s_read_successor: test_cluster_native_s_read_successor.c test_cluster_native_mapping_check.inc \
		test_cluster_native_remote_x test_cluster_native_resident_lock \
		test_cluster_native_remote_x_fixture.inc test_cluster_native_three_role_fixture.inc \
		test_cluster_native_resident_lock_fixture.inc
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-DGCS_BLOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_gcs_block.c"' \
		-DPCM_LOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_pcm_lock.c"' \
		$< test_cluster_space_bufpage_product.o test_cluster_page_wal_product.o test_cluster_page_data_stable.o \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(CLUSTER_VERSION_O) \
		test_cluster_pcm_lock_clock_product.o $(CLUSTER_RESOURCE_X_IDENTITY_O) \
		$(CLUSTER_RESOURCE_X_NODE_WIRE_O) $(CLUSTER_PCM_OWN_O) $(CLUSTER_SCN_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) -o $@
test_cluster_native_remote_x_fixture.inc: test_cluster_native_remote_x.c Makefile
	awk '/^UT_TEST\(/ { stop=1 } !stop { print; lines++ } \
		END { if (!stop || lines < 100) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
clean distclean maintainer-clean: clean-native-s-read-successor
.PHONY: clean-native-s-read-successor
clean-native-s-read-successor:
	rm -f test_cluster_native_mapping_check.inc test_cluster_native_mapping_check.inc.tmp \
		test_cluster_native_s_read_successor test_cluster_native_remote_x_fixture.inc \
		test_cluster_native_remote_x_fixture.inc.tmp

# Exact retirement of native reservations before any protocol producer.
TESTS += test_cluster_native_unissued_pi test_cluster_native_unissued_input
all: test_cluster_native_unissued_pi test_cluster_native_unissued_input
test_cluster_native_unissued_pi test_cluster_native_unissued_input: %: %.c \
		test_cluster_native_resident_lock test_cluster_native_resident_lock_fixture.inc \
		test_cluster_native_first_fill_native.inc
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-DGCS_BLOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_gcs_block.c"' \
		-DPCM_LOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_pcm_lock.c"' \
		$< test_cluster_space_bufpage_product.o test_cluster_page_wal_product.o test_cluster_page_data_stable.o \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(CLUSTER_VERSION_O) \
		test_cluster_pcm_lock_clock_product.o $(CLUSTER_RESOURCE_X_IDENTITY_O) \
		$(CLUSTER_RESOURCE_X_NODE_WIRE_O) $(CLUSTER_PCM_OWN_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) -o $@
test_cluster_native_unissued_input: test_cluster_native_hot_block_io.inc
clean distclean maintainer-clean: clean-native-unissued-pi
.PHONY: clean-native-unissued-pi
clean-native-unissued-pi:
	rm -f test_cluster_native_unissued_pi test_cluster_native_unissued_input

# Same-node requester/master through original native completion and cleanup.
TESTS += test_cluster_native_local_master test_cluster_writer_join test_cluster_successor_cells test_cluster_g5_preflight
all: test_cluster_native_local_master test_cluster_writer_join test_cluster_successor_cells test_cluster_g5_preflight
test_cluster_native_local_master test_cluster_writer_join test_cluster_successor_cells test_cluster_g5_preflight: %: %.c \
		test_cluster_native_master test_cluster_native_resident_x \
		test_cluster_native_master_fixture.inc test_cluster_native_resident_x_fixture.inc
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-DGCS_BLOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_gcs_block.c"' \
		-DPCM_LOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_pcm_lock.c"' \
		$< test_cluster_space_bufpage_product.o test_cluster_page_wal_product.o test_cluster_page_data_stable.o \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(CLUSTER_VERSION_O) \
		test_cluster_pcm_lock_clock_product.o $(CLUSTER_RESOURCE_X_IDENTITY_O) \
		$(CLUSTER_RESOURCE_X_NODE_WIRE_O) $(CLUSTER_PCM_OWN_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) -o $@
test_cluster_writer_join: test_cluster_native_local_master.c test_cluster_successor_driver.inc test_cluster_successor_observe.inc
test_cluster_g5_preflight: test_cluster_successor_driver.inc
test_cluster_g5_preflight test_cluster_successor_cells: test_cluster_native_local_master.c test_cluster_successor_observe.inc $(CLUSTER_UNIT_PORT_LIBS)
test_cluster_successor_cells: test_cluster_successor_join.h test_cluster_g5_join_delivery.h \
        test_cluster_successor_driver.inc test_cluster_native_clean_evict.inc \
        test_cluster_native_resident_lock_fixture.inc test_cluster_native_resident_lock_reserve.inc \
        test_cluster_native_resident_lock.inc test_cluster_native_resident_unlock.inc

test_cluster_successor_driver.inc: extract_successor_driver.py $(top_srcdir)/src/backend/cluster/cluster_gcs_block.c $(top_srcdir)/src/backend/storage/buffer/bufmgr.c
	python3 $^ > $@.tmp
	mv $@.tmp $@


# Exercise the same B-E-B decisions as the foreground acquisition loop.
test_cluster_successor_observe.inc: $(top_srcdir)/src/backend/cluster/cluster_gcs_block.c Makefile
	awk '/^gcs_block_resource_x_target_(install_snapshot_result|own_observation_result|install_capture_coherent|install_classify_coherent)\(/ { print "static ResourceXApplyResult"; emit=1; n++ } \
	     emit { print } emit && /^}/ { emit=0 } END { if (n != 4 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

clean distclean maintainer-clean: clean-native-local-master
.PHONY: clean-native-local-master
clean-native-local-master:
	rm -f test_cluster_native_local_master test_cluster_writer_join test_cluster_writer_report_failure.inc test_cluster_successor_cells test_cluster_successor_observe.inc test_cluster_successor_observe.inc.tmp test_cluster_successor_driver.inc test_cluster_successor_driver.inc.tmp

# R/M share their real PCM entry while independently owned S peers revoke.
TESTS += test_cluster_native_local_holders
all: test_cluster_native_local_holders
test_cluster_native_local_holders: test_cluster_native_local_holders.c test_cluster_native_clean_evict.inc \
		test_cluster_native_multi_holder test_cluster_native_local_master \
		test_cluster_native_multi_holder_fixture.inc test_cluster_native_local_master_read_fixture.inc
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-DGCS_BLOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_gcs_block.c"' \
		-DPCM_LOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_pcm_lock.c"' \
		$< test_cluster_space_bufpage_product.o test_cluster_page_wal_product.o test_cluster_page_data_stable.o \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(CLUSTER_VERSION_O) \
		test_cluster_pcm_lock_clock_product.o $(CLUSTER_RESOURCE_X_IDENTITY_O) \
		$(CLUSTER_RESOURCE_X_NODE_WIRE_O) $(CLUSTER_PCM_OWN_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) -o $@
test_cluster_native_multi_holder_fixture.inc: test_cluster_native_multi_holder.c Makefile
	awk '/^UT_TEST\(/ { stop=1 } !stop { print }' $< > $@.tmp
	mv $@.tmp $@
test_cluster_native_local_master_read_fixture.inc: test_cluster_native_local_master.c Makefile
	awk '/^static PublishFixture lm_master;/ { emit=1; start++ } \
	     /^static bool lm_writer\(/ { emit=0; stop++ } \
	     emit && /^static bool$$/ { \
	       if ((getline nxt) > 0) { \
	         if (nxt ~ /^lm_writer\(/) { emit=0; stop++; next } \
	         print; print nxt; next } } \
	     emit { print } END { if (start != 1 || stop != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
test_cluster_native_clean_evict.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^cluster_pcm_own_eviction_(begin|finish)_locked\(/ { print "static ClusterPcmOwnResult"; emit=1; found++ } \
	     emit { print } /^}/ { emit=0 } END { if (found != 2 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
clean distclean maintainer-clean: clean-native-local-holders
.PHONY: clean-native-local-holders
clean-native-local-holders:
	rm -f test_cluster_native_local_holders test_cluster_native_clean_evict.inc test_cluster_native_clean_evict.inc.tmp \
		test_cluster_native_multi_holder_fixture.inc \
		test_cluster_native_multi_holder_fixture.inc.tmp test_cluster_native_local_master_read_fixture.inc \
		test_cluster_native_local_master_read_fixture.inc.tmp

# Same-node requester/master obtains its actual current from a remote holder.
TESTS += test_cluster_native_local_source
all: test_cluster_native_local_source
test_cluster_native_local_source: test_cluster_native_local_source.c \
		test_cluster_native_remote_x test_cluster_native_local_master test_cluster_native_resident_lock_fixture.inc \
		test_cluster_native_remote_x_fixture.inc test_cluster_native_local_master_read_fixture.inc
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-DGCS_BLOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_gcs_block.c"' \
		-DPCM_LOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_pcm_lock.c"' \
		$< test_cluster_space_bufpage_product.o test_cluster_page_wal_product.o test_cluster_page_data_stable.o \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(CLUSTER_VERSION_O) \
		test_cluster_pcm_lock_clock_product.o $(CLUSTER_RESOURCE_X_IDENTITY_O) \
		$(CLUSTER_RESOURCE_X_NODE_WIRE_O) $(CLUSTER_PCM_OWN_O) $(CLUSTER_SCN_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) -o $@
clean distclean maintainer-clean: clean-native-local-source
.PHONY: clean-native-local-source
clean-native-local-source:
	rm -f test_cluster_native_local_source

# Run the ordinary exclusive writer against an independent retained S source.
TESTS += test_cluster_source_chain_writer
all: test_cluster_source_chain_writer
test_cluster_source_chain_writer: test_cluster_source_chain_writer.c test_cluster_source_chain_holder.h \
		test_cluster_native_remote_x test_cluster_native_remote_x_fixture.inc
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-DGCS_BLOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_gcs_block.c"' \
		-DPCM_LOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_pcm_lock.c"' \
		$< test_cluster_space_bufpage_product.o test_cluster_page_wal_product.o test_cluster_page_data_stable.o \
		$(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(CLUSTER_VERSION_O) \
		test_cluster_pcm_lock_clock_product.o $(CLUSTER_RESOURCE_X_IDENTITY_O) \
		$(CLUSTER_RESOURCE_X_NODE_WIRE_O) $(CLUSTER_PCM_OWN_O) $(CLUSTER_SCN_O) \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) -o $@

# Original retained source -> bounded BG proof job -> exact carrier.
TESTS += test_cluster_source_coverage
all: test_cluster_source_coverage
.PHONY: check_pi_cell_holder_space
check_pi_cell_holder_space:
	$(MAKE) -f Makefile -f Makefile.pi-cells test_pi_cell_holder
	@set -e; for kind in space-newer space-newer-no-trace space-bound space-no-wal space-missing-body-conflict space-bound-wal-conflict space-retire space-invalid-ancestor space-invalid-ancestor-no-trace space-block0-advance; do ./test_pi_cell_holder source $$kind; done

test_cluster_source_coverage: test_cluster_source_coverage.c test_cluster_resource_x_pi_replace test_cluster_native_holder_writeback \
		test_cluster_source_coverage_replace.inc test_cluster_source_coverage_grant.inc \
		$(top_srcdir)/src/include/cluster/cluster_pcm_x_bufmgr.h \
		test_cluster_source_coverage_types.inc test_cluster_source_coverage_job.inc \
		test_cluster_source_coverage_gcs.inc test_cluster_source_coverage_space.inc $(CLUSTER_UNIT_CRYPTOHASH_O) $(top_builddir)/src/common/libpgcommon_srv.a
	$(CC) $(CFLAGS) $(CPPFLAGS) \
		-DGCS_BLOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_gcs_block.c"' \
		-DPCM_LOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_pcm_lock.c"' \
		$< $(R4_RUNTIME_VIS_TEST_DEAD_STRIP) test_cluster_space_bufpage_product.o \
		test_cluster_page_wal_product.o test_cluster_page_data_stable.o \
		$(PAGE_DATA_SPACE_OBJS) $(CLUSTER_RF_ROUTE_O) $(CLUSTER_VERSION_O) $(CLUSTER_PAGE_ONLINE_PLAN_O) $(CLUSTER_WAL_CLAIM_O) test_cluster_pi_replace_pcm.o \
		$(CLUSTER_RESOURCE_X_IDENTITY_O) $(CLUSTER_RESOURCE_X_NODE_WIRE_O) $(CLUSTER_PCM_OWN_O) \
		$(LDFLAGS) $(CLUSTER_UNIT_CRYPTOHASH_O) $(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) \
		$(filter -lcrypto,$(LIBS)) -o $@
test_cluster_source_coverage_grant.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^(cluster_pcm_own_snapshot_post_state_locked|cluster_pcm_own_snapshot_locked|cluster_pcm_own_finish_grant_reservation|cluster_note_relation_page)\(/ { print prev; emit=1; n++ } \
	     emit { print } /^}/ { emit=0 } { prev=$$0 } END { if (n != 4) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
test_cluster_source_coverage_types.inc: $(top_srcdir)/src/backend/cluster/cluster_pi_writeback.c Makefile
	awk '/^#define WB_RETRY_US/ { emit=1 } /^static WritebackBatch \*wb_batch;/ { emit=0; next } emit { print }' $< > $@.tmp
	mv $@.tmp $@
test_cluster_source_coverage_job.inc: $(top_srcdir)/src/backend/cluster/cluster_pi_writeback.c Makefile
	awk '/^wb_local_advance_locked\(/ { print "static bool"; emit=1; n++ } \
	     /^wb_(server_finish|forget_server|resource_release|exit)\(/ { print "static void"; emit=1; n++ } \
	     /^wb_(source_tick|source_capacity_locked|source_capacity_available|notice_current|background)\(/ { print "static bool"; emit=1; n++ } \
	     /^cluster_pi_writeback_bgwriter_(tick|needs_wakeup)_v1\(/ { print "bool"; emit=1; n++ } \
	     /^cluster_pi_writeback_source_begin_v1\(/ { print "ClusterControlRootResult"; emit=1; n++ } \
	     emit { print } /^}/ { emit=0 } END { if (n != 13) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
test_cluster_source_coverage_space.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c $(top_srcdir)/src/backend/cluster/cluster_control_root.c Makefile
	awk '/^cluster_page_data_(source_covered_by|space_operation)\(/ { print "static bool"; emit=1; n++ } \
	     /^cluster_page_space_holder_failure_v1\(/ { print "const char *"; emit=1; n++ } \
	     /^cluster_control_root_identity_equal\(/ { print "bool"; emit=1; n++ } \
	     emit { print } /^}/ { emit=0 } END { if (n != 4) exit 1 }' $< $(word 2,$^) > $@.tmp
	mv $@.tmp $@
test_cluster_source_coverage_gcs.inc: $(top_srcdir)/src/backend/cluster/cluster_gcs_block.c Makefile
	awk '/^\/\* BEGIN holder source diagnostics \*\//,/^\/\* END holder source diagnostics \*\// { print; next } \
	     /^gcs_block_resource_x_acquire_s_source_capture_(owned|with_plan)\(/ { print "static ResourceXApplyResult"; emit=1; n++ } \
	     /^cluster_gcs_block_resource_x_source_coverage_capture\(/ { print "ResourceXApplyResult"; emit=1; n++ } \
	     emit { print } /^}/ { emit=0 } END { if (n != 3) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
clean distclean maintainer-clean: clean-source-coverage
.PHONY: clean-source-coverage
clean-source-coverage:
	rm -f test_pi_cell_holder test_pi_cell_holder_fixture.inc test_pi_cell_holder_fixture.inc.tmp
	rm -f test_cluster_source_coverage_grant.inc test_cluster_source_coverage_grant.inc.tmp
	rm -f test_cluster_source_coverage_space.inc test_cluster_source_coverage_space.inc.tmp
	rm -f test_cluster_source_coverage test_cluster_source_coverage_replace.inc \
		test_cluster_source_coverage_replace.inc.tmp test_cluster_source_coverage_types.inc \
		test_cluster_source_coverage_job.inc test_cluster_source_coverage_gcs.inc \
		test_cluster_source_coverage_types.inc.tmp test_cluster_source_coverage_job.inc.tmp \
		test_cluster_source_coverage_gcs.inc.tmp

test_cluster_source_coverage_replace.inc: test_cluster_resource_x_pi_replace.c Makefile
	awk '/^int$$/ { n++; exit } { print } END { if (n != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

# Eight cached reader scopes, native output IO and one original conversion.
TESTS += test_cluster_native_hot_block
all: test_cluster_native_hot_block
test_cluster_native_hot_block_drain.inc: $(top_srcdir)/src/backend/cluster/cluster_lms_outbound.c Makefile
	awk '/^typedef struct ClusterLmsZeroBlockReplyWire / { emit=1; types++ } \
	     /^(lms_outbound_resource_x_intent_identity_equal|lms_outbound_r4_refusal_header_valid|lms_outbound_frame_current|lms_outbound_block_request_current|lms_outbound_release_drained_locked|cluster_lms_outbound_drain_send)\(/ { print previous; emit=1; found++ } \
	     emit { print } /^}/ && emit { emit=0 } { previous=$$0 } \
	     END { if (found != 6 || types != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_native_hot_block_writer.inc: test_cluster_native_resident_x.c Makefile
	awk '/^UT_TEST/ { stop=1; exit } \
	     /if \(\+\+wc_waits > 8 \|\| rx_cancel_wait\) pg_re_throw\(\);/ { print; print "\thb_wait_event();"; waits++; next } \
	     /if \(\+\+wc_waits > 8 \|\| rx_cancel_wait\)[ \t]*$$/ { \
	       print; if ((getline nxt) > 0) { print nxt; if (nxt ~ /pg_re_throw\(\);/) { print "\thb_wait_event();"; waits++ } }; next } \
	     /^#include "test_cluster_native_resident_x_driver.inc"/ { \
	       print "#define cluster_bufmgr_first_fill_error hb_error"; \
	       print "#define LWLockConditionalAcquire hb_conditional"; \
	       print "#define cluster_pcm_own_revoke_to_grant_handoff_exact hb_handoff"; \
	       print; print "#undef cluster_pcm_own_revoke_to_grant_handoff_exact"; \
	       print "#undef LWLockConditionalAcquire"; \
	       print "#undef cluster_bufmgr_first_fill_error"; drivers++; next } \
	     { print } END { if (stop != 1 || waits != 1 || drivers != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_native_hot_block_master.inc: test_cluster_native_master.c Makefile
	awk '/^#include "test_cluster_resource_x_master_done_ingress.inc"/ { emit=1; starts++ } \
	     /^UT_TEST/ { stop=1; exit } emit { print } \
	     END { if (starts != 1 || stop != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_native_hot_block_reserve.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^cluster_pcm_own_begin_grant_reservation\(/ { print "static ClusterPcmOwnResult"; emit=1; begin++ } \
	     /^cluster_pcm_own_abort_grant_reservation\(/ { print "static ClusterPcmOwnResult"; emit=1; abort++ } \
	     /^cluster_bufmgr_pcm_own_wake_waiters\(/ { print "static void"; emit=1; publisher++ } \
	     /^cluster_bufmgr_wait_native_slot\(/ { print "static ResourceXApplyResult"; emit=1; nativewait++ } \
	     /^cluster_bufmgr_pcm_begin_grant_reservation_wait\(/ { print "static ClusterPcmOwnResult"; emit=1; wait++ } \
	     emit { print } /^}/ { emit=0 } END { if (publisher != 1 || nativewait != 1 || begin != 1 || abort != 1 || wait != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_native_hot_block_reader.inc: test_cluster_native_resident_lock.c Makefile
	awk '/^#include "test_cluster_native_resident_fill_fixture.inc"/ { includes++; next } \
	     /^#include "test_cluster_native_resident_lock_reserve.inc"/ { \
	       print "#include \"test_cluster_native_hot_block_reserve.inc\""; reserves++; next } \
	     /^UT_TEST/ { stop=1; exit } { print } \
	     END { if (includes != 1 || reserves != 1 || stop != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_native_hot_block: test_cluster_native_hot_block.c test_cluster_native_hot_block_writer.inc \
        test_cluster_native_hot_block_master.inc test_cluster_native_hot_block_reader.inc \
        test_cluster_native_hot_block_reserve.inc test_cluster_native_hot_block_drain.inc \
        test_cluster_native_hot_block_io.inc \
        test_cluster_native_hot_block_owner.inc \
        test_cluster_native_resident_x test_cluster_native_master test_cluster_native_resident_lock \
        test_cluster_native_holder_writeback
	$(CC) $(CFLAGS) $(CPPFLAGS) \
        -DGCS_BLOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_gcs_block.c"' \
        -DPCM_LOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_pcm_lock.c"' \
        $< test_cluster_space_bufpage_product.o test_cluster_page_wal_product.o test_cluster_page_data_stable.o \
        $(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(CLUSTER_VERSION_O) \
        test_cluster_pcm_lock_clock_product.o $(CLUSTER_RESOURCE_X_IDENTITY_O) \
        $(CLUSTER_RESOURCE_X_NODE_WIRE_O) $(CLUSTER_PCM_OWN_O) $(CLUSTER_SCN_O) \
        $(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) -o $@

clean distclean maintainer-clean: clean-native-hot-block
.PHONY: clean-native-hot-block
clean-native-hot-block:
	rm -f test_cluster_native_hot_block $(addprefix test_cluster_native_hot_block_, \
        writer.inc writer.inc.tmp master.inc master.inc.tmp reader.inc reader.inc.tmp \
        reserve.inc reserve.inc.tmp drain.inc drain.inc.tmp io.inc io.inc.tmp \
        owner.inc owner.inc.tmp)

test_cluster_native_hot_block_io.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^StartBufferIO\(/ { print "static bool"; emit=1; starts++ } \
         /^TerminateBufferIO\(/ { print "static void"; emit=1; ends++ } \
         emit { print } /^}/ && emit { emit=0 } \
         END { if (starts != 1 || ends != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

test_cluster_native_hot_block_owner.inc: $(top_srcdir)/src/backend/utils/resowner/resowner.c Makefile
	awk '/^ResourceArrayFree\(/ { print "static void"; emit=1; arrays++ } \
         /^ResourceOwner(Delete|NewParent)\(/ { print "void"; emit=1; owners++ } \
         emit { print } /^}/ && emit { emit=0 } \
         END { if (arrays != 1 || owners != 2 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@

# Keep native state through eight readers, a remote writer and its return image.
TESTS += test_cluster_native_hot_cycle
all: test_cluster_native_hot_cycle
test_cluster_native_hot_cycle_roles.inc: test_cluster_native_three_role.c Makefile
	awk '/^UT_TEST\(/ { stop=1; exit } \
	     /NM_REQUIRE\(!holder_probe\(&next\)\); holder_content_busy = false;/ { \
	       print "\t\tNM_REQUIRE(!holder_probe(&next)); hc_release_readers(); holder_content_busy = false;"; hooks++; next } \
	     /NM_REQUIRE\(!holder_probe\(&next\)\);[ \t]*$$/ { \
	       line=$$0; if ((getline nxt) > 0) { \
	         if (nxt ~ /^[ \t]*holder_content_busy = false;/) { \
	           print line; print "\t\thc_release_readers();"; print nxt; hooks++; next } \
	         print line; print nxt; next } print line; next } \
	     { print } END { if (stop != 1 || hooks != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
test_cluster_native_hot_cycle_remote.inc: test_cluster_native_remote_x.c Makefile
	awk '/^UT_TEST\(/ { stop=1; exit } \
	     /^#include "test_cluster_native_three_role_fixture.inc"/ { \
	       print "#include \"test_cluster_native_hot_cycle_roles.inc\""; includes++; next } \
	     { print } END { if (stop != 1 || includes != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
test_cluster_native_hot_cycle_successor.inc: test_cluster_native_s_read_successor.c Makefile
	awk '/^UT_TEST\(/ { stop=1; exit } \
	     /^#include "test_cluster_native_remote_x_fixture.inc"/ { \
	       print "#include \"test_cluster_native_hot_cycle_remote.inc\""; includes++; next } \
	     /nt_seed_holder = second \? ss_holder_kept : nm_parent_as;/ { \
	       print "\tnt_seed_holder = second ? ss_holder_kept : hc_seed_eight;"; seeds++; next } \
	     { print } END { if (stop != 1 || includes != 1 || seeds != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
test_cluster_native_hot_cycle: test_cluster_native_hot_cycle.c \
        test_cluster_native_hot_cycle_roles.inc test_cluster_native_hot_cycle_remote.inc \
        test_cluster_native_hot_cycle_successor.inc test_cluster_native_hot_block_owner.inc \
        test_cluster_native_s_read_successor test_cluster_native_hot_block
	$(CC) $(CFLAGS) $(CPPFLAGS) \
        -DGCS_BLOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_gcs_block.c"' \
        -DPCM_LOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_pcm_lock.c"' \
        $< test_cluster_space_bufpage_product.o test_cluster_page_wal_product.o test_cluster_page_data_stable.o \
        $(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(CLUSTER_VERSION_O) \
        test_cluster_pcm_lock_clock_product.o $(CLUSTER_RESOURCE_X_IDENTITY_O) \
        $(CLUSTER_RESOURCE_X_NODE_WIRE_O) $(CLUSTER_PCM_OWN_O) $(CLUSTER_SCN_O) \
        $(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) -o $@
clean distclean maintainer-clean: clean-native-hot-cycle
.PHONY: clean-native-hot-cycle
clean-native-hot-cycle:
	rm -f test_cluster_native_hot_cycle $(addprefix test_cluster_native_hot_cycle_, \
        roles.inc roles.inc.tmp remote.inc remote.inc.tmp successor.inc successor.inc.tmp)


# Read-only normal-stop cuts in original remote-cycle and cancellation bodies.
TESTS += test_cluster_native_stop_cycle test_cluster_native_stop_cancel test_cluster_native_stop_source_cancel
all: test_cluster_native_stop_cycle test_cluster_native_stop_cancel test_cluster_native_stop_source_cancel
test_cluster_native_stop_observer.inc: $(top_srcdir)/src/backend/storage/buffer/bufmgr.c Makefile
	awk '/^cluster_bufmgr_stop_held_lock\(/ { print "static void"; emit=1; held++ } \
	     /^cluster_bufmgr_stop_poll\(/ { print "static ClusterNormalStopPollResult"; emit=1; scan++ } \
	     emit { print } /^}/ { emit=0 } \
	     END { if (held != 1 || scan != 1 || emit) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
test_cluster_native_stop_roles.inc: test_cluster_native_three_role.c Makefile
	awk '/^UT_TEST\(/ { stop=1; exit } \
	     /NM_REQUIRE\(nm_master_admit\(&f, &request\)\);/ { print; print "\tns_cut(0, &request.common.logical_assertion.resource);"; live++; next } \
	     /NM_REQUIRE\(!holder_probe\(&next\)\); holder_content_busy = false;/ { \
	       print "\t\tNM_REQUIRE(!holder_probe(&next)); ns_cut(1, &request_buf.tag); hc_release_readers(); holder_content_busy = false;"; parks++; next } \
	     /NM_REQUIRE\(!holder_probe\(&next\)\);[ \t]*$$/ { \
	       line=$$0; if ((getline nxt) > 0) { \
	         if (nxt ~ /^[ \t]*holder_content_busy = false;/) { \
	           print line; print "\t\tns_cut(1, &request_buf.tag);"; print "\t\thc_release_readers();"; print nxt; parks++; next } \
	         print line; print nxt; next } print line; next } \
	     /NM_REQUIRE\(nc_stage\(&state->holder_status_intent.slot, &proof_send\)\);/ { print "\tns_cut(2, &request_buf.tag);"; acks++ } \
	     { print } /NM_REQUIRE\(nc_callback\(&proof_send\)\);/ { print "\tns_cut(3, &request_buf.tag);"; sent++ } \
	     END { if (stop != 1 || live != 1 || parks != 1 || acks != 1 || sent != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
test_cluster_native_stop_remote.inc: test_cluster_native_remote_x.c Makefile
	awk '/^UT_TEST\(/ { stop=1; exit } \
	     /^#include "test_cluster_native_three_role_fixture.inc"/ { \
	       print "#include \"test_cluster_native_stop_roles.inc\""; includes++; next } \
	     { print } END { if (stop != 1 || includes != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
test_cluster_native_stop_successor.inc: test_cluster_native_s_read_successor.c Makefile
	awk '/^UT_TEST\(/ { stop=1; exit } \
	     /^#include "test_cluster_native_remote_x_fixture.inc"/ { \
	       print "#include \"test_cluster_native_stop_remote.inc\""; includes++; next } \
	     /nt_seed_holder = second \? ss_holder_kept : nm_parent_as;/ { \
	       print "\tnt_seed_holder = second ? ss_holder_kept : hc_seed_eight;"; seeds++; next } \
	     { print } END { if (stop != 1 || includes != 1 || seeds != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
test_cluster_native_stop_cycle.inc: test_cluster_native_hot_cycle.c Makefile
	awk '/^UT_TEST\(/ { stop=1; exit } \
	     /^#include "test_cluster_native_hot_cycle_successor.inc"/ { \
	       print "#include \"test_cluster_native_stop_successor.inc\""; includes++; next } \
	     { print } END { if (stop != 1 || includes != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
test_cluster_native_stop_cancel.inc: test_cluster_native_cancel_master.c Makefile
	awk '/^UT_TEST\(/ { stop=1; exit } \
	     /disk_on_enter = disk_on_read = disk_on_end = NULL;/ { print "\tns_cancel_io();"; io++ } \
	     { print } /NM_REQUIRE\(!ordinary_run\(&read\)\);/ { print "\tns_cancel_aborted();"; aborted++ } \
	     END { if (stop != 1 || io != 1 || aborted != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
test_cluster_native_stop_cycle: test_cluster_native_stop_cycle.c test_cluster_native_stop_census.h \
        test_cluster_native_stop_cycle.inc test_cluster_native_stop_roles.inc \
        test_cluster_native_stop_remote.inc test_cluster_native_stop_successor.inc \
        test_cluster_native_stop_observer.inc test_cluster_native_hot_cycle
	$(CC) $(CFLAGS) $(CPPFLAGS) \
        -DGCS_BLOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_gcs_block.c"' \
        -DPCM_LOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_pcm_lock.c"' \
        $< test_cluster_space_bufpage_product.o test_cluster_page_wal_product.o test_cluster_page_data_stable.o \
        $(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(CLUSTER_VERSION_O) \
        test_cluster_pcm_lock_clock_product.o $(CLUSTER_RESOURCE_X_IDENTITY_O) \
        $(CLUSTER_RESOURCE_X_NODE_WIRE_O) $(CLUSTER_PCM_OWN_O) $(CLUSTER_SCN_O) \
        $(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) -o $@
test_cluster_native_stop_cancel: test_cluster_native_stop_cancel.c test_cluster_native_stop_census.h \
        test_cluster_native_stop_cancel.inc test_cluster_native_stop_observer.inc test_cluster_native_cancel_master
	$(CC) $(CFLAGS) $(CPPFLAGS) \
        -DGCS_BLOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_gcs_block.c"' \
        -DPCM_LOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_pcm_lock.c"' \
        $< test_cluster_space_bufpage_product.o test_cluster_page_wal_product.o test_cluster_page_data_stable.o \
        $(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(CLUSTER_VERSION_O) \
        test_cluster_pcm_lock_clock_product.o $(CLUSTER_RESOURCE_X_IDENTITY_O) \
        $(CLUSTER_RESOURCE_X_NODE_WIRE_O) $(CLUSTER_PCM_OWN_O) \
        $(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) -o $@
test_cluster_native_stop_source_cancel: test_cluster_native_stop_source_cancel.c \
        test_cluster_native_stop_source_cancel.inc test_cluster_native_stop_census.h \
        test_cluster_native_stop_observer.inc test_cluster_native_remote_read_cancel
	$(CC) $(CFLAGS) $(CPPFLAGS) \
        -DGCS_BLOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_gcs_block.c"' \
        -DPCM_LOCK_SOURCE_PATH='"$(top_srcdir)/src/backend/cluster/cluster_pcm_lock.c"' \
        $< test_cluster_space_bufpage_product.o test_cluster_page_wal_product.o test_cluster_page_data_stable.o \
        $(R4_RUNTIME_VIS_TEST_DEAD_STRIP) $(CLUSTER_VERSION_O) \
        test_cluster_pcm_lock_clock_product.o $(CLUSTER_RESOURCE_X_IDENTITY_O) \
        $(CLUSTER_RESOURCE_X_NODE_WIRE_O) $(CLUSTER_PCM_OWN_O) \
        $(CLUSTER_SCN_O) $(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) -o $@
test_cluster_native_stop_source_cancel.inc: test_cluster_native_remote_cancel.c Makefile
	awk '/^UT_TEST\(/ { found++; exit } { print } \
	     END { if (found != 1) exit 1 }' $< > $@.tmp
	mv $@.tmp $@
clean distclean maintainer-clean: clean-native-stop-census
.PHONY: clean-native-stop-census
clean-native-stop-census:
	rm -f test_cluster_native_stop_cycle test_cluster_native_stop_cancel test_cluster_native_stop_source_cancel \
	    test_cluster_native_stop_source_cancel.inc test_cluster_native_stop_source_cancel.inc.tmp \
        $(addprefix test_cluster_native_stop_, observer.inc observer.inc.tmp roles.inc roles.inc.tmp \
        remote.inc remote.inc.tmp successor.inc successor.inc.tmp cycle.inc cycle.inc.tmp cancel.inc cancel.inc.tmp)

TESTS += test_cluster_resource_x_acquire_stale
all: test_cluster_resource_x_acquire_stale
test_cluster_resource_x_acquire_stale: test_cluster_resource_x_acquire_stale.c test_cluster_resource_x_acquire_ingress.c test_cluster_resource_x_acquire_fixture.inc test_cluster_resource_x_acquire_candidate.inc cluster_unit_port_stubs.o

TESTS += test_cluster_rtvis_g8
all: test_cluster_rtvis_g8
test_cluster_rtvis_g8: test_cluster_rtvis_g8.c unit_test.h \
		$(CLUSTER_R4_RUNTIME_VIS_TEST_O) $(CLUSTER_R4_SCRATCH_RESOLVER_TEST_O) \
		$(CLUSTER_XNODE_LEVER_O) $(CLUSTER_RUNTIME_VIS_POLICY_O) $(CLUSTER_VIS_VERDICT_O) \
		$(CLUSTER_UNDO_AUTHORITY_O) $(CLUSTER_UNDO_GCS_O) $(CLUSTER_UNDO_RESID_O) \
		$(CLUSTER_R4_RUNTIME_VIS_UBA_O) $(CLUSTER_VERSION_O) $(CLUSTER_UNIT_PORT_LIBS)
	$(CC) $(CFLAGS) $(CPPFLAGS) -DUSE_CLUSTER_UNIT -ffunction-sections -fdata-sections $< \
		$(CLUSTER_R4_RUNTIME_VIS_TEST_O) $(CLUSTER_R4_SCRATCH_RESOLVER_TEST_O) \
		$(CLUSTER_XNODE_LEVER_O) $(CLUSTER_RUNTIME_VIS_POLICY_O) $(CLUSTER_VIS_VERDICT_O) \
		$(CLUSTER_UNDO_AUTHORITY_O) $(CLUSTER_UNDO_GCS_O) $(CLUSTER_UNDO_RESID_O) \
		$(CLUSTER_R4_RUNTIME_VIS_UBA_O) $(CLUSTER_VERSION_O) $(R4_RUNTIME_VIS_TEST_DEAD_STRIP) \
		$(top_builddir)/src/common/libpgcommon_srv.a $(CLUSTER_UNIT_PORT_LIBS) -o $@

clean distclean maintainer-clean: clean-rtvis-g8
.PHONY: clean-rtvis-g8
clean-rtvis-g8:
	rm -f test_cluster_rtvis_g8

# Rebuild the isolated consumers when their clock fixture changes.
test_cluster_btree_build_version test_cluster_btree_leaf_version test_cluster_btree_structure_version \
	test_cluster_generic_version test_cluster_heap_inplace_version test_cluster_heap_insert_version \
	test_cluster_heap_maintenance_version test_cluster_heap_update_temp_lock test_cluster_r4_lock_order \
	test_cluster_sequence_version test_cluster_space_cache test_cluster_space_copy_version \
	test_cluster_vm_version test_cluster_vm_visible_version: test_page_producer_clock.h test_page_producer_allocate.h

test_cluster_page_producer test_cluster_initdb_base test_cluster_space_storage \
	test_cluster_storage_subtransaction test_cluster_storage_abort_writeback test_cluster_space_committed_drop: test_page_producer_allocate.h

test_cluster_page_data test_cluster_source_coverage test_cluster_space_reservation \
	test_cluster_side_xact test_cluster_space_recovery test_cluster_sync_error \
	test_cluster_pi_writeback test_cluster_abort_writer test_cluster_pi_contribution \
	test_cluster_pi_drop_storage: test_space_historical_wal.h

.PHONY: check_bgwriter_stats_stop
check: check_bgwriter_stats_stop
check_bgwriter_stats_stop:
	$(PERL) $(srcdir)/test_bgwriter_stats_stop.pl $(abspath $(top_srcdir)) $(CC) $(CPPFLAGS) $(CFLAGS)

# Parallel build prerequisites for shared standalone unit objects.
test_cluster_r4_cr_walk: $(CLUSTER_HOT_BUFPAGE_TEST_O)
test_cluster_source_coverage: $(CLUSTER_PAGE_ONLINE_PLAN_O)
test_cluster_active_itl_transfer test_cluster_adg test_cluster_advisory test_cluster_allocation_stop \
	test_cluster_backup test_cluster_backup_stop test_cluster_block_apply test_cluster_block_redeclare \
	test_cluster_buffer_cr test_cluster_buffer_mapping test_cluster_bufmgr_pcm_hook test_cluster_cancel_token \
	test_cluster_catalog_init test_cluster_catalog_manifest test_cluster_catalog_startup test_cluster_cf_authority \
	test_cluster_cf_enqueue test_cluster_cf_phase2 test_cluster_cf_stats test_cluster_cf_storage \
	test_cluster_checkpoint_buffers test_cluster_checkpoint_error test_cluster_checkpoint_native test_cluster_checkpoint_pi_tick \
	test_cluster_checkpointer_stop test_cluster_cold_recovery_decode test_cluster_cold_recovery_plan test_cluster_cold_recovery_refail \
	test_cluster_cold_recovery_replay test_cluster_cold_recovery_space test_cluster_cold_recovery_space_refail test_cluster_cold_recovery_startup \
	test_cluster_cold_recovery_validate test_cluster_conf test_cluster_config_delivery_driver test_cluster_config_delivery_route \
	test_cluster_config_members test_cluster_config_mount test_cluster_control_cf_poll test_cluster_control_ir \
	test_cluster_control_request test_cluster_control_retire test_cluster_control_retire_master test_cluster_control_root \
	test_cluster_control_transport test_cluster_control_walr test_cluster_cr test_cluster_cr_admit \
	test_cluster_cr_admit_stat test_cluster_cr_cache test_cluster_cr_coordinator test_cluster_cr_dependency \
	test_cluster_cr_inline_stop test_cluster_cr_key test_cluster_cr_lifecycle test_cluster_cr_mvcc_origin \
	test_cluster_cr_native_origin test_cluster_cr_pool test_cluster_cr_server_policy test_cluster_cr_shared_route \
	test_cluster_cr_tuple test_cluster_cr_tuple_stat test_cluster_ctrc_capacity test_cluster_ctrc_cleaner \
	test_cluster_ctrc_dispatch test_cluster_ctrc_itl_reuse test_cluster_ctrc_successor_fence test_cluster_debug \
	test_cluster_dl test_cluster_epoch test_cluster_epoch_ballot_codec test_cluster_extend_gate \
	test_cluster_external_fence test_cluster_first_fill_holder_ingress test_cluster_first_fill_holder_ingress_tcp test_cluster_first_fill_ingress_tcp \
	test_cluster_first_fill_request test_cluster_first_fill_retire test_cluster_first_fill_seal test_cluster_first_fill_send \
	test_cluster_first_fill_wait test_cluster_formation_marker test_cluster_formation_restart test_cluster_formation_witness \
	test_cluster_fresh_scope test_cluster_gcs_block test_cluster_gcs_block_2way test_cluster_gcs_block_3way \
	test_cluster_gcs_block_dedup test_cluster_gcs_block_dedup_htab test_cluster_gcs_block_dedup_r4_route test_cluster_gcs_block_dedup_reclaim \
	test_cluster_gcs_block_lost_write test_cluster_gcs_block_retransmit test_cluster_gcs_block_shard test_cluster_gcs_dispatch \
	test_cluster_gcs_reqid test_cluster_gcs_stop test_cluster_ges_handoff test_cluster_ges_holder \
	test_cluster_ges_mode test_cluster_ges_reply_wait test_cluster_grd_capacity test_cluster_grd_dsa \
	test_cluster_grd_outbound test_cluster_grd_starvation test_cluster_hang test_cluster_hang_acceptance \
	test_cluster_hang_resolve test_cluster_heap_barrier test_cluster_heap_dml_lifetime test_cluster_heap_epq_wait \
	test_cluster_heap_extend_current test_cluster_heap_horizon test_cluster_heap_inplace test_cluster_heap_lock_tuple \
	test_cluster_heap_maintenance test_cluster_heap_pair_scope test_cluster_heap_receipt test_cluster_hw \
	test_cluster_hw_cold test_cluster_hw_handoff test_cluster_hw_snapshot test_cluster_ic_chunk_stop \
	test_cluster_ic_envelope test_cluster_ic_router test_cluster_ic_stop test_cluster_ic_tier1_partial \
	test_cluster_initdb_base test_cluster_initdb_catalog test_cluster_initdb_cohort test_cluster_initdb_common \
	test_cluster_initdb_config test_cluster_initdb_origin test_cluster_initdb_tree test_cluster_itl_cleanout \
	test_cluster_itl_cleanout_perf test_cluster_itl_reader_real_triple test_cluster_itl_touch test_cluster_itl_wal \
	test_cluster_ko test_cluster_lmd test_cluster_lmd_graph test_cluster_lmd_groups \
	test_cluster_lmd_probe_collector test_cluster_lmd_wait_state test_cluster_lms_native_probe test_cluster_lms_outbound \
	test_cluster_lms_shard test_cluster_membership test_cluster_mrp_stop test_cluster_multixact \
	test_cluster_multixact_limits test_cluster_multixact_served test_cluster_mxid_stripe test_cluster_native_acquire_claim \
	test_cluster_native_acquire_execution test_cluster_native_acquire_input test_cluster_native_acquire_intent test_cluster_native_acquire_stage \
	test_cluster_native_cancel_master test_cluster_native_current test_cluster_native_disk_complete test_cluster_native_disk_done \
	test_cluster_native_disk_episode test_cluster_native_disk_guard test_cluster_native_disk_quiet test_cluster_native_disk_read \
	test_cluster_native_disk_stage test_cluster_native_first_fill test_cluster_native_holder test_cluster_native_holder_writeback \
	test_cluster_native_hot_block test_cluster_native_hot_cycle test_cluster_native_image_episode test_cluster_native_local_holders \
	test_cluster_native_local_source test_cluster_native_master test_cluster_native_multi_holder test_cluster_native_quiet_notice \
	test_cluster_native_read_commit test_cluster_native_read_continue test_cluster_native_read_resume test_cluster_native_read_settle \
	test_cluster_native_remote_x test_cluster_native_request_send test_cluster_native_resident_fill test_cluster_native_resident_lock \
	test_cluster_native_resident_request test_cluster_native_resident_x test_cluster_native_s_read_successor test_cluster_native_s_x_cancel_master \
	test_cluster_native_s_x_domain test_cluster_native_stop_cancel test_cluster_native_stop_cycle test_cluster_native_stop_source_cancel \
	test_cluster_native_three_role test_cluster_native_unarmed_quiet test_cluster_native_wait_cancel test_cluster_native_x_disk \
	test_cluster_native_x_phase test_cluster_native_x_request test_cluster_native_x_writer test_cluster_node_remove \
	test_cluster_node_remove_stop test_cluster_normal_stop test_cluster_oid_lease test_cluster_page_abi \
	test_cluster_page_anchor_cache test_cluster_page_apply test_cluster_page_authority test_cluster_page_data_identity_driver \
	test_cluster_page_dependency test_cluster_page_detached test_cluster_page_edge_reader test_cluster_page_guard \
	test_cluster_page_handoff test_cluster_page_image_coverage test_cluster_page_install test_cluster_page_online_plan \
	test_cluster_page_producer test_cluster_page_recovery test_cluster_page_recovery_matrix test_cluster_page_replay_batch \
	test_cluster_page_rmgr test_cluster_page_set test_cluster_page_source test_cluster_page_stable_base \
	test_cluster_page_stats test_cluster_page_version test_cluster_pcm_aux_consumer test_cluster_pcm_aux_mutation \
	test_cluster_pcm_aux_reobserve test_cluster_pcm_direct_init test_cluster_pcm_own test_cluster_pcm_read_exit \
	test_cluster_pcm_read_source test_cluster_perf_gates test_cluster_pi_contribution_stream test_cluster_pi_data \
	test_cluster_port_runtime test_cluster_postmaster_lwlock test_cluster_qvotec test_cluster_r4_activation_fsm \
	test_cluster_r4_activation_record test_cluster_r4_cr_walk test_cluster_r4_itl_capacity test_cluster_r4_lock_order \
	test_cluster_r4_route_policy test_cluster_r4_scratch_resolver test_cluster_r4_slot_reservation test_cluster_r4_tx_locator \
	test_cluster_r4_tx_outcome test_cluster_reconfig test_cluster_recovery_anchor test_cluster_recovery_cold_cut \
	test_cluster_recovery_duty test_cluster_recovery_merge test_cluster_recovery_plan test_cluster_recovery_serial \
	test_cluster_recovery_stop test_cluster_recovery_worker test_cluster_relmap_authority test_cluster_remote_xact_directory \
	test_cluster_remote_xact_writer test_cluster_replacement_request test_cluster_resolver_cache test_cluster_resource_x_handoff \
	test_cluster_resource_x_identity test_cluster_resource_x_master_publish_tick test_cluster_resource_x_node_wire test_cluster_resource_x_requester_evidence \
	test_cluster_resource_x_requester_ingress test_cluster_resource_x_retry test_cluster_resource_x_terminal_ingress test_cluster_resource_x_transport \
	test_cluster_retained_remote test_cluster_retention test_cluster_rf_route test_cluster_runtime_visibility \
	test_cluster_scratch_self test_cluster_sequence test_cluster_service_observe test_cluster_sf_dep \
	test_cluster_share_barrier test_cluster_shared_catalog test_cluster_shared_config test_cluster_shared_config_alter \
	test_cluster_shared_fs test_cluster_shared_fs_block_device test_cluster_shared_fs_drop test_cluster_shared_fs_sharedfs \
	test_cluster_shared_parameters test_cluster_side_corpus test_cluster_side_online_owner test_cluster_side_prepared \
	test_cluster_side_projection test_cluster_side_recovery test_cluster_side_route test_cluster_side_space \
	test_cluster_side_stats test_cluster_side_undo test_cluster_sinval test_cluster_sinval_ack \
	test_cluster_sinval_stop test_cluster_smgr test_cluster_smgr_drop test_cluster_snapshot_admission \
	test_cluster_snapshot_source test_cluster_source_chain_writer test_cluster_source_coverage test_cluster_source_read_receipts \
	test_cluster_stage2_acceptance test_cluster_stage3_acceptance test_cluster_stage4_acceptance test_cluster_stage5_5_cr_acceptance \
	test_cluster_stage5_beta_acceptance test_cluster_stage5_integrated_acceptance test_cluster_startup_cf_entry test_cluster_startup_exit \
	test_cluster_startup_relcache_owner test_cluster_startup_sync test_cluster_storage_corosync test_cluster_storage_quorum \
	test_cluster_subtrans test_cluster_subtrans_durability test_cluster_subtrans_order test_cluster_terminal_authority \
	test_cluster_terminal_ref_census test_cluster_thread_apply test_cluster_thread_driver test_cluster_thread_orchestrator \
	test_cluster_thread_recovery_authority test_cluster_thread_recovery_fabric_apply test_cluster_thread_recovery_fabric_execute test_cluster_thread_recovery_fabric_plan \
	test_cluster_thread_recovery_fabric_scan test_cluster_thread_replay test_cluster_thread_replay_pi test_cluster_thread_tail \
	test_cluster_touched_peers test_cluster_ts test_cluster_tt_2pc test_cluster_tt_2pc_finish \
	test_cluster_tt_abort_owner test_cluster_tt_active_owner test_cluster_tt_durable test_cluster_tt_rollback_entry \
	test_cluster_tt_slot_allocator test_cluster_tt_status test_cluster_tt_status_hint test_cluster_tt_terminal_route \
	test_cluster_tt_terminal_trace test_cluster_typed_redo test_cluster_uba test_cluster_undo_authority \
	test_cluster_undo_block0 test_cluster_undo_block0_current test_cluster_undo_buf test_cluster_undo_cleaner_capacity \
	test_cluster_undo_extent_claim test_cluster_undo_format test_cluster_undo_gcs test_cluster_undo_header_durability \
	test_cluster_undo_horizon test_cluster_undo_lifecycle test_cluster_undo_native_lifecycle test_cluster_undo_producer \
	test_cluster_undo_record test_cluster_undo_recovery test_cluster_undo_resid test_cluster_undo_root_descriptor \
	test_cluster_undo_smgr_publication test_cluster_undo_verdict test_cluster_vacuum_shared_mx test_cluster_vis_undo_verdict_map \
	test_cluster_visibility_decide_scn test_cluster_visibility_fork test_cluster_visibility_inject test_cluster_visibility_variants \
	test_cluster_vm_read_visibility test_cluster_voting_disk_io test_cluster_wal_checkpoint_sample test_cluster_wal_cut \
	test_cluster_wal_restart_read test_cluster_wal_retention test_cluster_wal_state test_cluster_wal_state_rmw \
	test_cluster_wal_thread test_cluster_wal_writer test_cluster_write_fence test_cluster_write_fence_cache \
	test_cluster_write_fence_durable test_cluster_writer_chain test_cluster_xid_allocation test_cluster_xid_authority \
	test_cluster_xid_stripe test_cluster_xid_stripe_evidence test_pgrac_external_fence_protocol test_pgrac_fenced_ctl: $(CLUSTER_UNIT_PORT_LIBS)
test_cluster_native_acquire_claim test_cluster_native_acquire_execution test_cluster_native_acquire_input test_cluster_native_acquire_stage \
	test_cluster_native_cancel_master test_cluster_native_current test_cluster_native_disk_complete test_cluster_native_disk_done \
	test_cluster_native_disk_episode test_cluster_native_disk_guard test_cluster_native_disk_quiet test_cluster_native_disk_read \
	test_cluster_native_disk_stage test_cluster_native_first_fill test_cluster_native_holder test_cluster_native_holder_writeback \
	test_cluster_native_hot_block test_cluster_native_hot_cycle test_cluster_native_image_episode test_cluster_native_local_holders \
	test_cluster_native_local_source test_cluster_native_master test_cluster_native_multi_holder test_cluster_native_quiet_notice \
	test_cluster_native_read_continue test_cluster_native_read_resume test_cluster_native_read_settle test_cluster_native_remote_x \
	test_cluster_native_request_send test_cluster_native_resident_fill test_cluster_native_resident_lock test_cluster_native_resident_request \
	test_cluster_native_resident_x test_cluster_native_s_read_successor test_cluster_native_s_x_cancel_master test_cluster_native_s_x_domain \
	test_cluster_native_stop_cancel test_cluster_native_stop_cycle test_cluster_native_stop_source_cancel test_cluster_native_three_role \
	test_cluster_native_unarmed_quiet test_cluster_native_wait_cancel test_cluster_native_x_disk test_cluster_native_x_phase \
	test_cluster_native_x_request test_cluster_native_x_writer test_cluster_page_data_identity_driver test_cluster_resource_x_master_publish_tick \
	test_cluster_resource_x_requester_evidence test_cluster_resource_x_requester_ingress test_cluster_source_chain_writer test_cluster_source_coverage \
	test_cluster_source_read_receipts: test_cluster_page_data_stable.o
test_cluster_native_acquire_claim test_cluster_native_acquire_execution test_cluster_native_acquire_input test_cluster_native_acquire_stage \
	test_cluster_native_cancel_master test_cluster_native_current test_cluster_native_disk_complete test_cluster_native_disk_done \
	test_cluster_native_disk_episode test_cluster_native_disk_guard test_cluster_native_disk_quiet test_cluster_native_disk_read \
	test_cluster_native_disk_stage test_cluster_native_first_fill test_cluster_native_holder test_cluster_native_holder_writeback \
	test_cluster_native_hot_block test_cluster_native_hot_cycle test_cluster_native_image_episode test_cluster_native_local_holders \
	test_cluster_native_local_source test_cluster_native_master test_cluster_native_multi_holder test_cluster_native_quiet_notice \
	test_cluster_native_read_continue test_cluster_native_read_resume test_cluster_native_read_settle test_cluster_native_remote_x \
	test_cluster_native_request_send test_cluster_native_resident_fill test_cluster_native_resident_lock test_cluster_native_resident_request \
	test_cluster_native_resident_x test_cluster_native_s_read_successor test_cluster_native_s_x_cancel_master test_cluster_native_s_x_domain \
	test_cluster_native_stop_cancel test_cluster_native_stop_cycle test_cluster_native_stop_source_cancel test_cluster_native_three_role \
	test_cluster_native_unarmed_quiet test_cluster_native_wait_cancel test_cluster_native_x_disk test_cluster_native_x_phase \
	test_cluster_native_x_request test_cluster_native_x_writer test_cluster_page_data_identity_driver test_cluster_resource_x_master_publish_tick \
	test_cluster_resource_x_requester_evidence test_cluster_resource_x_requester_ingress test_cluster_source_chain_writer test_cluster_source_coverage \
	test_cluster_source_read_receipts: test_cluster_page_wal_product.o
test_cluster_native_acquire_claim test_cluster_native_acquire_execution test_cluster_native_acquire_input test_cluster_native_acquire_stage \
	test_cluster_native_cancel_master test_cluster_native_current test_cluster_native_disk_complete test_cluster_native_disk_done \
	test_cluster_native_disk_episode test_cluster_native_disk_guard test_cluster_native_disk_quiet test_cluster_native_disk_read \
	test_cluster_native_disk_stage test_cluster_native_first_fill test_cluster_native_holder test_cluster_native_holder_writeback \
	test_cluster_native_hot_block test_cluster_native_hot_cycle test_cluster_native_image_episode test_cluster_native_local_holders \
	test_cluster_native_local_source test_cluster_native_master test_cluster_native_multi_holder test_cluster_native_quiet_notice \
	test_cluster_native_read_continue test_cluster_native_read_resume test_cluster_native_read_settle test_cluster_native_remote_x \
	test_cluster_native_request_send test_cluster_native_resident_fill test_cluster_native_resident_lock test_cluster_native_resident_request \
	test_cluster_native_resident_x test_cluster_native_s_read_successor test_cluster_native_s_x_cancel_master test_cluster_native_s_x_domain \
	test_cluster_native_stop_cancel test_cluster_native_stop_cycle test_cluster_native_stop_source_cancel test_cluster_native_three_role \
	test_cluster_native_unarmed_quiet test_cluster_native_wait_cancel test_cluster_native_x_disk test_cluster_native_x_phase \
	test_cluster_native_x_request test_cluster_native_x_writer test_cluster_page_data_identity_driver test_cluster_resource_x_master_publish_tick \
	test_cluster_resource_x_requester_evidence test_cluster_resource_x_requester_ingress test_cluster_source_chain_writer test_cluster_source_read_receipts: test_cluster_pcm_lock_clock_product.o
test_cluster_source_coverage: test_cluster_pi_replace_pcm.o
test_cluster_native_cancel_master test_cluster_native_current test_cluster_native_disk_complete test_cluster_native_disk_done \
	test_cluster_native_disk_episode test_cluster_native_disk_guard test_cluster_native_disk_quiet test_cluster_native_disk_stage \
	test_cluster_native_first_fill test_cluster_native_holder test_cluster_native_holder_writeback test_cluster_native_hot_block \
	test_cluster_native_hot_cycle test_cluster_native_image_episode test_cluster_native_local_holders test_cluster_native_local_source \
	test_cluster_native_master test_cluster_native_multi_holder test_cluster_native_quiet_notice test_cluster_native_read_continue \
	test_cluster_native_read_resume test_cluster_native_read_settle test_cluster_native_remote_x test_cluster_native_resident_fill \
	test_cluster_native_resident_lock test_cluster_native_resident_request test_cluster_native_resident_x test_cluster_native_s_read_successor \
	test_cluster_native_s_x_cancel_master test_cluster_native_s_x_domain test_cluster_native_stop_cancel test_cluster_native_stop_cycle \
	test_cluster_native_stop_source_cancel test_cluster_native_three_role test_cluster_native_unarmed_quiet test_cluster_native_wait_cancel \
	test_cluster_native_x_disk test_cluster_native_x_request test_cluster_native_x_writer test_cluster_page_data_identity_driver \
	test_cluster_source_chain_writer test_cluster_source_coverage test_cluster_source_read_receipts: test_cluster_space_bufpage_product.o
