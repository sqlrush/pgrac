#!/usr/bin/env perl
# Copyright (c) 2026, pgrac contributors
# Author: SqlRush <sqlrush@gmail.com>
#
# Deterministic reproducer for shared DROP TABLE when the peer node is also the
# self-master of the relation's SPACE block 0 and retains a settled resident-S
# acquire round installed by a shared VACUUM identity read.
#
# ClusterPRE2 semantic OPEN requires four configured members
# (cluster_semantic_activation.c), so the cluster boots with nodes => 4 while
# arming the injection point only on node0 and running all probe/DROP SQL only
# between node0 and node1; node2 and node3 remain idle online peers.
#
# Probe setup without background-writeback or cleanout coupling:
#   1) node1 runs CREATE TABLE on an empty two-integer relation (no TOAST
#      relation, zero heap pages, zero ITL/cleanout entries); shared relation
#      creation initializes SPACE/0 and SPACE/1 on node1.
#   2) node0 runs VACUUM on the empty relation.  heap_vacuum_rel()
#      unconditionally calls cluster_space_relation_get_identity() before
#      scanning any heap blocks, acquiring SPACE/0 with BUFFER_LOCK_SHARE
#      (PCM_STATE_S) without dirtying any page or triggering cleanout X locks.
#   3) Positive pre-DROP proof for each master=0 round:
#      - BLOCK_IO event=READ_SOURCE phase=DECISION ... node=0 ... master=0 ...
#        durable=1 records the exact self-master S acquisition request sequence;
#      - PCM_FLAG_EDGES for the VACUUM backend records the committed "read"
#        ownership edge on SPACE/0;
#      - A second fresh-session VACUUM on node0 completes with zero new
#        BLOCK_IO READ_SOURCE on SPACE/0, proving a resident PCM_STATE_S hit
#        after the acquire round settled (resident_s_authorized == 1);
#      - Right before DROP TABLE (after dynamic arming), node0 logs confirm
#        zero X_REQUEST/X_INSTALL, zero BLOCK_TO_N_ARRIVAL, and zero
#        premature clear_site=5 on SPACE/0.
#
# Without modifying product code, PRE2 (cluster.shared_config = on) ignores
# local postgresql.conf on SIGHUP (guc-file.l) and rejects ALTER SYSTEM SET
# cluster.injection_points (cluster_shared_config_guc.c).  Therefore, arming
# and disarming cluster-lms-data-dispatch on node0 uses same-DATA
# ClusterPRE2::restart_cluster after normal stop and local postgresql.conf
# edits (PGC_POSTMASTER reads local postgresql.conf):
#   1) Boot disarmed, warm the canary helper, and discover two empty master=0
#      probe tables at full speed (cluster_gcs_lookup_master hashes static
#      BufferTag modulo declared nodes, so master=0 is invariant across
#      same-DATA restart).
#   2) Normal stop, append cluster-lms-data-dispatch:sleep:<us> on node0's
#      local postgresql.conf, and restart_cluster with widened test-side
#      startup timeouts (armed node0 LMS delays cold catalog reads during
#      shared_start SELECT 1 probes).  Assert effective injection state via
#      SHOW, pg_stat_cluster_injections, and a timed cross-node canary read.
#   3) Execute both master=0 VACUUM -> DROP rounds within this single armed
#      window without toggling between rounds.
#   4) Normal stop, append cluster-lms-data-dispatch:none:0 on node0's local
#      postgresql.conf (empty GUC leaves SLEEP armed in
#      cluster_injection_assign_hook), restart_cluster under strict default
#      timeouts, assert disarmed state via SHOW, pg_stat_cluster_injections,
#      and a fast canary read, then complete the final four-node normal stop.
#
# During each armed DROP TABLE, node0's DATA-plane sleep stretches the window
# between node1 acquiring SPACE/0 in X (which hands off INSTALL_SETTLEMENT
# asynchronously over the DATA plane and commits) and node0's SI worker
# processing KO_SHARED_REQUEST (committed_discard=true) over the CONTROL plane.
# Inside that window, node0's buffer discard removes the revoked SPACE/0 buffer
# while source settlement is still in flight (so eviction-time settled-S
# retirement defers), leaving resident_s_authorized == 1 to be retired by
# pcm_ko_local_terminal_discard_locked() during KO phase 2 while node1 holds
# remote X on the self-mastered GRD entry.
#
# Direct per-tag proof of KO phase 2 retirement (without global reclaim-counter
# proxies):
#   Node-wide pcm.pcm_grd_reclaim_refused_pcm_mode_not_n_count is legitimately
#   incremented by unrelated background checkpointer activity (catalog PI
#   retirement such as pg_class, and periodic OBJECT_RETIRED GRD scans hitting
#   earlier dropped relations whose remote-X holder state is intentionally
#   retained on the master).  Instead, this test proves KO phase 2 execution
#   directly on each round's target SPACE/0 tag:
#     1) Query node0's live 'sinval broadcaster' (B_SINVAL_BCAST) PID from
#        pg_stat_activity -- the sole auxiliary process permitted to execute KO
#        peer fence discard (ko_peer_fence_discard_tick_v4 /
#        ko_peer_fence_local_scan_v3 -> pcm_ko_local_terminal_discard_locked) --
#        and assert the exact clear_site=5 retirement for the VACUUM S-acquire
#        attempt on SPACE/0 was emitted by that exact PID, with zero
#        clear_site=5 from any other PID and zero PI_RETIRE_HOLDER on SPACE/0.
#     2) Correlate node1's unconditional BLOCK_IO event=X_INSTALL request on
#        SPACE/0 with node0's unconditional BLOCK_TO_N_ARRIVAL revoke for that
#        exact attempt, and assert sinval broadcaster emitted clear_site=5
#        strictly after BLOCK_TO_N_ARRIVAL with revoke-to-clear elapsed >= 85%
#        of the armed node0 DATA-plane sleep (confirming settlement stayed in
#        flight across the sleep window so KO phase 1 eviction deferred
#        retire_evicted_s() and KO phase 2 retired resident_s_authorized == 1).
#     3) Assert lms_data_dispatch_count delta >= 2 and DROP elapsed >= sleep,
#        and perform a bounded wait for node1's asynchronous checkpointer
#        DROP_WORK scan to drain ko.drop_pending_locator before verifying zero
#        residual drop_pending_locator and zero ko.failclosed_count delta.

use strict;
use warnings;

use FindBin;
use lib "$FindBin::RealBin/../../perl";

use IPC::Run qw(run timeout);
use JSON::PP qw(decode_json encode_json);
use PostgreSQL::Test::ClusterPRE2;
use Test::More;
use Time::HiRes qw(clock_gettime CLOCK_MONOTONIC sleep);
use Time::Local qw(timegm);

# Default 250ms gives wide margin over XLogFlush + AtEOXact_Inval + 16MB buffer
# scan while keeping two DATA sleeps (~500ms) below checkpointer's 1000ms idle
# tick.  Initial cluster boot, probe-table discovery, and post-disarm restart
# run disarmed under strict default timeouts; only the armed same-DATA restart
# widens test-side startup timeouts so cold catalog reads during shared_start
# complete on a single connection without PGCONNECT_TIMEOUT=3 disconnects.
my $LMS_SLEEP_US = $ENV{PGRAC_T485_LMS_SLEEP_US} // 250000;
die "invalid PGRAC_T485_LMS_SLEEP_US: $LMS_SLEEP_US"
  unless $LMS_SLEEP_US =~ /^[1-9][0-9]*$/ && $LMS_SLEEP_US <= 5_000_000;

my $DROP_TIMEOUT_S = $ENV{PGRAC_T485_DROP_TIMEOUT_S} // 45;
die "invalid PGRAC_T485_DROP_TIMEOUT_S: $DROP_TIMEOUT_S"
  unless $DROP_TIMEOUT_S =~ /^[1-9][0-9]*$/ && $DROP_TIMEOUT_S <= 300;

my $TARGET_ROUNDS = $ENV{PGRAC_T485_TARGET_ROUNDS} // 2;
die "invalid PGRAC_T485_TARGET_ROUNDS: $TARGET_ROUNDS"
  unless $TARGET_ROUNDS =~ /^[1-9][0-9]*$/ && $TARGET_ROUNDS <= 8;

my $MAX_PROBES = $ENV{PGRAC_T485_MAX_PROBES} // 32;
die "invalid PGRAC_T485_MAX_PROBES: $MAX_PROBES"
  unless $MAX_PROBES =~ /^[1-9][0-9]*$/ && $MAX_PROBES <= 128;

my $PROBE_SQL_TIMEOUT_S           = 60;
my $STATE_SQL_TIMEOUT_S           = 30;
my $CANARY_VERIFY_TIMEOUT_S       = 30;
my $ARMED_START_CONNECT_TIMEOUT_S = 60;
my $ARMED_START_SQL_TIMEOUT_S     = 60;
my $ARMED_START_BUDGET_S          = 180;
my $ARMED_STOP_BUDGET_S           = 120;
my $LOG_WAIT_S                    = 5;
my $PCM_SETTLE_S                  = 10;
# Asynchronous DROP_WORK scans 128 GRD slots per checkpointer tick
# (ko_drop_work_local_scan) paced at 100ms while pi_pending is active
# (checkpointer.c), plus up to 1000ms for the initial idle wakeup before
# promotion.  Under ClusterPRE2's 16MB shared_buffers (2048 GRD slots),
# nominal drain is ~1.0s + 16 * 0.1s = 2.6s; 15s (~5.7x headroom) bounds
# physical unlink and 4-node scheduling jitter without masking real stalls.
my $DROP_DRAIN_POLL_INTERVAL_S    = 0.10;
my $DROP_DRAIN_PROMOTE_MIN_S      = 1.5;
my $DROP_DRAIN_TIMEOUT_S          = 15;
my $PRE2_DIR                      = "$FindBin::RealBin/../pre2";

my $LMS_INJ_POINT = 'cluster-lms-data-dispatch';
my $cluster;
my $node0;

END
{
	if (defined($cluster) && $cluster->{running})
	{
		local $?;
		eval { immediate_stop_cluster($cluster, [$cluster->nodes]) };
	}
}

sub log_size
{
	my ($node) = @_;
	my $sz = -s $node->logfile;
	return defined($sz) ? $sz : 0;
}

sub read_log_since
{
	my ($node, $offset) = @_;
	my $path = $node->logfile;
	return '' unless -f $path;
	open(my $fh, '<', $path) or die "open $path: $!";
	binmode($fh);
	my $size = -s $fh;
	$size = 0 unless defined($size);
	$offset = 0 if !defined($offset) || $offset < 0;
	if ($offset > $size)
	{
		close($fh);
		return '';
	}
	seek($fh, $offset, 0) or die "seek $path to $offset: $!";
	local $/ = undef;
	my $data = <$fh>;
	close($fh) or die "close $path: $!";
	return defined($data) ? $data : '';
}

sub wait_log_since
{
	my ($node, $offset, $pattern, $seconds) = @_;
	my $deadline = clock_gettime(CLOCK_MONOTONIC) + $seconds;
	my $chunk = '';
	while (1)
	{
		$chunk = read_log_since($node, $offset);
		return $chunk if $chunk =~ $pattern;
		last if clock_gettime(CLOCK_MONOTONIC) >= $deadline;
		sleep(0.02);
	}
	return $chunk;
}

sub log_tail_excerpt
{
	my ($text, $max_lines) = @_;
	$max_lines //= 12;
	return '(empty)' unless defined($text) && length($text);
	my @lines = split /\n/, $text;
	if (@lines > $max_lines)
	{
		@lines = @lines[-$max_lines .. -1];
	}
	return join(' || ', @lines);
}

# Parse a PostgreSQL log timestamp ('YYYY-MM-DD HH:MM:SS[.fff...]') into a
# monotonic-for-interval floating-point epoch value so midnight rollovers never
# produce negative deltas.
sub parse_pg_log_ts
{
	my ($ts) = @_;
	return undef
	  unless defined($ts)
	  && $ts =~ /^(\d{4})-(\d{2})-(\d{2}) (\d{2}):(\d{2}):(\d{2})(?:\.(\d+))?$/;
	my ($yr, $mo, $dy, $hr, $mn, $sc, $frac_str) = ($1, $2, $3, $4, $5, $6, $7);
	my $frac = defined($frac_str) ? (("0.$frac_str") + 0.0) : 0.0;
	return timegm($sc, $mn, $hr, $dy, $mo - 1, $yr) + $frac;
}

sub backend_type_pids
{
	my ($node, $backend_type) = @_;
	my $raw = $node->safe_psql(
		'postgres',
		"SELECT pid FROM pg_stat_activity "
		  . "WHERE backend_type = '$backend_type' ORDER BY pid",
		timeout => $STATE_SQL_TIMEOUT_S);
	my @pids = map { $_ + 0 } grep { /^[1-9][0-9]*$/ } split /\n/, ($raw // '');
	return @pids;
}

sub format_drop_pending_diag
{
	my ($state) = @_;
	return '(state unavailable)' unless ref($state) eq 'HASH';
	my @parts;
	for my $k (sort grep { index($_, 'ko.drop_pending_') == 0 } keys %$state)
	{
		(my $short = $k) =~ s/^ko\.drop_pending_//;
		push @parts, "$short=" . ($state->{$k} // '(undef)');
	}
	return @parts ? join(' ', @parts) : '(no ko.drop_pending_* keys)';
}

# Bounded wait for origin checkpointer asynchronous DROP_WORK to drain
# ko.drop_pending_locator back to undef.  If drop_pending_locator is observed
# populated, return once two consecutive polls observe it cleared.  If it has
# not been observed populated yet, keep polling across at least one full idle
# checkpointer wakeup cycle ($DROP_DRAIN_PROMOTE_MIN_S > 1.0s) so an unpromoted
# native_incoming item cannot be mistaken for an already-drained DROP_WORK.
sub wait_ko_drop_pending_drained
{
	my ($node, $timeout_s) = @_;
	my $started      = clock_gettime(CLOCK_MONOTONIC);
	my $deadline     = $started + $timeout_s;
	my $polls        = 0;
	my $seen_pending = 0;
	my $clean_hits   = 0;
	my $last_locator;
	my ($last_st, $last_err) = (undef, '');

	while (1)
	{
		$polls++;
		my ($st, $err) = safe_cluster_state_map($node, 'ko', 'lms', 'pcm');
		my $elapsed = clock_gettime(CLOCK_MONOTONIC) - $started;
		if (!defined($st))
		{
			return {
				drained      => 0,
				error        => $err,
				state        => $last_st,
				elapsed      => $elapsed,
				polls        => $polls,
				seen_pending => $seen_pending,
				last_locator => $last_locator,
			};
		}
		$last_st  = $st;
		$last_err = '';
		if (defined($st->{'ko.drop_pending_locator'}))
		{
			$seen_pending = 1;
			$last_locator = $st->{'ko.drop_pending_locator'};
			$clean_hits   = 0;
		}
		else
		{
			$clean_hits++;
			if ($clean_hits >= 2 && ($seen_pending || $elapsed >= $DROP_DRAIN_PROMOTE_MIN_S))
			{
				return {
					drained      => 1,
					error        => '',
					state        => $st,
					elapsed      => $elapsed,
					polls        => $polls,
					seen_pending => $seen_pending,
					last_locator => $last_locator,
				};
			}
		}
		last if clock_gettime(CLOCK_MONOTONIC) >= $deadline;
		sleep($DROP_DRAIN_POLL_INTERVAL_S);
	}

	return {
		drained      => 0,
		error        => $last_err,
		state        => $last_st,
		elapsed      => clock_gettime(CLOCK_MONOTONIC) - $started,
		polls        => $polls,
		seen_pending => $seen_pending,
		last_locator => $last_locator,
	};
}

sub cluster_state_map
{
	my ($node, @categories) = @_;
	my $in_list = join(', ', map { "'$_'" } @categories);
	my $raw = $node->safe_psql(
		'postgres',
		"SELECT category || '|' || key || '|' || value "
		  . "FROM pg_cluster_state "
		  . "WHERE category IN ($in_list) "
		  . "ORDER BY category, key",
		timeout => $STATE_SQL_TIMEOUT_S);
	my %map;
	for my $line (split /\n/, $raw)
	{
		next unless length($line);
		my ($cat, $key, $val) = split /\|/, $line, 3;
		next unless defined($cat) && defined($key) && defined($val);
		$map{"$cat.$key"} = $val;
	}
	return \%map;
}

sub safe_cluster_state_map
{
	my ($node, @categories) = @_;
	my $map;
	my $ok = eval {
		$map = cluster_state_map($node, @categories);
		1;
	};
	my $err = $ok ? '' : ($@ // 'unknown error');
	chomp($err);
	return ($map, $err);
}

sub sum_prefix_counters
{
	my ($map, $prefix, $exclude_ref) = @_;
	my $total = 0;
	for my $k (keys %$map)
	{
		next unless index($k, $prefix) == 0 && $k =~ /_count$/;
		next if defined($exclude_ref) && $exclude_ref->{$k};
		my $v = $map->{$k};
		die "non-numeric counter $k=$v" unless defined($v) && $v =~ /^-?[0-9]+$/;
		$total += $v;
	}
	return $total;
}

sub require_int_metric
{
	my ($map, $key) = @_;
	die "missing pg_cluster_state metric $key" unless exists $map->{$key};
	my $v = $map->{$key};
	die "non-numeric pg_cluster_state metric $key=$v" unless $v =~ /^-?[0-9]+$/;
	return $v + 0;
}

sub format_metric_delta
{
	my ($before, $after, $after_err, $key) = @_;
	return "(unavailable: $after_err)" unless defined($after);
	return "(missing $key)" unless exists($before->{$key}) && exists($after->{$key});
	my $b = $before->{$key};
	my $a = $after->{$key};
	return "(non-numeric $b->$a)" unless $b =~ /^-?[0-9]+$/ && $a =~ /^-?[0-9]+$/;
	return sprintf('%d (%d->%d)', $a - $b, $b, $a);
}

sub run_bounded_drop
{
	my ($node, $table, $timeout_s) = @_;
	my $psql_bin = (defined($ENV{PGRAC_PRE2_BINDIR}) && -x "$ENV{PGRAC_PRE2_BINDIR}/psql")
	  ? "$ENV{PGRAC_PRE2_BINDIR}/psql"
	  : $node->installed_command('psql');
	my @cmd = (
		$psql_bin,
		'-X', '-qAt',
		'-v', 'ON_ERROR_STOP=1',
		'-v', 'VERBOSITY=verbose',
		'-d', $node->connstr('postgres'),
		'-c', "DROP TABLE $table;",
	);
	my ($stdout, $stderr) = ('', '');
	my $started = clock_gettime(CLOCK_MONOTONIC);
	my $timed_out = 0;
	my $run_ok = 0;
	my $wait_status = 0;
	my $eval_ok = eval {
		$run_ok = run(\@cmd, '>', \$stdout, '2>', \$stderr, timeout($timeout_s));
		$wait_status = $?;
		1;
	};
	my $err = $@ // '';
	my $elapsed = clock_gettime(CLOCK_MONOTONIC) - $started;
	if (!$eval_ok)
	{
		$timed_out = 1 if $err =~ /timeout/i;
		return {
			completed => 0,
			timed_out => $timed_out,
			rc        => -1,
			signal    => 0,
			elapsed   => $elapsed,
			stdout    => $stdout,
			stderr    => $stderr,
			error     => $err,
		};
	}
	return {
		completed => 1,
		timed_out => 0,
		rc        => ($wait_status >> 8),
		signal    => ($wait_status & 127),
		run_ok    => $run_ok ? 1 : 0,
		elapsed   => $elapsed,
		stdout    => $stdout,
		stderr    => $stderr,
		error     => '',
	};
}

sub wait_pcm_idle
{
	my ($node, $seconds) = @_;
	my @zero_keys = (
		'pcm.resource_x_invalid_debt_count',
		'pcm.resource_x_active_debt_count',
		'pcm.resource_x_local_owner_debt_count',
		'pcm.resource_x_evicting_debt_count',
		'pcm.pcm_grd_wait_refcount',
		'pcm.pcm_grd_transport_refcount',
	);
	my $deadline = clock_gettime(CLOCK_MONOTONIC) + $seconds;
	my $snap;
	while (1)
	{
		$snap = cluster_state_map($node, 'pcm');
		my $dirty = grep { require_int_metric($snap, $_) != 0 } @zero_keys;
		return $snap unless $dirty;
		last if clock_gettime(CLOCK_MONOTONIC) >= $deadline;
		sleep(0.05);
	}
	return $snap;
}

sub injection_state
{
	my ($node, $point) = @_;
	return $node->safe_psql(
		'postgres',
		"SELECT fault_type || '|' || param "
		  . "FROM pg_stat_cluster_injections "
		  . "WHERE name = '$point'",
		timeout => $STATE_SQL_TIMEOUT_S);
}

sub bump_canary_on_writer
{
	my ($writer) = @_;
	my $val = $writer->safe_psql(
		'postgres',
		'UPDATE t485_lms_arm_canary SET v = v + 1 WHERE id = 1 RETURNING v',
		timeout => $PROBE_SQL_TIMEOUT_S);
	die "unexpected canary UPDATE output: [" . ($val // '<undef>') . "]"
	  unless defined($val) && $val =~ /^[1-9][0-9]*$/;
	return $val + 0;
}

sub timed_canary_read
{
	my ($reader) = @_;
	my $out = $reader->safe_psql(
		'postgres',
		'SELECT t485_timed_canary_read()',
		timeout => $PROBE_SQL_TIMEOUT_S);
	die "unexpected canary read output: [" . ($out // '<undef>') . "]"
	  unless defined($out) && $out =~ /^([0-9]+)\|([0-9]+(?:\.[0-9]+)?)$/;
	return ($1 + 0, $2 + 0.0);
}

# Verify via a real cross-node canary read on node0 (of a fresh row updated on
# node1, creating zero dirty page or PI on node0) whether node0's LmsMain
# actively executes cluster-lms-data-dispatch:sleep:<sleep_us> or has disarmed.
sub verify_canary_lms_probe
{
	my ($n0, $n1, $sleep_us, $expect_armed, $timeout_s) = @_;
	my $min_armed_ms  = ($sleep_us / 1000.0) * 0.85;
	my $max_fast_ms   = ($sleep_us / 1000.0) * 0.50;
	my $check_fast_ms = ($sleep_us >= 50_000) ? 1 : 0;

	my $deadline = clock_gettime(CLOCK_MONOTONIC) + $timeout_s;
	my $attempts = 0;
	my ($last_seen_v, $last_ms, $last_disp_delta, $expected_v) = (-1, -1.0, 0, -1);
	while (1)
	{
		$attempts++;
		$expected_v = bump_canary_on_writer($n1);
		my $disp_before = require_int_metric(cluster_state_map($n0, 'lms'),
			'lms.lms_data_dispatch_count');
		my ($seen_v, $elapsed_ms) = timed_canary_read($n0);
		my $disp_after = require_int_metric(cluster_state_map($n0, 'lms'),
			'lms.lms_data_dispatch_count');
		my $disp_delta = $disp_after - $disp_before;
		($last_seen_v, $last_ms, $last_disp_delta) = ($seen_v, $elapsed_ms, $disp_delta);

		my $timing_ok = $expect_armed
		  ? ($elapsed_ms >= $min_armed_ms)
		  : (!$check_fast_ms || $elapsed_ms < $max_fast_ms);
		if ($seen_v == $expected_v && $disp_delta >= 1 && $timing_ok)
		{
			return {
				ok         => 1,
				attempts   => $attempts,
				disp_delta => $disp_delta,
				elapsed_ms => $elapsed_ms,
				seen_v     => $seen_v,
			};
		}
		last if clock_gettime(CLOCK_MONOTONIC) >= $deadline;
	}

	return {
		ok     => 0,
		stage  => $expect_armed ? 'canary_armed_hit' : 'canary_disarmed_fast',
		detail => sprintf(
			'attempts=%d expected_v=%d seen_v=%d disp_delta=%d elapsed_ms=%.3f bound_ms=%.3f',
			$attempts, $expected_v, $last_seen_v, $last_disp_delta, $last_ms,
			$expect_armed ? $min_armed_ms : $max_fast_ms),
	};
}

# Stop the 4-node PRE2 cluster cleanly, rewrite node0's local postgresql.conf
# with the requested cluster.injection_points value, and perform a same-DATA
# restart_cluster (PGC_POSTMASTER reads local postgresql.conf).
sub restart_with_node0_lms_injection
{
	my ($cl, $n0, $spec, $arming, $currently_armed) = @_;
	my $stop_ok = eval {
		local $ENV{PGRAC_PRE2_STOP_BUDGET} = $ARMED_STOP_BUDGET_S
		  if $currently_armed;
		$cl->stop_cluster;
		1;
	};
	if (!$stop_ok)
	{
		my $err = $@ // 'unknown stop_cluster error';
		chomp($err);
		return { ok => 0, stage => 'stop_cluster', detail => $err };
	}

	$n0->append_conf('postgresql.conf', "cluster.injection_points = '$spec'\n");

	my $restart_ok = eval {
		local $ENV{PGRAC_PRE2_CONNECT_TIMEOUT} = $ARMED_START_CONNECT_TIMEOUT_S
		  if $arming;
		local $ENV{PGRAC_PRE2_SQL_TIMEOUT} = $ARMED_START_SQL_TIMEOUT_S
		  if $arming;
		local $ENV{PGRAC_PRE2_START_BUDGET} = $ARMED_START_BUDGET_S
		  if $arming;
		local $ENV{PGRAC_PRE2_OPEN_BUDGET} = $ARMED_START_BUDGET_S
		  if $arming;
		$cl->restart_cluster;
		1;
	};
	if (!$restart_ok)
	{
		my $err = $@ // 'unknown restart_cluster error';
		chomp($err);
		return { ok => 0, stage => 'restart_cluster', detail => $err };
	}

	return { ok => 1 };
}

# Stop all members immediately via the exact PRE2 BlackBox / CohortEntry
# adapter (honoring PGRAC_PRE2_BINDIR and local-cohort-v1 nsenter namespaces).
# Fall back per-node to stop('immediate', fail_ok => 1) so a teardown error on
# one node can never BAIL_OUT or skip stopping the other node.
sub immediate_stop_cluster
{
	my ($cluster, $nodes_ref) = @_;
	my @members = @$nodes_ref;
	my %stopped_by_id;

	my $py_helper = <<'PY';
import json
import os
from pathlib import Path
import shutil
import sys

pre2_dir = sys.argv[1]
sys.path.insert(0, pre2_dir)
from blackbox import BlackBox

layout = json.load(sys.stdin)
bindir = os.environ.get('PGRAC_PRE2_BINDIR')
if not bindir:
    pg_ctl = shutil.which('pg_ctl')
    if not pg_ctl:
        raise RuntimeError('pg_ctl is unavailable for immediate stop')
    bindir = str(Path(pg_ctl).parent)

profile_path = os.environ.get('PGRAC_PRE2_ENTRY_FILE')
profile = json.loads(Path(profile_path).read_text()) if profile_path else None
driver_class = BlackBox
if profile and profile.get('fixture', {}).get('kind') == 'local-cohort-v1':
    from cohort_entry import CohortEntry
    driver_class = CohortEntry

driver = driver_class(layout, bindir, profile)
driver.phase_budget(45.0)
results = []
for node in layout.get('nodes', []):
    entry = {'id': node['id'], 'stopped': False, 'rc': -1, 'error': ''}
    try:
        res = driver.command(
            'pg_ctl',
            ['stop', '-D', node['data_dir'], '-m', 'immediate', '-w', '-t', '10'],
            check=False,
            seconds=15,
        )
        entry['rc'] = res.returncode
        entry['stopped'] = (res.returncode == 0) or driver.is_stopped(node)
        if not entry['stopped']:
            entry['error'] = (res.stderr or res.stdout or '').strip()
    except Exception as exc:
        entry['error'] = str(exc)
    results.append(entry)

print(json.dumps({'results': results}))
PY

	my $layout_json = encode_json($cluster->{layout});
	my ($py_out, $py_err) = ('', '');
	my $py_ok = eval {
		run(
			[$ENV{PYTHON} // 'python3', '-c', $py_helper, $PRE2_DIR],
			'<',  \$layout_json,
			'>',  \$py_out,
			'2>', \$py_err,
			timeout(50));
	};
	my $py_eval_err = $@ // '';
	if ($py_ok && length($py_out))
	{
		my $decoded = eval { decode_json($py_out) };
		if (ref($decoded) eq 'HASH' && ref($decoded->{results}) eq 'ARRAY')
		{
			for my $entry (@{$decoded->{results}})
			{
				my $id = $entry->{id};
				next unless defined($id) && $id >= 0 && $id < @members;
				if ($entry->{stopped})
				{
					$stopped_by_id{$id} = 1;
					$members[$id]->_update_pid(0);
				}
				else
				{
					diag(sprintf(
						'PRE2 adapter immediate stop for node%d returned rc=%d err=%s',
						$id, $entry->{rc} // -1, $entry->{error} // ''));
				}
			}
		}
		else
		{
			diag("PRE2 adapter immediate stop returned invalid JSON: $py_out (err=$py_err)");
		}
	}
	else
	{
		diag("PRE2 adapter immediate stop helper failed (err=$py_eval_err stderr=$py_err)");
	}

	for my $idx (0 .. $#members)
	{
		next if $stopped_by_id{$idx};
		my $fallback_ok = eval {
			local $ENV{PATH} = (defined($ENV{PGRAC_PRE2_BINDIR}) && -d $ENV{PGRAC_PRE2_BINDIR})
			  ? "$ENV{PGRAC_PRE2_BINDIR}:$ENV{PATH}"
			  : $ENV{PATH};
			$members[$idx]->stop('immediate', fail_ok => 1);
		};
		my $fb_err = $@ // '';
		diag("fallback immediate stop for node$idx failed: $fb_err")
		  unless $fallback_ok;
	}
	$cluster->{running} = 0;
}

$cluster = PostgreSQL::Test::ClusterPRE2->new_cluster(
	'drop_self_master_settled_s',
	# Semantic OPEN requires four members; only node0 and node1 act on probe
	# tables while node2 and node3 stay online as idle cluster peers.
	nodes               => 4,
	blackbox            => 1,
	required_operations => [],
	extra_conf          => [
		'autovacuum = off',
		'bgwriter_delay = 10000',
		"checkpoint_timeout = '30min'",
		'log_error_verbosity = verbose',
		'cluster.lms_workers = 1',
		'cluster.trace_block_io = on',
		'cluster.trace_tx_identity = on',
		'cluster.trace_normal_stop = on',
	],
);

my @nodes = $cluster->nodes;
($node0, my $node1) = @nodes[0, 1];

# Start with cluster-lms-data-dispatch disarmed on all nodes so shared_start
# cold-catalog probes and probe-table discovery never hit injected DATA sleeps.
$cluster->start_cluster;

# Verify cluster topology, Resource-X openness, and disarmed startup state.
for my $idx (0 .. $#nodes)
{
	my $n = $nodes[$idx];
	my $guc_check = $n->safe_psql(
		'postgres',
		q{SELECT current_setting('cluster.shared_config') || '|' ||
			current_setting('cluster.shared_catalog') || '|' ||
			current_setting('cluster.lms_workers') || '|' ||
			current_setting('cluster.trace_block_io') || '|' ||
			current_setting('cluster.trace_tx_identity')},
		timeout => $STATE_SQL_TIMEOUT_S);
	is($guc_check, 'on|on|1|on|on',
		"node$idx runs shared_config/shared_catalog with lms_workers=1 and required traces");

	my $gate = $n->safe_psql(
		'postgres',
		q{SELECT value FROM pg_cluster_state
		  WHERE category = 'pcm' AND key = 'resource_x_gate_phase'},
		timeout => $STATE_SQL_TIMEOUT_S);
	is($gate, 'open', "node$idx Resource-X gate is open");

	my $inj = injection_state($n, $LMS_INJ_POINT);
	is($inj, 'none|0', "node$idx starts with $LMS_INJ_POINT disarmed");
}

# Create and warm the lightweight canary table and server-side timing helper
# while disarmed so later dynamic arm/disarm verification touches only one hot
# heap block and zero cold catalog pages.
$node1->safe_psql(
	'postgres',
	q{CREATE TABLE t485_lms_arm_canary (id integer, v integer);
	  INSERT INTO t485_lms_arm_canary VALUES (1, 1);
	  CREATE FUNCTION t485_timed_canary_read() RETURNS text
	  LANGUAGE plpgsql AS $$
	  DECLARE
	      t0 timestamptz := clock_timestamp();
	      val integer;
	      dt_ms double precision;
	  BEGIN
	      SELECT v INTO val FROM t485_lms_arm_canary WHERE id = 1;
	      dt_ms := extract(epoch FROM (clock_timestamp() - t0)) * 1000.0;
	      RETURN coalesce(val::text, '') || '|' || dt_ms::text;
	  END;
	  $$;},
	timeout => $PROBE_SQL_TIMEOUT_S);
{
	my ($warm_v, $warm_ms) = timed_canary_read($node0);
	is($warm_v, 1,
		sprintf('warmed canary read on node0 saw initial row while disarmed (%.3fms)', $warm_ms));
}

# Phase 1 (disarmed): discover TARGET_ROUNDS empty shared tables whose SPACE/0
# hashes to master=0 at full speed.  cluster_gcs_lookup_master() hashes the
# static BufferTag modulo the declared four-node set, so master=0 persists
# across same-DATA restart_cluster.
my @target_tables;
my $probe_idx = 0;
while (scalar(@target_tables) < $TARGET_ROUNDS && $probe_idx < $MAX_PROBES)
{
	$probe_idx++;
	my $tbl = sprintf('drop_settled_s_probe_%02d', $probe_idx);
	my $discover_log_off = log_size($node0);

	# Fixed-width integer columns avoid TOAST side-relations so DROP TABLE
	# issues exactly one committed-discard KO barrier for this relation.
	$node1->safe_psql('postgres', "CREATE TABLE $tbl (id integer, val integer)",
		timeout => $PROBE_SQL_TIMEOUT_S);
	my $rel_info = $node1->safe_psql(
		'postgres',
		"SELECT CASE WHEN c.reltablespace = 0 THEN 1663 ELSE c.reltablespace END || '|' || "
		  . "d.oid || '|' || pg_relation_filenode(c.oid) || '|' || c.reltoastrelid "
		  . "FROM pg_class c, pg_database d "
		  . "WHERE c.relname = '$tbl' AND d.datname = current_database()",
		timeout => $STATE_SQL_TIMEOUT_S);
	my ($spc, $db, $rel, $toast) = split /\|/, $rel_info;
	BAIL_OUT("failed to resolve relation locator for $tbl: $rel_info")
	  unless defined($toast)
	  && $spc =~ /^[1-9][0-9]*$/
	  && $db =~ /^[1-9][0-9]*$/
	  && $rel =~ /^[1-9][0-9]*$/
	  && $toast eq '0';

	my $space_tag = "$spc/$db/$rel/4/0";
	my $tag_re = qr/\Q$space_tag\E/;

	$node0->safe_psql('postgres', "VACUUM $tbl", timeout => $PROBE_SQL_TIMEOUT_S);

	my $dec_re = qr/BLOCK_IO event=READ_SOURCE phase=DECISION [^\n]*\bnode=0\b[^\n]*\bpid=(\d+)\b[^\n]*\btag=$tag_re\b[^\n]*\bsource=(\d+)\b[^\n]*\bmaster=(\d+)\b[^\n]*\brequest=(\d+)\b[^\n]*\bdurable=1\b/;
	my $discover_log = wait_log_since($node0, $discover_log_off, $dec_re, $LOG_WAIT_S);
	if ($discover_log !~ $dec_re)
	{
		diag("discovery probe $tbl ($space_tag): VACUUM on node0 did not emit durable BLOCK_IO READ_SOURCE DECISION; skipping");
		next;
	}
	my $master_node = $3;
	if ($master_node ne '0')
	{
		note("discovery probe $tbl ($space_tag): SPACE/0 master=$master_node (want 0), continuing search");
		next;
	}

	note("discovered target table $tbl ($space_tag, master=0) in $probe_idx probes");
	push @target_tables, { tbl => $tbl, space_tag => $space_tag };
}

is(scalar(@target_tables), $TARGET_ROUNDS,
	"discovered $TARGET_ROUNDS independent SPACE/0 self-master (master=0) probe tables within $MAX_PROBES probes");

my $rounds_done = 0;
my $drop_hung = 0;
my $currently_armed = 0;
my $n0_sinval_pid = 0;

# Phase 2: arm node0 via normal stop -> local postgresql.conf -> same-DATA
# restart_cluster (PGC_POSTMASTER reads local postgresql.conf under PRE2).
# Both DROP rounds share this single armed window without toggling in between.
if (scalar(@target_tables) == $TARGET_ROUNDS)
{
	my $armed_spec = "$LMS_INJ_POINT:sleep:$LMS_SLEEP_US";
	my $arm_restart = restart_with_node0_lms_injection($cluster, $node0, $armed_spec, 1, 0);
	ok($arm_restart->{ok},
		$arm_restart->{ok}
		  ? "armed node0 $armed_spec via normal stop + local postgresql.conf + same-DATA restart_cluster"
		  : "arm node0 $armed_spec via restart_cluster failed at $arm_restart->{stage}: $arm_restart->{detail}");

	if (!$arm_restart->{ok})
	{
		$drop_hung = 1;
	}
	else
	{
		$currently_armed = 1;

		my $shown_guc = $node0->safe_psql('postgres', 'SHOW cluster.injection_points',
			timeout => $STATE_SQL_TIMEOUT_S);
		is($shown_guc, $armed_spec,
			"node0 SHOW cluster.injection_points reports armed value $armed_spec after restart");
		is(injection_state($node0, $LMS_INJ_POINT), "sleep|$LMS_SLEEP_US",
			"node0 pg_stat_cluster_injections reports sleep|$LMS_SLEEP_US after restart");
		for my $idx (1 .. $#nodes)
		{
			is(injection_state($nodes[$idx], $LMS_INJ_POINT), 'none|0',
				"node$idx keeps $LMS_INJ_POINT disarmed after armed restart");
		}
		for my $idx (0 .. $#nodes)
		{
			my $gate = $nodes[$idx]->safe_psql(
				'postgres',
				q{SELECT value FROM pg_cluster_state
				  WHERE category = 'pcm' AND key = 'resource_x_gate_phase'},
				timeout => $STATE_SQL_TIMEOUT_S);
			is($gate, 'open', "node$idx Resource-X gate is open after armed restart");
		}

		my $arm_probe = eval {
			verify_canary_lms_probe($node0, $node1, $LMS_SLEEP_US, 1, $CANARY_VERIFY_TIMEOUT_S);
		};
		if (!$arm_probe)
		{
			my $err = $@ // 'unknown error';
			chomp($err);
			$arm_probe = { ok => 0, stage => 'exception', detail => $err };
		}
		ok($arm_probe->{ok},
			$arm_probe->{ok}
			  ? sprintf(
				"verified node0 LmsMain actively delays DATA plane via canary hit (attempts=%d disp_delta=%d probe_ms=%.3f)",
				$arm_probe->{attempts}, $arm_probe->{disp_delta}, $arm_probe->{elapsed_ms})
			  : "verify armed node0 $LMS_INJ_POINT canary probe failed at $arm_probe->{stage}: $arm_probe->{detail}");
		if (!$arm_probe->{ok})
		{
			$drop_hung = 1;
		}
		else
		{
			my @n0_sinval_pids = backend_type_pids($node0, 'sinval broadcaster');
			is(scalar(@n0_sinval_pids), 1,
				'node0 has exactly one live sinval broadcaster (KO peer executor) process after armed restart');
			if (scalar(@n0_sinval_pids) == 1)
			{
				$n0_sinval_pid = $n0_sinval_pids[0];
				note("node0 armed sinval broadcaster (KO peer executor) pid=$n0_sinval_pid");
			}
			else
			{
				diag('node0 sinval broadcaster PID query returned: [' . join(',', @n0_sinval_pids) . ']');
				$drop_hung = 1;
			}
		}
	}
}
else
{
	$drop_hung = 1;
}

# Phase 3: run all target rounds within the single armed window.
for my $target (@target_tables)
{
	last if $drop_hung;

	my $tbl = $target->{tbl};
	my $space_tag = $target->{space_tag};
	my $tag_re = qr/\Q$space_tag\E/;
	my $round_num = $rounds_done + 1;
	my $round_label = "round $round_num ($tbl tag=$space_tag)";
	my $probe_log_off = log_size($node0);

	# 1) After same-DATA restart, shared buffers are cold.  node0 runs VACUUM
	#    on the empty shared table; heap_vacuum_rel() unconditionally reads
	#    SPACE/0 with BUFFER_LOCK_SHARE (PCM_STATE_S) via
	#    cluster_space_relation_get_identity(), without writing heap pages or
	#    scheduling background cleanout X acquisitions on SPACE/0.
	$node0->safe_psql('postgres', "VACUUM $tbl", timeout => $PROBE_SQL_TIMEOUT_S);

	my $dec_re = qr/BLOCK_IO event=READ_SOURCE phase=DECISION [^\n]*\bnode=0\b[^\n]*\bpid=(\d+)\b[^\n]*\btag=$tag_re\b[^\n]*\bsource=(\d+)\b[^\n]*\bmaster=(\d+)\b[^\n]*\brequest=(\d+)\b[^\n]*\bdurable=1\b/;
	my $probe_log = wait_log_since($node0, $probe_log_off, $dec_re, $LOG_WAIT_S);
	my $has_dec = ($probe_log =~ $dec_re) ? 1 : 0;
	my ($vac_pid, $s_source, $master_node, $s_req_seq) = $has_dec ? ($1, $2, $3, $4) : ('', '', '', '');

	like($probe_log, $dec_re,
		"$round_label: node0 VACUUM emitted durable BLOCK_IO READ_SOURCE DECISION with master=0 (pid=$vac_pid source=$s_source request=$s_req_seq)");
	is($master_node, '0',
		"$round_label: node0 is self-master of SPACE/0 (master=0)");
	if (!$has_dec || $master_node ne '0')
	{
		diag("$round_label: missing self-master BLOCK_IO READ_SOURCE DECISION after armed restart");
		$drop_hung = 1;
		last;
	}

	# 2) Confirm the VACUUM backend flushed its committed S-read ownership edge
	#    for SPACE/0 (cluster_pcm_own_commit_read -> PCM_FLAG_EDGES ",read").
	my $edge_re = qr/PCM_FLAG_EDGES node=0 pid=\Q$vac_pid\E [^\n]*\b\Q$space_tag\E,\d+,\d+,\d+,1,0,\d+,read\b/;
	if ($probe_log !~ $edge_re)
	{
		$probe_log = wait_log_since($node0, $probe_log_off, $edge_re, $LOG_WAIT_S);
	}
	like($probe_log, $edge_re,
		"$round_label: node0 PCM_FLAG_EDGES recorded committed S-read ownership on SPACE/0 (pid=$vac_pid)");
	if ($probe_log !~ $edge_re)
	{
		diag("$round_label: missing PCM_FLAG_EDGES committed read edge for pid=$vac_pid");
		$drop_hung = 1;
		last;
	}

	# 3) Run a second fresh-session VACUUM on node0 (empty backend-local
	#    space_identity_cache, so it must enter ReadBufferWithoutRelcache +
	#    LockBuffer(SHARE) on SPACE/0).  Completing with zero new READ_SOURCE
	#    or X/revoke/clear events directly proves node0 still holds SPACE/0
	#    resident in PCM_STATE_S after the S-acquire round settled.
	my $recheck_off = log_size($node0);
	$node0->safe_psql('postgres', "VACUUM $tbl", timeout => $PROBE_SQL_TIMEOUT_S);
	my $recheck_log = read_log_since($node0, $recheck_off);
	unlike($recheck_log,
		qr/BLOCK_IO event=READ_SOURCE [^\n]*\btag=$tag_re\b/,
		"$round_label: second fresh-session VACUUM on node0 hit resident SPACE/0 S buffer with zero new READ_SOURCE");

	# Re-verify immediately before DROP TABLE that node0 still holds SPACE/0
	# in settled resident-S with no X upgrade, remote revoke, or early clear.
	my $pre_drop_log = read_log_since($node0, $probe_log_off);
	unlike($pre_drop_log,
		qr/BLOCK_IO event=X_(?:REQUEST|INSTALL) [^\n]*\btag=$tag_re\b/,
		"$round_label: node0 never upgraded SPACE/0 to X before DROP");
	unlike($pre_drop_log,
		qr/BLOCK_TO_N_ARRIVAL [^\n]*\btag=$tag_re\b/,
		"$round_label: node0 SPACE/0 S hold was never revoked before DROP");
	unlike($pre_drop_log,
		qr/PGRAC_FAMILY=RESOURCE_X PGRAC_STAGE=clear clear_site=5 [^\n]*\btag=$tag_re\b/,
		"$round_label: settled resident-S round on node0 is still retained before DROP");

	# Confirm node0's KO peer executor (sinval broadcaster) stayed the same
	# live process right before DROP TABLE.
	my @pre_sinval_pids = backend_type_pids($node0, 'sinval broadcaster');
	is(scalar(@pre_sinval_pids) == 1 ? $pre_sinval_pids[0] : 0, $n0_sinval_pid,
		"$round_label: node0 sinval broadcaster PID remained $n0_sinval_pid before DROP");

	# Capture baseline counters and log offsets immediately before DROP TABLE.
	my @before = map { cluster_state_map($_, 'ko', 'lms', 'pcm') } @nodes;
	my @drop_off = map { log_size($_) } @nodes;
	my ($n0_before, $n1_before) = @before[0, 1];
	my ($n0_drop_off, $n1_drop_off) = @drop_off[0, 1];

	for my $idx (0 .. $#nodes)
	{
		is($before[$idx]->{'ko.drop_pending_locator'}, undef,
			"$round_label: node$idx has no drop_pending_locator before DROP");
	}

	# Execute standalone top-level DROP TABLE on node1 under a strict time bound.
	my $drop = run_bounded_drop($node1, $tbl, $DROP_TIMEOUT_S);

	# Sample post-DROP state safely so an unresponsive node never drops diagnostics
	# or skips teardown.
	my (@after, @after_err, @drop_logs);
	for my $idx (0 .. $#nodes)
	{
		my ($snap, $err) = safe_cluster_state_map($nodes[$idx], 'ko', 'lms', 'pcm');
		push @after, $snap;
		push @after_err, $err;
		push @drop_logs, eval { read_log_since($nodes[$idx], $drop_off[$idx]) } // '';
	}
	my ($n0_after, $n1_after) = @after[0, 1];
	my ($n0_after_err, $n1_after_err) = @after_err[0, 1];
	my ($n0_drop_log, $n1_drop_log) = @drop_logs[0, 1];

	if (!$drop->{completed} || $drop->{rc} != 0 || $drop->{signal} != 0)
	{
		$drop_hung = 1;
		my $act = eval {
			$node1->safe_psql(
				'postgres',
				q{SELECT pid || '|' || coalesce(state, '') || '|' ||
					coalesce(wait_event_type, '') || '|' || coalesce(wait_event, '') || '|' ||
					left(coalesce(query, ''), 80)
				  FROM pg_stat_activity
				  WHERE query LIKE '%DROP TABLE%' AND pid <> pg_backend_pid()},
				timeout => 10);
		};
		$act = "(pg_stat_activity query failed: $@)" unless defined($act);

		my $clear5_re = qr/PGRAC_FAMILY=RESOURCE_X PGRAC_STAGE=clear clear_site=5 round_requester=0 round_attempt=\Q$s_req_seq\E [^\n]*\btag=$tag_re\b/;
		my $has_clear5 = ($n0_drop_log =~ $clear5_re) ? 1 : 0;

		diag(sprintf(
			"%s: DROP TABLE did not finish cleanly (completed=%d timed_out=%d rc=%d signal=%d elapsed=%.3fs err=%s stderr=%s)",
			$round_label, $drop->{completed}, $drop->{timed_out}, $drop->{rc},
			$drop->{signal}, $drop->{elapsed}, $drop->{error}, $drop->{stderr}));
		diag("$round_label: node1 pg_stat_activity = [$act]");
		diag(sprintf(
			"%s: node1 ko.ack_received_count delta=%s, ko.drop_pending_locator=%s",
			$round_label,
			format_metric_delta($n1_before, $n1_after, $n1_after_err, 'ko.ack_received_count'),
			defined($n1_after) ? ($n1_after->{'ko.drop_pending_locator'} // '(none)') : "(unavailable: $n1_after_err)"));
		diag(sprintf(
			"%s: node0 lms_data_dispatch_count delta=%s, reclaim_attempt delta=%s, reclaim_refused_pcm_mode_not_n delta=%s, clear_site=5 present=%d",
			$round_label,
			format_metric_delta($n0_before, $n0_after, $n0_after_err, 'lms.lms_data_dispatch_count'),
			format_metric_delta($n0_before, $n0_after, $n0_after_err, 'pcm.pcm_grd_reclaim_attempt_count'),
			format_metric_delta($n0_before, $n0_after, $n0_after_err, 'pcm.pcm_grd_reclaim_refused_pcm_mode_not_n_count'),
			$has_clear5));
		diag("$round_label: node0 drop log tail = " . log_tail_excerpt($n0_drop_log));
		diag("$round_label: node1 drop log tail = " . log_tail_excerpt($n1_drop_log));

		ok(0, "$round_label: DROP TABLE completes within ${DROP_TIMEOUT_S}s without PENDING spin deadlock");
		last;
	}

	my $all_after_ok = (grep { defined($_) } @after) == scalar(@nodes);
	ok($all_after_ok,
		"$round_label: post-DROP pg_cluster_state snapshots succeeded on all nodes");
	if (!$all_after_ok)
	{
		$drop_hung = 1;
		my $errs = join(' ', map { "node$_=[$after_err[$_]]" } 0 .. $#nodes);
		diag("$round_label: post-DROP snapshot errors: $errs");
		last;
	}

	ok($drop->{completed} && $drop->{rc} == 0 && $drop->{signal} == 0 && $drop->{elapsed} < $DROP_TIMEOUT_S,
		sprintf("%s: DROP TABLE completed in %.3fs (< %ds)", $round_label, $drop->{elapsed}, $DROP_TIMEOUT_S));
	is($drop->{stderr}, '', "$round_label: DROP TABLE emitted no stderr");

	# Verify the injected DATA-plane sleep window actually gated this DROP.
	my $min_sleep_s = $LMS_SLEEP_US / 1_000_000.0;
	cmp_ok($drop->{elapsed}, '>=', $min_sleep_s,
		sprintf("%s: DROP elapsed (%.3fs) traversed at least one node0 LMS sleep window (>= %.3fs)",
			$round_label, $drop->{elapsed}, $min_sleep_s));

	# Verify catalog visibility on all nodes after DROP TABLE.
	for my $idx (0 .. $#nodes)
	{
		my $exists = $nodes[$idx]->safe_psql(
			'postgres',
			"SELECT coalesce(to_regclass('$tbl')::text, '')",
			timeout => $STATE_SQL_TIMEOUT_S);
		is($exists, '', "$round_label: $tbl is absent from node$idx catalog");
	}

	# Bounded wait for origin node1's asynchronous checkpointer DROP_WORK to
	# drain ko.drop_pending_locator back to undef before asserting zero
	# residual locator and zero ko.failclosed_count delta across the full
	# DROP_WORK lifecycle.
	my $drain = wait_ko_drop_pending_drained($node1, $DROP_DRAIN_TIMEOUT_S);
	ok($drain->{drained},
		sprintf(
			"%s: node1 asynchronous DROP_WORK drained ko.drop_pending_locator within %ds "
			  . "(elapsed=%.3fs polls=%d seen_pending=%d last_locator=%s)",
			$round_label, $DROP_DRAIN_TIMEOUT_S, $drain->{elapsed}, $drain->{polls},
			$drain->{seen_pending}, $drain->{last_locator} // '(none)'));
	if (!$drain->{drained})
	{
		my $d_st = $drain->{state};
		diag(sprintf(
			"%s: node1 ko.drop_pending_locator drain failed (reason=%s elapsed=%.3fs polls=%d "
			  . "seen_pending=%d last_locator=%s) drop_pending=[%s] ko.failclosed_count delta=%s",
			$round_label,
			length($drain->{error}) ? $drain->{error} : 'timeout',
			$drain->{elapsed}, $drain->{polls}, $drain->{seen_pending},
			$drain->{last_locator} // '(none)',
			format_drop_pending_diag($d_st),
			format_metric_delta($n1_before, $d_st, $drain->{error}, 'ko.failclosed_count')));
		diag("$round_label: node1 drop log tail after drain timeout = "
			  . log_tail_excerpt(eval { read_log_since($node1, $n1_drop_off) } // ''));
	}
	if (defined($drain->{state}))
	{
		$after[1] = $n1_after = $drain->{state};
	}
	$drop_logs[1] = $n1_drop_log = eval { read_log_since($node1, $n1_drop_off) } // $n1_drop_log;

	# Direct per-tag proof that node0 retired its VACUUM settled resident-S
	# round on SPACE/0 via KO phase 2 peer execution (sinval broadcaster ->
	# ko_peer_fence_discard_tick_v4 / ko_peer_fence_local_scan_v3 ->
	# pcm_ko_local_terminal_discard_locked), without relying on node-wide
	# pcm_grd_reclaim_refused_pcm_mode_not_n_count (which unrelated catalog PI
	# retirement and periodic OBJECT_RETIRED GRD scans legitimately bump).
	my $clear5_re = qr/^([0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]+)?)\s+(?:[A-Za-z0-9_+\/:-]+\s+)?\[(\d+)\]\s+DETAIL:\s+PGRAC_FAMILY=RESOURCE_X PGRAC_STAGE=clear clear_site=5 round_requester=0 round_attempt=\Q$s_req_seq\E [^\n]*\btag=$tag_re\b/m;
	if ($n0_drop_log !~ $clear5_re)
	{
		$n0_drop_log = wait_log_since($node0, $n0_drop_off, $clear5_re, $LOG_WAIT_S);
		$drop_logs[0] = $n0_drop_log;
	}
	my ($clear5_ts, $clear5_pid, $clear5_pos) = ('', 0, -1);
	if ($n0_drop_log =~ $clear5_re)
	{
		($clear5_ts, $clear5_pid, $clear5_pos) = ($1, $2 + 0, $-[0]);
	}
	like($n0_drop_log, $clear5_re,
		"$round_label: node0 retired VACUUM settled resident-S round (attempt=$s_req_seq) on SPACE/0 via clear_site=5");
	is($clear5_pid, $n0_sinval_pid,
		"$round_label: node0 clear_site=5 on SPACE/0 was emitted by KO peer executor "
		  . "(sinval broadcaster pid=$n0_sinval_pid, not checkpointer or client backend)");

	my @other_clear5_pids;
	my $any_tag_clear5_re = qr/\[(\d+)\]\s+DETAIL:\s+PGRAC_FAMILY=RESOURCE_X PGRAC_STAGE=clear clear_site=5 [^\n]*\btag=$tag_re\b/;
	while ($n0_drop_log =~ /$any_tag_clear5_re/g)
	{
		my $p = $1 + 0;
		push @other_clear5_pids, $p if $p != $n0_sinval_pid;
	}
	is(scalar(@other_clear5_pids), 0,
		"$round_label: no non-KO process emitted clear_site=5 on SPACE/0 (other_pids="
		  . (@other_clear5_pids ? join(',', @other_clear5_pids) : 'none') . ")");
	unlike($n0_drop_log,
		qr/PI event=PI_RETIRE_HOLDER [^\n]*\btag=$tag_re\b/,
		"$round_label: node0 had no checkpointer PI_RETIRE_HOLDER eviction on SPACE/0");

	# Correlate node1's unconditional X_INSTALL request on SPACE/0 with node0's
	# unconditional BLOCK_TO_N_ARRIVAL revoke for that exact attempt, proving
	# sinval broadcaster emitted clear_site=5 strictly after the remote-X
	# revoke and across the armed DATA-plane sleep window (so KO phase 1
	# eviction deferred retire_evicted_s() while settlement was in flight and
	# KO phase 2 retired resident_s_authorized == 1).
	my $x_install_re = qr/BLOCK_IO event=X_INSTALL [^\n]*\bnode=1\b[^\n]*\btag=$tag_re\b[^\n]*\brequest=(\d+)\b/;
	if ($n1_drop_log !~ $x_install_re)
	{
		$n1_drop_log = wait_log_since($node1, $n1_drop_off, $x_install_re, $LOG_WAIT_S);
		$drop_logs[1] = $n1_drop_log;
	}
	my $x_req_seq = ($n1_drop_log =~ $x_install_re) ? $1 : '';
	like($n1_drop_log, $x_install_re,
		"$round_label: node1 DROP recorded remote-X X_INSTALL on SPACE/0 (request=$x_req_seq)");

	my ($revoke_ts, $revoke_pos) = ('', -1);
	if (length($x_req_seq))
	{
		my $revoke_re = qr/^([0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]+)?)\s+(?:[A-Za-z0-9_+\/:-]+\s+)?\[\d+\]\s+LOG:\s+[^\n]*BLOCK_TO_N_ARRIVAL node=0 tag=$tag_re sender=0 requester=1 attempt=\Q$x_req_seq\E [^\n]*\bstage=ingress result=0\b/m;
		if ($n0_drop_log =~ $revoke_re)
		{
			($revoke_ts, $revoke_pos) = ($1, $-[0]);
		}
		like($n0_drop_log, $revoke_re,
			"$round_label: node0 received BLOCK_TO_N_ARRIVAL revoking SPACE/0 S hold for node1 remote-X attempt=$x_req_seq");
	}
	else
	{
		ok(0, "$round_label: node0 received BLOCK_TO_N_ARRIVAL revoking SPACE/0 S hold (missing node1 X_INSTALL request)");
	}

	my $order_ok = ($revoke_pos >= 0 && $clear5_pos > $revoke_pos) ? 1 : 0;
	ok($order_ok,
		"$round_label: node0 sinval broadcaster emitted clear_site=5 strictly after remote-X BLOCK_TO_N_ARRIVAL "
		  . "(revoke_pos=$revoke_pos clear5_pos=$clear5_pos)");

	my $min_sleep_ms = ($LMS_SLEEP_US / 1000.0) * 0.85;
	my $revoke_epoch = parse_pg_log_ts($revoke_ts);
	my $clear5_epoch = parse_pg_log_ts($clear5_ts);
	my $revoke_to_clear_ms = ($order_ok && defined($revoke_epoch) && defined($clear5_epoch))
	  ? (($clear5_epoch - $revoke_epoch) * 1000.0)
	  : -1.0;
	cmp_ok($revoke_to_clear_ms, '>=', $min_sleep_ms,
		sprintf(
			"%s: node0 SPACE/0 revoke-to-clear_site=5 interval (%.1fms) spanned armed DATA-plane sleep (>= %.1fms)",
			$round_label, $revoke_to_clear_ms, $min_sleep_ms));

	# Record node-wide reclaim counters purely for informational observability
	# (not asserted == 0 because unrelated catalog PI retirement and periodic
	# OBJECT_RETIRED GRD scans legitimately bump them).
	my $n0_reclaim_not_n_delta =
	  require_int_metric($n0_after, 'pcm.pcm_grd_reclaim_refused_pcm_mode_not_n_count')
	  - require_int_metric($n0_before, 'pcm.pcm_grd_reclaim_refused_pcm_mode_not_n_count');
	my $n0_reclaim_attempt_delta =
	  require_int_metric($n0_after, 'pcm.pcm_grd_reclaim_attempt_count')
	  - require_int_metric($n0_before, 'pcm.pcm_grd_reclaim_attempt_count');
	note(sprintf(
		"%s: node0 informational node-wide reclaim_attempt delta=%d, reclaim_refused_pcm_mode_not_n delta=%d",
		$round_label, $n0_reclaim_attempt_delta, $n0_reclaim_not_n_delta));

	# Verify zero protocol/hang markers on any node during DROP TABLE.
	my $bad_log_re = qr/KO_PEER_DRAIN_OWNED|KO_SHARED_COMMITTED_OWNED|DELIVERY_CLEAR_GUARD|PANIC:|FATAL:|Assertion/;
	for my $idx (0 .. $#nodes)
	{
		my $dlog = ($idx == 0) ? $n0_drop_log : $drop_logs[$idx];
		unlike($dlog, $bad_log_re,
			"$round_label: node$idx log has no KO stall, clear-guard, or crash markers");
	}

	# Verify KO counters: node1 recorded one peer DONE ACK per online peer
	# (3 peers in a 4-node PRE2 cluster) and never degraded to native no-op or
	# encountered any discard/failure condition.
	my $expected_peer_acks = scalar(@nodes) - 1;
	my $n1_ack_delta = require_int_metric($n1_after, 'ko.ack_received_count')
	  - require_int_metric($n1_before, 'ko.ack_received_count');
	is($n1_ack_delta, $expected_peer_acks,
		"$round_label: node1 ko.ack_received_count advanced by exactly $expected_peer_acks (all peer DONE ACKs)");

	my $n1_native_delta = require_int_metric($n1_after, 'ko.native_count')
	  - require_int_metric($n1_before, 'ko.native_count');
	is($n1_native_delta, 0,
		"$round_label: node1 ko.native_count unchanged (real cross-node KO barrier ran)");

	for my $idx (0 .. $#nodes)
	{
		my $label = "node$idx";
		my ($bef, $aft) = ($before[$idx], $after[$idx]);
		for my $metric (qw(ko.failclosed_count ko.lockfail_count ko.inbound_full_count
			lms.lms_error_count lms.lms_conn_reset_count))
		{
			my $delta = require_int_metric($aft, $metric) - require_int_metric($bef, $metric);
			is($delta, 0, "$round_label: $label $metric delta is 0");
		}
		# buffer_more and pi_more count normal 128-slot batched continuation
		# passes during a healthy DROP scan; record them via note() and keep
		# all other origin_discard_* reason counters strictly zero.
		my %origin_discard_batch_more = (
			'ko.origin_discard_buffer_more_count' => 1,
			'ko.origin_discard_pi_more_count'     => 1,
		);
		my $od_buf_more_delta =
		  require_int_metric($aft, 'ko.origin_discard_buffer_more_count')
		  - require_int_metric($bef, 'ko.origin_discard_buffer_more_count');
		my $od_pi_more_delta =
		  require_int_metric($aft, 'ko.origin_discard_pi_more_count')
		  - require_int_metric($bef, 'ko.origin_discard_pi_more_count');
		note(sprintf(
			"%s: %s normal batched origin_discard scan deltas: buffer_more=%d, pi_more=%d",
			$round_label, $label, $od_buf_more_delta, $od_pi_more_delta));

		my $od_delta = sum_prefix_counters($aft, 'ko.origin_discard_', \%origin_discard_batch_more)
		  - sum_prefix_counters($bef, 'ko.origin_discard_', \%origin_discard_batch_more);
		is($od_delta, 0,
			"$round_label: $label non-batch ko.origin_discard_*_count delta is 0");

		my $nf_delta = sum_prefix_counters($aft, 'ko.native_failure_')
		  - sum_prefix_counters($bef, 'ko.native_failure_');
		is($nf_delta, 0, "$round_label: $label ko.native_failure_*_count delta is 0");

		is($aft->{'ko.drop_pending_locator'}, undef,
			"$round_label: $label has no residual ko.drop_pending_locator");
	}

	# Verify node0 LMS DATA plane dispatched both the SPACE/0 Acquire(X) request
	# and INSTALL_SETTLEMENT through the armed sleep point during the DROP window.
	my $n0_lms_delta = require_int_metric($n0_after, 'lms.lms_data_dispatch_count')
	  - require_int_metric($n0_before, 'lms.lms_data_dispatch_count');
	cmp_ok($n0_lms_delta, '>=', 2,
		"$round_label: node0 lms.lms_data_dispatch_count advanced ($n0_lms_delta >= 2) through sleep window");

	# Verify all nodes converge to zero active/invalid/owner/evicting/wait/transport PCM debt.
	for my $idx (0 .. $#nodes)
	{
		my $pcm = wait_pcm_idle($nodes[$idx], $PCM_SETTLE_S);
		for my $metric (qw(
			pcm.resource_x_invalid_debt_count
			pcm.resource_x_active_debt_count
			pcm.resource_x_local_owner_debt_count
			pcm.resource_x_evicting_debt_count
			pcm.pcm_grd_wait_refcount
			pcm.pcm_grd_transport_refcount))
		{
			is(require_int_metric($pcm, $metric), 0,
				"$round_label: node$idx $metric converged to 0");
		}
	}

	$rounds_done++;
}

if ($drop_hung)
{
	# An unresolved DROP deadlock holds KO_SHARED_COMMITTED_OWNED / KO_PEER_DRAIN_OWNED
	# and intentionally blocks normal stop; shut down immediately via the PRE2 adapter
	# (with fail_ok fallback) so a failing run exits cleanly without BAIL_OUT.
	immediate_stop_cluster($cluster, \@nodes) if $cluster->{running};
}
else
{
	is($rounds_done, $TARGET_ROUNDS,
		"exercised $TARGET_ROUNDS independent SPACE/0 self-master (master=0) DROP rounds within $MAX_PROBES probes");

	# Phase 4: disarm node0 via normal stop -> local postgresql.conf (:none:0) ->
	# same-DATA restart_cluster under strict default timeouts, assert effective
	# disarmed state on all nodes, then complete the final normal stop.
	my $disarm_spec = "$LMS_INJ_POINT:none:0";
	my $disarm_restart = restart_with_node0_lms_injection(
		$cluster, $node0, $disarm_spec, 0, $currently_armed);
	ok($disarm_restart->{ok},
		$disarm_restart->{ok}
		  ? "disarmed node0 $disarm_spec via normal stop + local postgresql.conf + same-DATA restart_cluster"
		  : "disarm node0 $disarm_spec via restart_cluster failed at $disarm_restart->{stage}: $disarm_restart->{detail}");

	if (!$disarm_restart->{ok})
	{
		immediate_stop_cluster($cluster, \@nodes) if $cluster->{running};
	}
	else
	{
		$currently_armed = 0;

		my $shown_disarmed = $node0->safe_psql('postgres', 'SHOW cluster.injection_points',
			timeout => $STATE_SQL_TIMEOUT_S);
		is($shown_disarmed, $disarm_spec,
			"node0 SHOW cluster.injection_points reports disarmed value $disarm_spec after restart");
		for my $idx (0 .. $#nodes)
		{
			is(injection_state($nodes[$idx], $LMS_INJ_POINT), 'none|0',
				"node$idx has $LMS_INJ_POINT disarmed before final normal stop");
		}

		my $disarm_probe = eval {
			verify_canary_lms_probe($node0, $node1, $LMS_SLEEP_US, 0, $CANARY_VERIFY_TIMEOUT_S);
		};
		if (!$disarm_probe)
		{
			my $err = $@ // 'unknown error';
			chomp($err);
			$disarm_probe = { ok => 0, stage => 'exception', detail => $err };
		}
		ok($disarm_probe->{ok},
			$disarm_probe->{ok}
			  ? sprintf(
				"verified node0 LmsMain disarmed via fast canary read (attempts=%d disp_delta=%d probe_ms=%.3f)",
				$disarm_probe->{attempts}, $disarm_probe->{disp_delta}, $disarm_probe->{elapsed_ms})
			  : "verify disarmed node0 $LMS_INJ_POINT canary probe failed at $disarm_probe->{stage}: $disarm_probe->{detail}");

		my $stopped = eval { $cluster->stop_cluster; 1 };
		ok($stopped, 'four-node normal stop and CLOSED writer evidence pass cleanly');
		diag($@) unless $stopped;

		for my $idx (0 .. $#nodes)
		{
			my $full_log = read_log_since($nodes[$idx], 0);
			unlike($full_log,
				qr/KO_PEER_DRAIN_OWNED|KO_SHARED_COMMITTED_OWNED|DELIVERY_CLEAR_GUARD|PANIC:|Assertion/,
				"node$idx complete log has zero KO drain refusal, clear-guard, PANIC, or Assertion");
			like($full_log, qr/database system is shut down/,
				"node$idx recorded clean shutdown");
		}
	}
}

done_testing();
