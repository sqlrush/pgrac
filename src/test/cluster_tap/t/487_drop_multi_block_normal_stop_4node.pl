#!/usr/bin/env perl
# Copyright (c) 2026, pgrac contributors
# Author: SqlRush <sqlrush@gmail.com>
#
# Four-node deterministic end-to-end test for normal shutdown after a
# multi-block DROP TABLE whose self-mastered GRD entries remain live when
# checkpointer enters the first normal-stop DRAIN module census.
#
# Protocol mechanism exercised using ENABLE_INJECTION deferral seams (no
# cursor-timing windows, no slot probing, no canary/filler eviction setup):
#   1. Start a four-node shared-configuration PRE2 cluster with standard
#      defaults plus cluster.trace_normal_stop=on and verify ENABLE_INJECTION
#      support and initial disarmed state of the two deferral injection points.
#   2. Create a multi-block user table (drop_mb_target, >= 64 MAIN blocks on
#      node3 so multiple self-mastered blocks reside in node3's GRD) and a
#      control table (drop_mb_keep, 16 rows) to verify post-restart durability.
#   3. Arm two scheduling-only deferral points on node3 via normal shutdown ->
#      local postgresql.conf update -> ClusterPRE2::restart_cluster (under
#      shared_config=on, PGC_SIGHUP reloads skip local postgresql.conf, whereas
#      PGC_POSTMASTER startup reads local postgresql.conf so postmaster and its
#      forked LMON and checkpointer children inherit the armed registry):
#        - cluster-pcm-bg-object-retire-skip:skip:0
#            defers background object retirement in checkpointer
#            cluster_pcm_lock_pi_candidates_v1(), LMON
#            cluster_pcm_lock_lmon_reclaim_tick(), and normal-stop pre-DRAIN
#            wait passes without discarding any GRD entry.
#        - cluster-normal-stop-drain-reclaim-skip:skipn:1
#            defers normal-stop DRAIN pre-poll bounded reclaim once after the
#            first DRAIN census returns PENDING, then auto-exhausts to 0 so the
#            native cluster_pcm_lock_reclaim_bounded(128) path takes over and
#            retires every dropped entry.
#      After restart, assert SHOW cluster.injection_points,
#      pg_stat_cluster_injections, inject.armed_count=2, fresh post-restart
#      checkpointer and LMON PIDs, and intact pre-created tables.  Then create
#      an empty table (drop_mb_direct_init) and an empty B-tree index
#      (drop_mb_direct_init_idx) on node3 BEFORE bulk INSERT: in shared-storage
#      cluster mode heap MAIN extensions clear EB_LOCK_FIRST and use full
#      acquire-completion, whereas B-tree page allocations (_bt_allocbuf with
#      EB_LOCK_FIRST) extend each new index page (>= 64 index MAIN blocks)
#      through direct-init and retain multiple settled self-mastered entries
#      in node3's GRD.  Follow directly with the post-restart UPDATE on
#      drop_mb_target.
#   4. Enumerate every physical relfilenode belonging to the DROP targets
#      (each table, its TOAST table, and any TOAST/table indexes) from
#      pg_class, execute DROP TABLE drop_mb_target, drop_mb_direct_init on
#      node3, verify catalog absence and full cross-node KO barrier completion
#      (ack_received_count += physical_relfilenodes * peer_count, native_count
#      unchanged, zero lockfail/inbound_full/native_failure_*), synchronize
#      checkpointer via CHECKPOINT so DROP_WORK promotes out of native_ready,
#      and poll until ko.drop_pending_locator drains to empty before entering
#      normal shutdown.
#   5. Execute four-node ClusterPRE2::stop_cluster:
#        - Without multi-entry dropped-object deferral in pcm_normal_stop_scan(),
#          the first DRAIN census encounters multiple dropped self-mastered
#          entries and deterministically fails closed with PCM_PROTOCOL_INVALID
#          and checkpointer PANIC.
#        - With multi-entry dropped-object deferral, the first DRAIN census
#          returns PCM_OBJECT_RETIRE_PENDING (staying in phase=2 DRAIN), the
#          subsequent pass hits cluster-normal-stop-drain-reclaim-skip:skipn:1
#          once and exhausts it, the native bounded reclaim path retires all
#          dropped entries, and all four nodes shut down cleanly with valid
#          CLOSED writer receipts.
#   6. Explicitly disarm both injection points on node3 (:none:0), run
#      same-DATA ClusterPRE2::restart_cluster, verify dropped/kept tables and
#      cluster state across all four nodes, and run a second normal shutdown.

use strict;
use warnings;

use FindBin;
use lib "$FindBin::RealBin/../../perl";

use IPC::Run qw(run timeout);
use JSON::PP qw(decode_json encode_json);
use PostgreSQL::Test::ClusterPRE2;
use Test::More;
use Time::HiRes qw(clock_gettime CLOCK_MONOTONIC sleep);

my $INJ_BG_SKIP    = 'cluster-pcm-bg-object-retire-skip';
my $INJ_DRAIN_SKIP = 'cluster-normal-stop-drain-reclaim-skip';
my $ARM_SPEC       = "$INJ_BG_SKIP:skip:0,$INJ_DRAIN_SKIP:skipn:1";
my $DISARM_SPEC    = "$INJ_BG_SKIP:none:0,$INJ_DRAIN_SKIP:none:0";

my $TARGET_ROWS        = 2560;
my $TARGET_MIN_BLOCKS  = 64;
my $INDEX_MIN_BLOCKS   = 64;
my $MIN_RETIRE_PENDING = 2;
my $KEEP_ROWS          = 16;

my $SQL_TIMEOUT_S        = 60;
my $CHECKPOINT_TIMEOUT_S = 90;
my $STATE_TIMEOUT_S      = 30;
my $DROP_DRAIN_TIMEOUT_S = 45;
my $PRE2_DIR             = "$FindBin::RealBin/../pre2";

my $cluster;
my @nodes;
my $cluster_started = 0;
my $node3_armed     = 0;

END
{
	my $status = $?;
	if ($node3_armed && defined($nodes[3]))
	{
		local $?;
		eval {
			$nodes[3]->append_conf('postgresql.conf',
				"cluster.injection_points = '$DISARM_SPEC'\n");
		};
		$node3_armed = 0;
	}
	if ($cluster_started && defined($cluster) && $cluster->{running})
	{
		local $?;
		eval { immediate_stop_cluster($cluster, \@nodes); };
	}
	$? = $status;
}

sub log_size
{
	my ($node) = @_;
	my $path = $node->logfile;
	return 0 unless -f $path;
	my $sz = -s $path;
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
	$size   = 0 unless defined($size);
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

sub log_tail_excerpt
{
	my ($text, $max_lines) = @_;
	$max_lines //= 24;
	return '(empty)' unless defined($text) && length($text);
	my @lines = split /\n/, $text;
	if (@lines > $max_lines)
	{
		@lines = @lines[-$max_lines .. -1];
	}
	return join(' || ', @lines);
}

sub cluster_state_map
{
	my ($node, @categories) = @_;
	my $in_list = join(', ', map { "'$_'" } @categories);
	my $raw     = $node->safe_psql(
		'postgres',
		"SELECT category || '|' || key || '|' || value "
		  . "FROM pg_cluster_state "
		  . "WHERE category IN ($in_list) "
		  . "ORDER BY category, key",
		timeout => $STATE_TIMEOUT_S);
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

sub require_int_metric
{
	my ($map, $key) = @_;
	die "missing pg_cluster_state metric $key" unless exists $map->{$key};
	my $v = $map->{$key};
	die "non-numeric pg_cluster_state metric $key=$v"
	  unless defined($v) && $v =~ /^-?[0-9]+$/;
	return $v + 0;
}

sub sum_prefix_counters
{
	my ($map, $prefix) = @_;
	my $sum = 0;
	for my $k (keys %$map)
	{
		next unless index($k, $prefix) == 0 && $k =~ /_count$/;
		$sum += require_int_metric($map, $k);
	}
	return $sum;
}

sub injection_state
{
	my ($node, $point) = @_;
	return $node->safe_psql(
		'postgres',
		"SELECT fault_type || '|' || param "
		  . "FROM pg_stat_cluster_injections "
		  . "WHERE name = '$point'",
		timeout => $STATE_TIMEOUT_S);
}

sub checkpointer_pid
{
	my ($node) = @_;
	my $pid = $node->safe_psql(
		'postgres',
		q{SELECT pid FROM pg_stat_activity WHERE backend_type = 'checkpointer'},
		timeout => $STATE_TIMEOUT_S);
	return ($pid =~ /^[1-9][0-9]*$/) ? ($pid + 0) : 0;
}

# Enumerate every physical storage relation (relfilenode <> 0) belonging to
# the named target tables: the tables themselves, their TOAST tables, and any
# TOAST or table indexes that participate in committed-discard KO barriers on
# DROP TABLE.
sub collect_drop_physical_relations
{
	my ($node, @table_names) = @_;
	die "collect_drop_physical_relations requires at least one table name"
	  unless @table_names;
	for my $tbl (@table_names)
	{
		die "unexpected table identifier: $tbl"
		  unless defined($tbl) && $tbl =~ /^[A-Za-z_][A-Za-z0-9_]*$/;
	}
	my $oid_list = join(', ', map { "to_regclass('$_')" } @table_names);
	my $raw      = $node->safe_psql(
		'postgres',
		"WITH targets AS ("
		  . "  SELECT oid, relname, relkind, relfilenode, reltoastrelid"
		  . "  FROM pg_class"
		  . "  WHERE oid IN ($oid_list)"
		  . "), rels AS ("
		  . "  SELECT relname, 'table' AS role, relkind::text AS relkind, relfilenode"
		  . "  FROM targets WHERE relfilenode <> 0"
		  . "  UNION ALL"
		  . "  SELECT t.relname, 'toast_table' AS role, t.relkind::text AS relkind, t.relfilenode"
		  . "  FROM targets src"
		  . "  JOIN pg_class t ON t.oid = src.reltoastrelid"
		  . "  WHERE src.reltoastrelid <> 0 AND t.relfilenode <> 0"
		  . "  UNION ALL"
		  . "  SELECT ti.relname, 'toast_index' AS role, ti.relkind::text AS relkind, ti.relfilenode"
		  . "  FROM targets src"
		  . "  JOIN pg_index idx ON idx.indrelid = src.reltoastrelid"
		  . "  JOIN pg_class ti ON ti.oid = idx.indexrelid"
		  . "  WHERE src.reltoastrelid <> 0 AND ti.relfilenode <> 0"
		  . "  UNION ALL"
		  . "  SELECT ui.relname, 'table_index' AS role, ui.relkind::text AS relkind, ui.relfilenode"
		  . "  FROM targets src"
		  . "  JOIN pg_index idx ON idx.indrelid = src.oid"
		  . "  JOIN pg_class ui ON ui.oid = idx.indexrelid"
		  . "  WHERE ui.relfilenode <> 0"
		  . ") "
		  . "SELECT DISTINCT relname || '|' || role || '|' || relkind || '|' || relfilenode::text "
		  . "FROM rels ORDER BY 1",
		timeout => $STATE_TIMEOUT_S);
	my @entries;
	my %seen_relnode;
	my $table_hits = 0;
	for my $line (split /\n/, $raw)
	{
		next unless length($line);
		my ($name, $role, $kind, $relnode) = split /\|/, $line, 4;
		die "malformed physical relation row: $line"
		  unless defined($relnode) && $relnode =~ /^[1-9][0-9]*$/;
		next if $seen_relnode{$relnode}++;
		$table_hits++ if $role eq 'table';
		push @entries, "$name($role,relkind=$kind,relfilenode=$relnode)";
	}
	die sprintf("expected %d target tables in pg_class, found %d (%s)",
		scalar(@table_names), $table_hits, join(', ', @entries))
	  unless $table_hits == scalar(@table_names);
	return @entries;
}

# Poll pg_cluster_state until ko.drop_pending_locator stays absent across two
# consecutive samples (after a synchronous CHECKPOINT has already promoted
# DROP_WORK from native_ready into ko_state->contexts[]).
sub wait_ko_drop_pending_drained
{
	my ($node, $timeout_s) = @_;
	my $deadline   = clock_gettime(CLOCK_MONOTONIC) + $timeout_s;
	my $clean_hits = 0;
	my $last_st    = {};
	while (1)
	{
		$last_st = cluster_state_map($node, 'ko', 'pcm');
		if (!defined($last_st->{'ko.drop_pending_locator'}))
		{
			$clean_hits++;
			return $last_st if $clean_hits >= 2;
		}
		else
		{
			$clean_hits = 0;
		}
		last if clock_gettime(CLOCK_MONOTONIC) >= $deadline;
		sleep(0.15);
	}
	return $last_st;
}

# Execute pg_ctl actions against one or more PRE2 cluster nodes through the
# active BlackBox / CohortEntry driver (honoring PGRAC_PRE2_BINDIR and
# local-cohort-v1 nsenter namespaces).
sub run_pre2_pg_ctl
{
	my ($cl, $node_ids_ref, $action, $extra_args_ref, %opts) = @_;
	my $cmd_timeout_s = $opts{timeout_s}     // 15;
	my $check_stopped = $opts{check_stopped} ? 1 : 0;
	my @ids           = @$node_ids_ref;
	my $phase_budget  = scalar(@ids) * $cmd_timeout_s + 15;
	$phase_budget = 30 if $phase_budget < 30;

	my $py_helper = <<'PY';
import json
import os
from pathlib import Path
import shutil
import sys

pre2_dir = sys.argv[1]
sys.path.insert(0, pre2_dir)
from blackbox import BlackBox

req = json.load(sys.stdin)
layout = req['layout']
node_ids = req['node_ids']
action = req['action']
extra_args = req.get('extra_args', [])
cmd_timeout = float(req.get('timeout_s', 15))
check_stopped = bool(req.get('check_stopped', False))
phase_budget = float(req.get('phase_budget', 45))

bindir = os.environ.get('PGRAC_PRE2_BINDIR')
if not bindir:
    pg_ctl = shutil.which('pg_ctl')
    if not pg_ctl:
        raise RuntimeError('pg_ctl is unavailable in PATH and PGRAC_PRE2_BINDIR is unset')
    bindir = str(Path(pg_ctl).parent)

profile_path = os.environ.get('PGRAC_PRE2_ENTRY_FILE')
profile = json.loads(Path(profile_path).read_text()) if profile_path else None
driver_class = BlackBox
if profile and profile.get('fixture', {}).get('kind') == 'local-cohort-v1':
    from cohort_entry import CohortEntry
    driver_class = CohortEntry

driver = driver_class(layout, bindir, profile)
driver.phase_budget(phase_budget)
nodes_by_id = {n['id']: n for n in layout.get('nodes', [])}
results = []
for nid in node_ids:
    node = nodes_by_id.get(nid)
    entry = {'id': nid, 'rc': -1, 'stopped': False, 'error': ''}
    if node is None:
        entry['error'] = f'unknown node id {nid}'
        results.append(entry)
        continue
    try:
        argv = [action, '-D', node['data_dir'], *extra_args]
        res = driver.command('pg_ctl', argv, check=False, seconds=cmd_timeout)
        entry['rc'] = res.returncode
        if check_stopped:
            entry['stopped'] = (res.returncode == 0) or driver.is_stopped(node)
        if res.returncode != 0:
            entry['error'] = (res.stderr or res.stdout or '').strip()
    except Exception as exc:
        entry['error'] = str(exc)
    results.append(entry)

print(json.dumps({'results': results}))
PY

	my $payload = encode_json(
		{
			layout        => $cl->{layout},
			node_ids      => \@ids,
			action        => $action,
			extra_args    => $extra_args_ref // [],
			timeout_s     => $cmd_timeout_s,
			check_stopped => $check_stopped,
			phase_budget  => $phase_budget,
		});
	my ($py_out, $py_err) = ('', '');
	my $py_ok = eval {
		run(
			[$ENV{PYTHON} // 'python3', '-c', $py_helper, $PRE2_DIR],
			'<',  \$payload,
			'>',  \$py_out,
			'2>', \$py_err,
			timeout($phase_budget + 10));
		1;
	};
	if (!$py_ok)
	{
		my $err = $@ // 'unknown helper error';
		chomp($err);
		return (undef, "run_pre2_pg_ctl($action) failed: $err stderr=$py_err");
	}
	my $decoded = eval { decode_json($py_out) };
	if (!$decoded || ref($decoded) ne 'HASH' || ref($decoded->{results}) ne 'ARRAY')
	{
		return (undef, "run_pre2_pg_ctl($action) invalid JSON: out=$py_out err=$py_err");
	}
	return ($decoded->{results}, '');
}

# Stop every running node immediately via the PRE2 adapter so no lingering
# postmaster or child process survives an aborted or failing test run.
sub immediate_stop_cluster
{
	my ($cl, $nodes_ref) = @_;
	return unless defined($cl);
	my @members = ref($nodes_ref) eq 'ARRAY' ? @$nodes_ref : ();
	my @ids     = (0 .. $#members);
	my %stopped;
	if (@ids && defined($cl->{layout}))
	{
		my ($res, $err) = run_pre2_pg_ctl(
			$cl, \@ids, 'stop', ['-m', 'immediate', '-w', '-t', '10'],
			timeout_s     => 15,
			check_stopped => 1);
		if (defined($res))
		{
			for my $entry (@$res)
			{
				$stopped{ $entry->{id} } = 1 if $entry->{stopped};
			}
		}
		else
		{
			diag("immediate_stop_cluster PRE2 helper warning: $err");
		}
		for my $idx (@ids)
		{
			next if $stopped{$idx};
			my ($retry_res, $retry_err) = run_pre2_pg_ctl(
				$cl, [$idx], 'stop', ['-m', 'immediate', '-w', '-t', '10'],
				timeout_s     => 15,
				check_stopped => 1);
			if (defined($retry_res) && @$retry_res && $retry_res->[0]{stopped})
			{
				$stopped{$idx} = 1;
			}
			elsif (defined($retry_err) && length($retry_err))
			{
				diag("immediate_stop_cluster node$idx PRE2 retry warning: $retry_err");
			}
		}
	}
	for my $idx (@ids)
	{
		if ($stopped{$idx})
		{
			eval { $members[$idx]->_update_pid(-1); };
			next;
		}
		my $fallback_ok = eval {
			$members[$idx]->stop('immediate', fail_ok => 1);
			$members[$idx]->_update_pid(-1);
			1;
		};
		my $fb_err = $@ // '';
		chomp($fb_err);
		diag("fallback immediate stop for node$idx failed: $fb_err")
		  unless $fallback_ok;
	}
	$cl->{running} = 0;
}

# ---------------------------------------------------------------------------
# Step 0: Create and start the 4-node shared-configuration PRE2 cluster with
# standard defaults plus normal-stop tracing.
# ---------------------------------------------------------------------------
$cluster = PostgreSQL::Test::ClusterPRE2->new_cluster(
	'drop_multi_block_normal_stop',
	nodes               => 4,
	blackbox            => 1,
	required_operations => [],
	extra_conf          => [
		'autovacuum = off',
		'log_error_verbosity = verbose',
		'cluster.trace_normal_stop = on',
	],
);

@nodes = $cluster->nodes;
my ($node0, $node1, $node2, $node3) = @nodes;

$cluster_started = 1;
$cluster->start_cluster;

for my $idx (0 .. 3)
{
	my $n   = $nodes[$idx];
	my $cfg = $n->safe_psql(
		'postgres',
		q{SELECT current_setting('cluster.shared_config') || '|' ||
			current_setting('cluster.shared_catalog') || '|' ||
			current_setting('cluster.trace_normal_stop')},
		timeout => $STATE_TIMEOUT_S);
	is($cfg, 'on|on|on',
		"step 0: node$idx runs shared_config/shared_catalog with normal-stop trace enabled");

	my $st = cluster_state_map($n, 'pcm', 'lmon');
	is($st->{'pcm.resource_x_gate_phase'},
		'open', "step 0: node$idx Resource-X gate is open");
	is($st->{'lmon.lmon_status'},
		'ready', "step 0: node$idx LMON status is ready");
}

# Verify ENABLE_INJECTION build support before arming deferral seams so a
# non-injection production build can never silently pass as a false GREEN.
my $has_enable_injection = $node3->safe_psql(
	'postgres',
	q{SELECT count(*) FROM pg_settings WHERE name = 'cluster_test_force_visibility_cluster_path'},
	timeout => $STATE_TIMEOUT_S);
is($has_enable_injection, '1',
	'step 0: cluster binary was compiled with ENABLE_INJECTION support')
  or BAIL_OUT('t/487 requires an ENABLE_INJECTION build');

is(injection_state($node3, $INJ_BG_SKIP),
	'none|0', "step 0: node3 $INJ_BG_SKIP starts disarmed");
is(injection_state($node3, $INJ_DRAIN_SKIP),
	'none|0', "step 0: node3 $INJ_DRAIN_SKIP starts disarmed");

# ---------------------------------------------------------------------------
# Step 1: Populate a multi-block target table (>= 64 MAIN blocks so multiple
# blocks are self-mastered by node3 without hash probing) plus a small control
# table to verify durability across restart.
# ---------------------------------------------------------------------------
$node3->safe_psql(
	'postgres',
	"CREATE TABLE drop_mb_target (id integer NOT NULL, pad text NOT NULL);"
	  . "INSERT INTO drop_mb_target SELECT g, repeat('d', 240) FROM generate_series(1, $TARGET_ROWS) g;"
	  . "CREATE TABLE drop_mb_keep (id integer NOT NULL, label text NOT NULL);"
	  . "INSERT INTO drop_mb_keep SELECT g, 'keep_' || g::text FROM generate_series(1, $KEEP_ROWS) g;",
	timeout => $SQL_TIMEOUT_S);

my $target_info = $node3->safe_psql(
	'postgres',
	q{SELECT count(*)::text || '|' || (pg_relation_size('drop_mb_target', 'main') / 8192)::text
	  FROM drop_mb_target},
	timeout => $STATE_TIMEOUT_S);
my ($target_cnt, $target_blocks) = split /\|/, $target_info;
is($target_cnt, "$TARGET_ROWS",
	"step 1: drop_mb_target populated with $TARGET_ROWS rows on node3");
cmp_ok($target_blocks, '>=', $TARGET_MIN_BLOCKS,
	"step 1: drop_mb_target occupies $target_blocks MAIN blocks (>= $TARGET_MIN_BLOCKS)");

for my $idx (0 .. 2)
{
	my $keep_cnt = $nodes[$idx]->safe_psql(
		'postgres',
		'SELECT count(*) FROM drop_mb_keep',
		timeout => $STATE_TIMEOUT_S);
	is($keep_cnt, "$KEEP_ROWS",
		"step 1: node$idx sees all $KEEP_ROWS control rows in drop_mb_keep");
}

my $n3_pre_arm = cluster_state_map($node3, 'pcm', 'lmon');
cmp_ok(require_int_metric($n3_pre_arm, 'pcm.pcm_grd_live_entries'), '>', 0,
	'step 1: node3 GRD holds live entries before arming deferral seams');

# ---------------------------------------------------------------------------
# Step 2: Arm both deferral injection points on node3 via normal shutdown ->
# local postgresql.conf update -> ClusterPRE2::restart_cluster.
# Under shared_config=on, SIGHUP reloads skip local postgresql.conf, whereas
# postmaster startup (PGC_POSTMASTER) reads local postgresql.conf and forks
# fresh LMON and checkpointer processes that inherit the armed registry.
# Verify both the armed process state and intact pre-created tables after
# restart, create empty drop_mb_direct_init + empty B-tree index
# drop_mb_direct_init_idx and bulk-insert on node3 (>= 64 direct-init index
# pages), and run the post-restart UPDATE on drop_mb_target before DROP TABLE.
# ---------------------------------------------------------------------------
my $lmon_pid_before = require_int_metric($n3_pre_arm, 'lmon.lmon_pid');
my $ckpt_pid_before = checkpointer_pid($node3);
cmp_ok($lmon_pid_before, '>', 0, 'step 2: captured pre-restart node3 LMON PID');
cmp_ok($ckpt_pid_before, '>', 0, 'step 2: captured pre-restart node3 checkpointer PID');

my $pre_arm_stopped  = eval { $cluster->stop_cluster; 1 };
my $pre_arm_stop_err = $@ // '';
chomp($pre_arm_stop_err);
ok($pre_arm_stopped, 'step 2: pre-arm four-node normal shutdown succeeded')
  or do {
	diag("step 2: pre-arm stop_cluster failed: $pre_arm_stop_err");
	immediate_stop_cluster($cluster, \@nodes);
	BAIL_OUT("step 2 pre-arm stop_cluster failed: $pre_arm_stop_err");
  };

$node3->append_conf('postgresql.conf',
	"cluster.injection_points = '$ARM_SPEC'\n");
$node3_armed = 1;

my @armed_cycle_off  = map { log_size($nodes[$_]) } (0 .. 3);
my $arm_restarted    = eval { $cluster->restart_cluster; 1 };
my $arm_restart_err  = $@ // '';
chomp($arm_restart_err);
ok($arm_restarted, 'step 2: four-node restart_cluster with node3 deferral injection points armed succeeded')
  or do {
	for my $idx (0 .. 3)
	{
		my $rlog = read_log_since($nodes[$idx], $armed_cycle_off[$idx]);
		diag("step 2 node$idx armed-restart log tail: " . log_tail_excerpt($rlog));
	}
	immediate_stop_cluster($cluster, \@nodes);
	BAIL_OUT("step 2 armed restart_cluster failed: $arm_restart_err");
  };

for my $idx (0 .. 3)
{
	my $st = cluster_state_map($nodes[$idx], 'pcm', 'lmon', 'inject');
	is($st->{'pcm.resource_x_gate_phase'},
		'open', "step 2: node$idx Resource-X gate is open after armed restart");
	is($st->{'lmon.lmon_status'},
		'ready', "step 2: node$idx LMON status is ready after armed restart");
	if ($idx < 3)
	{
		my $peer_guc = $nodes[$idx]->safe_psql('postgres',
			'SHOW cluster.injection_points', timeout => $STATE_TIMEOUT_S);
		is($peer_guc, '', "step 2: peer node$idx keeps cluster.injection_points empty");
		is(require_int_metric($st, 'inject.armed_count'),
			0, "step 2: peer node$idx has inject.armed_count=0");
	}
	else
	{
		is(require_int_metric($st, 'inject.armed_count'),
			2, 'step 2: node3 reports inject.armed_count=2 after armed restart');
		my $lmon_pid_after = require_int_metric($st, 'lmon.lmon_pid');
		cmp_ok($lmon_pid_after, '>', 0, 'step 2: post-restart node3 LMON PID is active');
		cmp_ok($lmon_pid_after, '!=', $lmon_pid_before,
			"step 2: node3 LMON restarted cleanly under armed postmaster ($lmon_pid_before -> $lmon_pid_after)");
	}
}

my $ckpt_pid_after = checkpointer_pid($node3);
cmp_ok($ckpt_pid_after, '>', 0, 'step 2: post-restart node3 checkpointer PID is active');
cmp_ok($ckpt_pid_after, '!=', $ckpt_pid_before,
	"step 2: node3 checkpointer restarted cleanly under armed postmaster ($ckpt_pid_before -> $ckpt_pid_after)");

my $n3_armed_guc = $node3->safe_psql('postgres', 'SHOW cluster.injection_points',
	timeout => $STATE_TIMEOUT_S);
is($n3_armed_guc, $ARM_SPEC,
	'step 2: node3 SHOW cluster.injection_points holds both armed deferral points after restart');
is(injection_state($node3, $INJ_BG_SKIP),
	'skip|0', "step 2: node3 holds $INJ_BG_SKIP as skip|0 after restart");
is(injection_state($node3, $INJ_DRAIN_SKIP),
	'skipn|1', "step 2: node3 holds $INJ_DRAIN_SKIP as skipn|1 after restart");

my $n3_arm_boot_log = read_log_since($node3, $armed_cycle_off[3]);
unlike($n3_arm_boot_log, qr/unknown cluster injection (?:point|fault type)/i,
	'step 2: node3 armed startup parsed cluster.injection_points with zero unknown-point/type warnings');

# Verify pre-created tables survived the pre-arm restart, then create an empty
# table (drop_mb_direct_init) and an empty B-tree index
# (drop_mb_direct_init_idx) on node3 BEFORE bulk-inserting rows.  In shared
# cluster mode, heap MAIN extensions clear EB_LOCK_FIRST and settle via full
# acquire-completion, whereas B-tree page splits allocate each new page with
# EB_LOCK_FIRST through direct-init, deterministically populating dozens of
# settled self-mastered entries in node3's post-restart GRD.  Follow directly
# with the original UPDATE on drop_mb_target so the UPDATE -> DROP -> normal
# stop sequence remains intact.  Sample pcm_grd_live_entries BEFORE touching
# either table so the delta captures the full post-restart load.
my $grd_before_warm =
  require_int_metric(cluster_state_map($node3, 'pcm'), 'pcm.pcm_grd_live_entries');

my $post_restart_target = $node3->safe_psql(
	'postgres',
	q{SELECT count(*)::text || '|' || (pg_relation_size('drop_mb_target', 'main') / 8192)::text
	  FROM drop_mb_target},
	timeout => $STATE_TIMEOUT_S);
my ($pr_cnt, $pr_blocks) = split /\|/, $post_restart_target;
is($pr_cnt, "$TARGET_ROWS",
	"step 2: drop_mb_target still holds all $TARGET_ROWS rows after armed restart");
cmp_ok($pr_blocks, '>=', $TARGET_MIN_BLOCKS,
	"step 2: drop_mb_target still occupies $pr_blocks MAIN blocks (>= $TARGET_MIN_BLOCKS) after armed restart");
is($node3->safe_psql('postgres', 'SELECT count(*) FROM drop_mb_keep', timeout => $STATE_TIMEOUT_S),
	"$KEEP_ROWS", "step 2: drop_mb_keep still holds all $KEEP_ROWS rows after armed restart");

$node3->safe_psql(
	'postgres',
	"CREATE TABLE drop_mb_direct_init (id integer NOT NULL, pad text NOT NULL);"
	  . "CREATE INDEX drop_mb_direct_init_idx ON drop_mb_direct_init (pad, id);"
	  . "INSERT INTO drop_mb_direct_init "
	  . "SELECT g, repeat('x', 240) || lpad(g::text, 6, '0') "
	  . "FROM generate_series(1, $TARGET_ROWS) g;",
	timeout => $SQL_TIMEOUT_S);
my $direct_init_info = $node3->safe_psql(
	'postgres',
	q{SELECT count(*)::text || '|' ||
		(pg_relation_size('drop_mb_direct_init', 'main') / 8192)::text || '|' ||
		(pg_relation_size('drop_mb_direct_init_idx', 'main') / 8192)::text
	  FROM drop_mb_direct_init},
	timeout => $STATE_TIMEOUT_S);
my ($di_cnt, $di_blocks, $di_idx_blocks) = split /\|/, $direct_init_info;
is($di_cnt, "$TARGET_ROWS",
	"step 2: post-restart drop_mb_direct_init populated with $TARGET_ROWS rows on node3");
cmp_ok($di_blocks, '>=', $TARGET_MIN_BLOCKS,
	"step 2: post-restart drop_mb_direct_init occupies $di_blocks MAIN blocks (>= $TARGET_MIN_BLOCKS)");
cmp_ok($di_idx_blocks, '>=', $INDEX_MIN_BLOCKS,
	"step 2: post-restart drop_mb_direct_init_idx extended $di_idx_blocks B-tree MAIN blocks (>= $INDEX_MIN_BLOCKS) via direct-init");

$node3->safe_psql(
	'postgres',
	"UPDATE drop_mb_target SET pad = repeat('u', 240) WHERE id % 20 = 1;",
	timeout => $SQL_TIMEOUT_S);
my $grd_after_warm =
  require_int_metric(cluster_state_map($node3, 'pcm'), 'pcm.pcm_grd_live_entries');
cmp_ok($grd_after_warm, '>', $grd_before_warm,
	"step 2: direct-init creation and target UPDATE populated post-restart node3 GRD ($grd_before_warm -> $grd_after_warm)");

# ---------------------------------------------------------------------------
# Step 3: Execute multi-block DROP TABLE on node3 while background object
# retirement is deferred, verify full cross-node KO barrier completion using
# the dynamic pre-DROP physical relfilenode count from pg_class, and
# positively verify that asynchronous DROP_WORK drains ko.drop_pending_locator
# to empty before entering normal shutdown.
# ---------------------------------------------------------------------------
my @drop_rel_entries   = collect_drop_physical_relations($node3, 'drop_mb_target', 'drop_mb_direct_init');
my $drop_relnode_count = scalar(@drop_rel_entries);
my $peer_count         = scalar(@nodes) - 1;
my $expected_ko_acks   = $drop_relnode_count * $peer_count;
note(
	sprintf(
		'step 3 pre-DROP physical relations on node3 (relfilenodes=%d, peers=%d, expected_ko_acks=%d): %s',
		$drop_relnode_count, $peer_count, $expected_ko_acks,
		join(', ', @drop_rel_entries)));
cmp_ok($drop_relnode_count, '>=', 2,
	"step 3: discovered $drop_relnode_count physical relfilenodes from pg_class before DROP TABLE");

my $n3_before_drop = cluster_state_map($node3, 'ko', 'pcm');
my $n3_stop_off    = log_size($node3);

$node3->safe_psql('postgres', 'DROP TABLE drop_mb_target, drop_mb_direct_init;',
	timeout => $SQL_TIMEOUT_S);

my $target_reg = $node3->safe_psql(
	'postgres',
	q{SELECT coalesce(to_regclass('drop_mb_target')::text, '')},
	timeout => $STATE_TIMEOUT_S);
is($target_reg, '', 'step 3: drop_mb_target is absent from node3 catalog after DROP TABLE');
my $direct_init_reg = $node3->safe_psql(
	'postgres',
	q{SELECT coalesce(to_regclass('drop_mb_direct_init')::text, '')},
	timeout => $STATE_TIMEOUT_S);
is($direct_init_reg, '', 'step 3: drop_mb_direct_init is absent from node3 catalog after DROP TABLE');
my $direct_init_idx_reg = $node3->safe_psql(
	'postgres',
	q{SELECT coalesce(to_regclass('drop_mb_direct_init_idx')::text, '')},
	timeout => $STATE_TIMEOUT_S);
is($direct_init_idx_reg, '', 'step 3: drop_mb_direct_init_idx is absent from node3 catalog after DROP TABLE');

# Drive at least one checkpointer main-loop cycle so DROP_WORK promotes out of
# native_ready into ko_state->contexts[], then poll until DROP_WORK completes
# and clears ko.drop_pending_locator (while background PCM object retirement
# remains deferred by cluster-pcm-bg-object-retire-skip).
$node3->safe_psql('postgres', 'CHECKPOINT', timeout => $CHECKPOINT_TIMEOUT_S);
my $n3_after_drop = wait_ko_drop_pending_drained($node3, $DROP_DRAIN_TIMEOUT_S);

is($n3_after_drop->{'ko.drop_pending_locator'},
	undef, 'step 3: node3 ko.drop_pending_locator drained to empty before normal stop');

# Positive proof that the full cross-node KO barrier ran for every dropped
# physical relfilenode (one committed-discard ACK per peer per relfilenode,
# native_count unchanged, zero lockfail/inbound_full/native_failure_*).
# Do not assert origin_discard_{buffer,pi}_more_count == 0 (expected bounded
# 128-slot pagination counts).
for my $metric (qw(ko.lockfail_count ko.inbound_full_count))
{
	my $d = require_int_metric($n3_after_drop, $metric)
	  - require_int_metric($n3_before_drop, $metric);
	is($d, 0, "step 3: node3 $metric delta is 0 across DROP TABLE");
}
is(
	sum_prefix_counters($n3_after_drop, 'ko.native_failure_')
	  - sum_prefix_counters($n3_before_drop, 'ko.native_failure_'),
	0,
	'step 3: node3 ko.native_failure_*_count delta is 0 across DROP TABLE'
);
is(
	require_int_metric($n3_after_drop, 'ko.ack_received_count')
	  - require_int_metric($n3_before_drop, 'ko.ack_received_count'),
	$expected_ko_acks,
	"step 3: node3 ko.ack_received_count advanced by $expected_ko_acks ($drop_relnode_count physical relfilenodes x $peer_count peers)"
);
is(
	require_int_metric($n3_after_drop, 'ko.native_count')
	  - require_int_metric($n3_before_drop, 'ko.native_count'),
	0,
	'step 3: node3 ko.native_count unchanged (full cross-node KO barrier ran)'
);

my $buf_more_delta =
  require_int_metric($n3_after_drop, 'ko.origin_discard_buffer_more_count')
  - require_int_metric($n3_before_drop, 'ko.origin_discard_buffer_more_count');
my $pi_more_delta =
  require_int_metric($n3_after_drop, 'ko.origin_discard_pi_more_count')
  - require_int_metric($n3_before_drop, 'ko.origin_discard_pi_more_count');
my $other_discard_delta =
  (sum_prefix_counters($n3_after_drop, 'ko.origin_discard_')
	  - sum_prefix_counters($n3_before_drop, 'ko.origin_discard_'))
  - ($buf_more_delta + $pi_more_delta);
my $ko_failclosed_delta =
  require_int_metric($n3_after_drop, 'ko.failclosed_count')
  - require_int_metric($n3_before_drop, 'ko.failclosed_count');
my $n3_invalid_debt =
  require_int_metric($n3_after_drop, 'pcm.resource_x_invalid_debt_count');
my $n3_retire_pending =
  require_int_metric($n3_after_drop, 'pcm.resource_x_retire_pending_count');
# cluster_pcm_grd_protocol_debt_snapshot() classifies only code 218 entries
# belonging to retired dropped objects into resource_x_retire_pending_count;
# when invalid_debt is 0, total observed code 218 entries equal retire_pending.
my $n3_code218_count = $n3_retire_pending;
note(
	sprintf(
		'step 3 post-DROP observation on node3: live_entries=%d invalid_debt=%d '
		  . 'retire_pending=%d code218_retire_pending=%d normal_stop_first_code=%s '
		  . 'origin_discard_more=%d(%d+%d) origin_discard_other=%d ko_failclosed_delta=%d '
		  . 'drop_pending_locator=%s',
		require_int_metric($n3_after_drop, 'pcm.pcm_grd_live_entries'),
		$n3_invalid_debt,
		$n3_retire_pending,
		$n3_code218_count,
		$n3_after_drop->{'pcm.normal_stop_first_code'} // '(undef)',
		$buf_more_delta + $pi_more_delta,
		$buf_more_delta,
		$pi_more_delta,
		$other_discard_delta,
		$ko_failclosed_delta,
		$n3_after_drop->{'ko.drop_pending_locator'} // '(undef)'));

# At this point DROP TABLE has completed and ko.drop_pending_locator has
# drained (confirming KO already recorded KO_DROP_IDENTITY_RETIRED), while
# cluster-pcm-bg-object-retire-skip:skip:0 still defers background GRD
# retirement.  Multiple dropped self-mastered entries (>= 2) must therefore
# be classified as retire_pending rather than protocol-invalid (== 0),
# ensuring the multi-entry deferral path in pcm_normal_stop_scan() is
# exercised deterministically.
is($n3_invalid_debt, 0,
	'step 3: node3 has zero resource_x_invalid_debt_count before normal stop');
cmp_ok($n3_retire_pending, '>=', $MIN_RETIRE_PENDING,
	"step 3: node3 has multi-entry resource_x_retire_pending_count ($n3_retire_pending >= $MIN_RETIRE_PENDING) before normal stop");
is($n3_after_drop->{'pcm.normal_stop_first_code'},
	undef, 'step 3: node3 has no recorded normal_stop_first refusal before normal stop');

# ---------------------------------------------------------------------------
# Step 4: Execute four-node normal shutdown via ClusterPRE2::stop_cluster.
# Because background and pre-DRAIN retirement are deferred, node3's first
# DRAIN census deterministically encounters multiple live dropped entries:
#   - unfixed baseline fails closed with PCM_PROTOCOL_INVALID + PANIC;
#   - fixed build returns PCM_OBJECT_RETIRE_PENDING (remaining in phase=2),
#     fires cluster-normal-stop-drain-reclaim-skip:skipn:1 once on the next
#     pass, exhausts it to 0, lets native bounded reclaim retire all dropped
#     entries, and completes clean four-node shutdown with CLOSED receipts.
# ---------------------------------------------------------------------------
my $stop_receipt;
my $stopped  = eval { $stop_receipt = $cluster->stop_cluster; 1 };
my $stop_err = $@ // '';
chomp($stop_err);

my @full_logs        = map { read_log_since($nodes[$_], 0) } (0 .. 3);
my @armed_cycle_logs = map { read_log_since($nodes[$_], $armed_cycle_off[$_]) } (0 .. 3);
my $n3_stop_log      = read_log_since($node3, $n3_stop_off);

if (!$stopped)
{
	diag("step 4: four-node normal stop failed: $stop_err");
	for my $line (split /\n/, $n3_stop_log)
	{
		if ($line =~ /PCM normal-stop first refusal|cluster normal-stop: pending cut observation|PCM_PROTOCOL_INVALID|PCM_OBJECT_RETIRE_PENDING|cluster injection skip|PANIC:|FATAL:|pre-checkpoint barrier failed/)
		{
			diag("node3 stop event: $line");
		}
	}
	for my $idx (0 .. 3)
	{
		diag("node$idx log tail: " . log_tail_excerpt($full_logs[$idx]));
	}
	immediate_stop_cluster($cluster, \@nodes);
	ok(0,
		"step 4: four-node normal stop after multi-block DROP TABLE completed cleanly without PCM_PROTOCOL_INVALID ($stop_err)");
}
else
{
	ok(1, 'step 4: four-node normal stop and CLOSED writer evidence passed cleanly after multi-block DROP TABLE');

	# Reaching cl_normal_stop_checkpoint_run() with pre_phase == 2 (DRAIN) is
	# only possible when the first DRAIN module census returned PENDING (i.e.
	# PCM_OBJECT_RETIRE_PENDING for the retained dropped entries) rather than
	# READY (which advances immediately to QUIESCE) or INVALID (which PANICs).
	# Counting exact matches (== 1) also proves :skipn:1 exhausted automatically
	# after a single deferral and handed off to native bounded reclaim.
	my @drain_skip_hits = (
		$n3_stop_log =~ /cluster injection skip: cluster-normal-stop-drain-reclaim-skip deferred normal-stop drain reclaim once \(phase=2\)/g
	);
	is(scalar(@drain_skip_hits), 1,
		'step 4: node3 hit DRAIN skipn:1 exactly once after PCM_OBJECT_RETIRE_PENDING and then retired dropped entries via native bounded reclaim')
	  or diag("node3 stop log tail: " . log_tail_excerpt($n3_stop_log, 40));

	my $saw_retire_pending = ($n3_stop_log =~ /reason=PCM_OBJECT_RETIRE_PENDING/) ? 1 : 0;
	my $saw_pre_drain_skip = ($n3_stop_log =~ /cluster-pcm-bg-object-retire-skip/) ? 1 : 0;
	note("step 4 node3 stop log: saw_PCM_OBJECT_RETIRE_PENDING=$saw_retire_pending (subject to 1s log throttle), saw_pre_drain_skip=$saw_pre_drain_skip");

	my $bad_stop_re =
	  qr/PCM_PROTOCOL_INVALID|PCM normal-stop first refusal|pre-checkpoint barrier failed|\bPANIC:|\bFATAL:|\bERROR:|TRAP:\s+FailedAssertion|\bFailedAssertion\b|abnormal database system shutdown/;
	for my $idx (0 .. 3)
	{
		like($armed_cycle_logs[$idx], qr/cluster normal-stop: protocol closed/,
			"step 4: node$idx closed the normal-stop protocol cleanly");
		like($armed_cycle_logs[$idx], qr/database system is shut down/,
			"step 4: node$idx recorded clean database shutdown");
		unlike($full_logs[$idx], $bad_stop_re,
			"step 4: node$idx log contains zero PCM_PROTOCOL_INVALID, refusal, ERROR, FATAL, PANIC, Assertion, or abnormal shutdown markers");
	}

	# -----------------------------------------------------------------------
	# Step 5: Disarm both injection points on node3, run same-DATA
	# restart_cluster, verify dropped/kept tables and cluster state on all
	# four nodes, and verify a second clean normal stop with zero injection.
	# -----------------------------------------------------------------------
	$node3->append_conf('postgresql.conf',
		"cluster.injection_points = '$DISARM_SPEC'\n");
	$node3_armed = 0;

	my @restart_off = map { log_size($nodes[$_]) } (0 .. 3);
	my $restarted   = eval { $cluster->restart_cluster; 1 };
	my $restart_err = $@ // '';
	chomp($restart_err);
	ok($restarted,
		'step 5: same-DATA four-node restart_cluster succeeded with advancing ROOT generation and CLOSED predecessors')
	  or diag("restart_cluster failed: $restart_err");

	if (!$restarted)
	{
		for my $idx (0 .. 3)
		{
			my $rlog = read_log_since($nodes[$idx], $restart_off[$idx]);
			diag("node$idx restart log tail: " . log_tail_excerpt($rlog));
		}
		immediate_stop_cluster($cluster, \@nodes);
	}
	else
	{
		my $n3_disarmed_guc = $node3->safe_psql('postgres', 'SHOW cluster.injection_points',
			timeout => $STATE_TIMEOUT_S);
		is($n3_disarmed_guc, $DISARM_SPEC,
			'step 5: node3 SHOW cluster.injection_points reflects disarmed (:none:0) setting after restart');
		is(injection_state($node3, $INJ_BG_SKIP),
			'none|0', "step 5: node3 $INJ_BG_SKIP is disarmed after restart");
		is(injection_state($node3, $INJ_DRAIN_SKIP),
			'none|0', "step 5: node3 $INJ_DRAIN_SKIP is disarmed after restart");
		is(
			require_int_metric(cluster_state_map($node3, 'inject'), 'inject.armed_count'),
			0,
			'step 5: node3 reports inject.armed_count=0 after disarmed restart'
		);

		for my $idx (0 .. 3)
		{
			my $n = $nodes[$idx];
			is(
				$n->safe_psql('postgres',
					q{SELECT coalesce(to_regclass('drop_mb_target')::text, '')},
					timeout => $STATE_TIMEOUT_S),
				'',
				"step 5: node$idx catalog still omits dropped drop_mb_target after restart"
			);
			is(
				$n->safe_psql('postgres',
					q{SELECT coalesce(to_regclass('drop_mb_direct_init')::text, '')},
					timeout => $STATE_TIMEOUT_S),
				'',
				"step 5: node$idx catalog still omits dropped drop_mb_direct_init after restart"
			);
			is(
				$n->safe_psql('postgres',
					q{SELECT coalesce(to_regclass('drop_mb_direct_init_idx')::text, '')},
					timeout => $STATE_TIMEOUT_S),
				'',
				"step 5: node$idx catalog still omits dropped drop_mb_direct_init_idx after restart"
			);
			is(
				$n->safe_psql('postgres', 'SELECT count(*) FROM drop_mb_keep',
					timeout => $STATE_TIMEOUT_S),
				"$KEEP_ROWS",
				"step 5: node$idx preserves all $KEEP_ROWS drop_mb_keep rows after restart"
			);

			my $st = cluster_state_map($n, 'pcm', 'lmon', 'ko');
			is($st->{'pcm.resource_x_gate_phase'},
				'open', "step 5: node$idx Resource-X gate is open after restart");
			is(require_int_metric($st, 'pcm.resource_x_invalid_debt_count'),
				0, "step 5: node$idx has zero resource_x_invalid_debt_count after restart");
			is($st->{'pcm.normal_stop_first_code'},
				undef, "step 5: node$idx has no normal_stop_first refusal after restart");
			is($st->{'ko.drop_pending_locator'},
				undef, "step 5: node$idx has no residual ko.drop_pending_locator after restart");
			is($st->{'lmon.lmon_status'},
				'ready', "step 5: node$idx LMON status is ready after restart");
		}

		my $re_stopped  = eval { $cluster->stop_cluster; 1 };
		my $re_stop_err = $@ // '';
		chomp($re_stop_err);
		ok($re_stopped, 'step 5: second four-node normal stop after same-DATA restart passed cleanly')
		  or diag("second stop_cluster failed: $re_stop_err");

		if (!$re_stopped)
		{
			for my $idx (0 .. 3)
			{
				my $rlog = read_log_since($nodes[$idx], $restart_off[$idx]);
				diag("node$idx second-stop log tail: " . log_tail_excerpt($rlog));
			}
			immediate_stop_cluster($cluster, \@nodes);
		}
		else
		{
			for my $idx (0 .. 3)
			{
				my $rlog = read_log_since($nodes[$idx], $restart_off[$idx]);
				like($rlog, qr/cluster normal-stop: protocol closed/,
					"step 5: node$idx closed normal-stop protocol cleanly on second stop");
				like($rlog, qr/database system is shut down/,
					"step 5: node$idx recorded clean shutdown on second stop");
				unlike($rlog, $bad_stop_re,
					"step 5: node$idx restart-cycle log contains zero error, refusal, PANIC, FATAL, Assertion, or abnormal shutdown markers");
			}
		}
	}
}

done_testing();
