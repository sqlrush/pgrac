#!/usr/bin/env perl
# Copyright (c) 2026, pgrac contributors
# Author: SqlRush <sqlrush@gmail.com>
#
# Four-node PRE2 end-to-end reproducer for DROP TABLE hanging on an
# untracked FSM (fork=1) page resident in a cold shared buffer slot whose
# PCM owner generation is still 0.
#
# Scenarios (using default shared_buffers so untouched cold buffer slots
# remain available throughout the run):
#   1. Post-restart read-only FSM path (node0):
#      Create a multi-page table, materialize its FSM fork via INSERT +
#      DELETE + VACUUM + CHECKPOINT, stop and same-DATA restart all four
#      nodes (resetting every buffer slot's generation to 0), execute a
#      single-row INSERT that performs a read-only FSM lookup to reuse freed
#      space (loading FSM block 0 into a cold generation=0 slot), and run a
#      timeout-bounded DROP TABLE.  Assert DROP completes within timeout and
#      no node logs a fork=1 predicate_mask=0x00000008 discard wait.
#   2. No-restart fsm_extend path (node1):
#      Without restarting the cluster, create a fresh table and insert enough
#      rows to fill the first heap page so RelationGetBufferForTuple() calls
#      RecordAndGetPageWithFreeSpace() -> fsm_extend(), materializing and
#      loading the new FSM pages directly into cold generation=0 slots.
#      Immediately run a timeout-bounded DROP TABLE and assert completion
#      with zero fork=1 predicate_mask=0x00000008 discard waits across all
#      four nodes.
#   3. Final catalog verification and clean four-node normal shutdown with
#      zero ERROR/FATAL/PANIC/TRAP entries.

use strict;
use warnings;

use FindBin;
use lib "$FindBin::RealBin/../../perl";

use IPC::Run qw(run timeout);
use JSON::PP qw(decode_json encode_json);
use POSIX qw(strftime);
use PostgreSQL::Test::ClusterPRE2;
use Test::More;
use Time::HiRes qw(clock_gettime CLOCK_MONOTONIC gettimeofday sleep);

my $CLUSTER_NAME                  = 'drop_fsm_491';
my $SEED_ROWS                     = 256;
my $DELETE_ROWS                   = 64;
my $REMAINING_ROWS                = $SEED_ROWS - $DELETE_ROWS;
my $NORESTART_ROWS                = 256;
my $MIN_FSM_BYTES                 = 8192;
my $SQL_TIMEOUT_S                 = 30;
my $CHECKPOINT_TIMEOUT_S          = 60;
my $DROP_TIMEOUT_S                = 25;
my $INVALID_FOLLOWUP_TIMEOUT_S    = 5.0;
my $INVALID_FOLLOWUP_INTERVAL_S   = 0.1;
my $PRE2_DIR                      = "$FindBin::RealBin/../pre2";

my $FSM_GEN0_WAIT_RE = qr/\bfork=1\b[^\n]*\bpredicate_mask=0x00000008\b/;
my $DISCARD_DIAG_RE  = qr/native DROP origin discard wait\b|\bfork=1\b[^\n]*\bpredicate_mask=0x00000008\b|ClusterObjectFlushWait/;
my $BAD_LOG_RE =
  qr/\bPANIC:|\bFATAL:|\bERROR:|TRAP:\s+FailedAssertion|\bFailedAssertion\b|abnormal database system shutdown/;

my $cluster;
my @nodes;

END
{
	my $status = $?;
	if (defined($cluster) && $cluster->{running})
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

sub extract_matching_lines
{
	my ($text, $re, $max_lines) = @_;
	$max_lines //= 20;
	return () unless defined($text) && length($text);
	my @hits;
	for my $line (split /\n/, $text)
	{
		if ($line =~ $re)
		{
			push @hits, $line;
			last if @hits >= $max_lines;
		}
	}
	return @hits;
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
		timeout => $SQL_TIMEOUT_S);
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

sub format_wall_timestamp
{
	my ($sec, $usec) = gettimeofday();
	return sprintf('%s.%03d',
		strftime('%Y-%m-%d %H:%M:%S', localtime($sec)),
		int($usec / 1000));
}

sub format_invalid_debt_sample
{
	my ($st) = @_;
	my $inv =
	  defined($st->{'pcm.resource_x_invalid_debt_count'})
	  ? $st->{'pcm.resource_x_invalid_debt_count'}
	  : '(undef)';
	my $rp =
	  defined($st->{'pcm.resource_x_retire_pending_count'})
	  ? $st->{'pcm.resource_x_retire_pending_count'}
	  : '(undef)';
	my $pending =
	  defined($st->{'ko.drop_pending_locator'})
	  ? $st->{'ko.drop_pending_locator'}
	  : '(undef)';
	my $reclaim =
	  defined($st->{'pcm.pcm_grd_reclaim_success_count'})
	  ? $st->{'pcm.pcm_grd_reclaim_success_count'}
	  : '(undef)';
	my $live =
	  defined($st->{'pcm.pcm_grd_live_entries'})
	  ? $st->{'pcm.pcm_grd_live_entries'}
	  : '(undef)';
	return sprintf(
		'invalid=%s retire_pending=%s drop_pending_locator=%s reclaim_success=%s live_entries=%s',
		$inv, $rp, $pending, $reclaim, $live);
}

# Read-only diagnostic follow-up executed only after the immediate post-DROP
# resource_x_invalid_debt_count == 0 assertion has already failed.  Samples
# every 100ms until invalid reaches 0 or 5s elapse so failures are self-
# explaining without weakening the immediate snapshot assertion.
sub trace_invalid_debt_followup
{
	my ($node, $idx, $initial_st) = @_;
	my $t0        = clock_gettime(CLOCK_MONOTONIC);
	my $deadline  = $t0 + $INVALID_FOLLOWUP_TIMEOUT_S;
	my $sample    = 0;
	my $last_st   = $initial_st;
	my $converged = 0;

	diag(
		sprintf(
			'final: node%d invalid_debt followup sample=%d ts=%s dt=+0.000s %s',
			$idx, $sample, format_wall_timestamp(),
			format_invalid_debt_sample($initial_st)));

	while (1)
	{
		my $now = clock_gettime(CLOCK_MONOTONIC);
		last if $now >= $deadline;
		my $remaining = $deadline - $now;
		sleep($remaining < $INVALID_FOLLOWUP_INTERVAL_S
			? $remaining
			: $INVALID_FOLLOWUP_INTERVAL_S);

		$sample++;
		my $st  = eval { cluster_state_map($node, 'pcm', 'ko') };
		my $err = $@ // '';
		chomp($err);
		my $dt = clock_gettime(CLOCK_MONOTONIC) - $t0;
		if (!defined($st))
		{
			diag(
				sprintf(
					'final: node%d invalid_debt followup sample=%d ts=%s dt=+%.3fs query_error=%s',
					$idx, $sample, format_wall_timestamp(), $dt, $err));
			last;
		}
		$last_st = $st;
		diag(
			sprintf(
				'final: node%d invalid_debt followup sample=%d ts=%s dt=+%.3fs %s',
				$idx, $sample, format_wall_timestamp(), $dt,
				format_invalid_debt_sample($st)));

		my $cur_inv = $st->{'pcm.resource_x_invalid_debt_count'};
		if (defined($cur_inv)
			&& $cur_inv =~ /^-?[0-9]+$/
			&& ($cur_inv + 0) == 0)
		{
			$converged = 1;
			last;
		}
	}

	my $elapsed = clock_gettime(CLOCK_MONOTONIC) - $t0;
	diag(
		sprintf(
			'final: node%d invalid_debt followup summary outcome=%s samples=%d elapsed=%.3fs %s',
			$idx,
			$converged ? 'converged_to_zero' : 'still_nonzero_or_stopped',
			$sample, $elapsed, format_invalid_debt_sample($last_st)));
}

sub run_timed_drop
{
	my ($node, $table, $timeout_s) = @_;
	my ($stdout, $stderr, $timed_out) = ('', '', 0);
	my $t0 = clock_gettime(CLOCK_MONOTONIC);
	my $rc = $node->psql(
		'postgres',
		"DROP TABLE $table;",
		stdout    => \$stdout,
		stderr    => \$stderr,
		timeout   => $timeout_s,
		timed_out => \$timed_out);
	my $elapsed = clock_gettime(CLOCK_MONOTONIC) - $t0;
	return ($rc, $timed_out ? 1 : 0, $elapsed, $stdout, $stderr);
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
# postmaster or backend survives a timed-out DROP TABLE or aborted run.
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
# Step 0: Create and start a 4-node PRE2 cluster using default shared_buffers
# (explicitly do not shrink shared_buffers so cold generation=0 slots exist).
# ---------------------------------------------------------------------------
$cluster = PostgreSQL::Test::ClusterPRE2->new_cluster($CLUSTER_NAME, nodes => 4);
@nodes   = @{ $cluster->{nodes} };
my ($node0, $node1) = ($nodes[0], $nodes[1]);

$cluster->start_cluster;

for my $idx (0 .. 3)
{
	my $n  = $nodes[$idx];
	my $sb = $n->safe_psql('postgres', 'SHOW shared_buffers', timeout => $SQL_TIMEOUT_S);
	like($sb, qr/^\d+\s*[kMGT]?B$/, "step 0: node$idx reports default shared_buffers ($sb)");
	note("step 0: node$idx shared_buffers=$sb");

	my $st = cluster_state_map($n, 'pcm', 'lmon');
	is($st->{'pcm.resource_x_gate_phase'},
		'open', "step 0: node$idx Resource-X gate is open");
	is($st->{'lmon.lmon_status'},
		'ready', "step 0: node$idx LMON status is ready");
}

# ---------------------------------------------------------------------------
# Case 1 (primary): Post-restart read-only FSM access followed by DROP TABLE.
# ---------------------------------------------------------------------------
$node0->safe_psql(
	'postgres',
	qq{
		CREATE TABLE fsm_drop_restart (id integer NOT NULL, pad text NOT NULL);
		INSERT INTO fsm_drop_restart
			SELECT g, repeat('r', 240)
			FROM generate_series(1, $SEED_ROWS) g;
		DELETE FROM fsm_drop_restart WHERE id <= $DELETE_ROWS;
		VACUUM fsm_drop_restart;
		CHECKPOINT;
	},
	timeout => $CHECKPOINT_TIMEOUT_S);

my $seed_count = $node0->safe_psql('postgres', 'SELECT count(*) FROM fsm_drop_restart',
	timeout => $SQL_TIMEOUT_S);
is($seed_count, "$REMAINING_ROWS",
	"case 1: fsm_drop_restart holds $REMAINING_ROWS live rows after DELETE + VACUUM");

my $seed_fsm_bytes = $node0->safe_psql(
	'postgres',
	q{SELECT pg_relation_size('fsm_drop_restart', 'fsm')},
	timeout => $SQL_TIMEOUT_S);
cmp_ok($seed_fsm_bytes, '>=', $MIN_FSM_BYTES,
	"case 1: fsm_drop_restart materialized FSM fork before restart ($seed_fsm_bytes bytes)");

my $main_before_restart = $node0->safe_psql(
	'postgres',
	q{SELECT pg_relation_size('fsm_drop_restart', 'main')},
	timeout => $SQL_TIMEOUT_S);
cmp_ok($main_before_restart, '>=', 16384,
	"case 1: fsm_drop_restart spans multiple heap pages ($main_before_restart bytes)");

# Stop and same-DATA restart all four nodes so every buffer slot starts cold
# with owner generation 0.
$cluster->stop_cluster;
my @restart_off = map { log_size($nodes[$_]) } (0 .. 3);
$cluster->restart_cluster;

for my $idx (0 .. 3)
{
	my $n = $nodes[$idx];
	is(
		$n->safe_psql('postgres', 'SELECT count(*) FROM fsm_drop_restart',
			timeout => $SQL_TIMEOUT_S),
		"$REMAINING_ROWS",
		"case 1: node$idx sees $REMAINING_ROWS rows after same-DATA restart"
	);
	my $post_fsm_bytes = $n->safe_psql(
		'postgres',
		q{SELECT pg_relation_size('fsm_drop_restart', 'fsm')},
		timeout => $SQL_TIMEOUT_S);
	cmp_ok($post_fsm_bytes, '>=', $MIN_FSM_BYTES,
		"case 1: node$idx sees persisted FSM fork after restart ($post_fsm_bytes bytes)");
}

# Execute a single-row INSERT on node0 in a fresh post-restart session:
# with no cached target block and no parked HW lease, RelationGetBufferForTuple()
# calls GetPageWithFreeSpace() -> fsm_search() -> fsm_readbuf(..., false),
# loading FSM block 0 read-only into a cold generation=0 buffer slot and
# reusing freed space without extending the heap or modifying the FSM.
$node0->safe_psql(
	'postgres',
	q{INSERT INTO fsm_drop_restart VALUES (100001, repeat('a', 240));},
	timeout => $SQL_TIMEOUT_S);

is(
	$node0->safe_psql('postgres', 'SELECT count(*) FROM fsm_drop_restart',
		timeout => $SQL_TIMEOUT_S),
	"" . ($REMAINING_ROWS + 1),
	'case 1: post-restart single-row INSERT succeeded on node0'
);
is(
	$node0->safe_psql('postgres', q{SELECT pg_relation_size('fsm_drop_restart', 'main')},
		timeout => $SQL_TIMEOUT_S),
	$main_before_restart,
	'case 1: post-restart INSERT reused existing heap free space via read-only FSM lookup'
);

my @drop1_off = map { log_size($nodes[$_]) } (0 .. 3);
my ($rc1, $timed_out1, $elapsed1, $out1, $err1) =
  run_timed_drop($node0, 'fsm_drop_restart', $DROP_TIMEOUT_S);
my $case1_drop_ok = (!$timed_out1 && defined($rc1) && $rc1 == 0) ? 1 : 0;

ok($case1_drop_ok,
	sprintf('case 1 (post-restart read-only FSM): DROP TABLE fsm_drop_restart completed within %ds (elapsed %.2fs)',
		$DROP_TIMEOUT_S, $elapsed1))
  or diag(sprintf(
	'case 1 DROP failed: timed_out=%d rc=%s elapsed=%.2fs stdout=%s stderr=%s',
	$timed_out1, defined($rc1) ? $rc1 : 'undef', $elapsed1, $out1, $err1));

my $case1_fsm_wait_seen = 0;
for my $idx (0 .. 3)
{
	my $delta = read_log_since($nodes[$idx], $drop1_off[$idx]);
	my $clean = unlike($delta, $FSM_GEN0_WAIT_RE,
		"case 1: node$idx log has no fork=1 predicate_mask=0x00000008 wait during DROP TABLE");
	if (!$clean || !$case1_drop_ok)
	{
		my @hits = extract_matching_lines($delta, $DISCARD_DIAG_RE);
		if (@hits)
		{
			$case1_fsm_wait_seen = 1 if $delta =~ $FSM_GEN0_WAIT_RE;
			diag("case 1 node$idx matching discard wait lines:\n  " . join("\n  ", @hits));
		}
		elsif ($idx == 0 && !$case1_drop_ok)
		{
			diag("case 1 node0 drop log tail: " . log_tail_excerpt($delta));
		}
	}
}

if (!$case1_drop_ok)
{
	# The origin backend is stuck in non-interruptible post-commit discard
	# wait; abort cleanly with immediate shutdown rather than hanging stop.
	diag("case 1 DROP TABLE timed out or failed (fsm_gen0_wait_seen=$case1_fsm_wait_seen); "
		  . "skipping case 2 and issuing immediate shutdown");
	immediate_stop_cluster($cluster, \@nodes);
}
else
{
	for my $idx (0 .. 3)
	{
		is(
			$nodes[$idx]->safe_psql('postgres',
				q{SELECT coalesce(to_regclass('fsm_drop_restart')::text, '')},
				timeout => $SQL_TIMEOUT_S),
			'',
			"case 1: node$idx catalog no longer contains fsm_drop_restart"
		);
	}

	# -----------------------------------------------------------------------
	# Case 2 (no-restart fsm_extend subcase on node1):
	# Create a new table and insert enough rows to fill block 0 so
	# RelationGetBufferForTuple() calls RecordAndGetPageWithFreeSpace() ->
	# fsm_extend(), loading fresh FSM pages into cold generation=0 slots on
	# node1, then immediately DROP TABLE without restarting.
	# -----------------------------------------------------------------------
	my $node1_start_before_c2 = $node1->safe_psql('postgres',
		'SELECT pg_postmaster_start_time()::text', timeout => $SQL_TIMEOUT_S);

	$node1->safe_psql(
		'postgres',
		qq{
			CREATE TABLE fsm_drop_norestart (id integer NOT NULL, pad text NOT NULL);
			INSERT INTO fsm_drop_norestart
				SELECT g, repeat('n', 240)
				FROM generate_series(1, $NORESTART_ROWS) g;
		},
		timeout => $SQL_TIMEOUT_S);

	is(
		$node1->safe_psql('postgres', 'SELECT count(*) FROM fsm_drop_norestart',
			timeout => $SQL_TIMEOUT_S),
		"$NORESTART_ROWS",
		"case 2: fsm_drop_norestart holds $NORESTART_ROWS rows on node1"
	);

	my $norestart_fsm_bytes = $node1->safe_psql(
		'postgres',
		q{SELECT pg_relation_size('fsm_drop_norestart', 'fsm')},
		timeout => $SQL_TIMEOUT_S);
	cmp_ok($norestart_fsm_bytes, '>=', $MIN_FSM_BYTES,
		"case 2: fsm_drop_norestart materialized FSM fork via fsm_extend ($norestart_fsm_bytes bytes)");

	is(
		$node1->safe_psql('postgres', 'SELECT pg_postmaster_start_time()::text',
			timeout => $SQL_TIMEOUT_S),
		$node1_start_before_c2,
		'case 2: node1 remained running without restart between table creation and DROP'
	);

	my @drop2_off = map { log_size($nodes[$_]) } (0 .. 3);
	my ($rc2, $timed_out2, $elapsed2, $out2, $err2) =
	  run_timed_drop($node1, 'fsm_drop_norestart', $DROP_TIMEOUT_S);
	my $case2_drop_ok = (!$timed_out2 && defined($rc2) && $rc2 == 0) ? 1 : 0;

	ok($case2_drop_ok,
		sprintf('case 2 (no-restart fsm_extend): DROP TABLE fsm_drop_norestart completed within %ds (elapsed %.2fs)',
			$DROP_TIMEOUT_S, $elapsed2))
	  or diag(sprintf(
		'case 2 DROP failed: timed_out=%d rc=%s elapsed=%.2fs stdout=%s stderr=%s',
		$timed_out2, defined($rc2) ? $rc2 : 'undef', $elapsed2, $out2, $err2));

	for my $idx (0 .. 3)
	{
		my $delta = read_log_since($nodes[$idx], $drop2_off[$idx]);
		my $clean = unlike($delta, $FSM_GEN0_WAIT_RE,
			"case 2: node$idx log has no fork=1 predicate_mask=0x00000008 wait during DROP TABLE");
		if (!$clean || !$case2_drop_ok)
		{
			my @hits = extract_matching_lines($delta, $DISCARD_DIAG_RE);
			if (@hits)
			{
				diag("case 2 node$idx matching discard wait lines:\n  " . join("\n  ", @hits));
			}
			elsif ($idx == 1 && !$case2_drop_ok)
			{
				diag("case 2 node1 drop log tail: " . log_tail_excerpt($delta));
			}
		}
	}

	if (!$case2_drop_ok)
	{
		diag('case 2 DROP TABLE timed out or failed; issuing immediate shutdown');
		immediate_stop_cluster($cluster, \@nodes);
	}
	else
	{
		# -------------------------------------------------------------------
		# Final verification: both tables absent across all four nodes, clean
		# PCM state, clean four-node normal shutdown, and zero log errors.
		# -------------------------------------------------------------------
		for my $idx (0 .. 3)
		{
			my $n = $nodes[$idx];
			is(
				$n->safe_psql('postgres',
					q{SELECT coalesce(to_regclass('fsm_drop_restart')::text, '')},
					timeout => $SQL_TIMEOUT_S),
				'',
				"final: node$idx catalog omits fsm_drop_restart"
			);
			is(
				$n->safe_psql('postgres',
					q{SELECT coalesce(to_regclass('fsm_drop_norestart')::text, '')},
					timeout => $SQL_TIMEOUT_S),
				'',
				"final: node$idx catalog omits fsm_drop_norestart"
			);

			my $st = cluster_state_map($n, 'pcm', 'lmon', 'ko');
			is($st->{'pcm.resource_x_gate_phase'},
				'open', "final: node$idx Resource-X gate remains open");
			my $invalid_debt =
			  require_int_metric($st, 'pcm.resource_x_invalid_debt_count');
			my $retire_pending =
			  require_int_metric($st, 'pcm.resource_x_retire_pending_count');
			note(
				sprintf(
					'final: node%d pcm.resource_x_invalid_debt_count=%d pcm.resource_x_retire_pending_count=%d',
					$idx, $invalid_debt, $retire_pending));
			is($invalid_debt, 0,
				"final: node$idx has zero resource_x_invalid_debt_count")
			  or trace_invalid_debt_followup($n, $idx, $st);
			is($st->{'lmon.lmon_status'},
				'ready', "final: node$idx LMON status remains ready");
		}

		my $stopped  = eval { $cluster->stop_cluster; 1 };
		my $stop_err = $@ // '';
		chomp($stop_err);
		ok($stopped, 'final: four-node normal stop completed cleanly')
		  or diag("final stop_cluster failed: $stop_err");

		if (!$stopped)
		{
			for my $idx (0 .. 3)
			{
				my $rlog = read_log_since($nodes[$idx], $restart_off[$idx]);
				diag("final node$idx log tail: " . log_tail_excerpt($rlog));
			}
			immediate_stop_cluster($cluster, \@nodes);
		}
		else
		{
			for my $idx (0 .. 3)
			{
				my $full_log    = read_log_since($nodes[$idx], 0);
				my $restart_log = read_log_since($nodes[$idx], $restart_off[$idx]);
				like($restart_log, qr/database system is shut down/,
					"final: node$idx recorded clean database shutdown");
				unlike($full_log, $FSM_GEN0_WAIT_RE,
					"final: node$idx full log contains zero fork=1 predicate_mask=0x00000008 waits");
				unlike($full_log, $BAD_LOG_RE,
					"final: node$idx full log contains zero ERROR, FATAL, PANIC, Assertion, or abnormal shutdown markers");
			}
		}
	}
}

done_testing();
