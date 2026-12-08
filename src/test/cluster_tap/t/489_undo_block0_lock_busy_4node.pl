#!/usr/bin/env perl
# Copyright (c) 2026, pgrac contributors
# Author: SqlRush <sqlrush@gmail.com>
#
# Four-node end-to-end contention test for own undo block-zero content_lock
# serialization between high-rate commits on node0 and heavy cross-node
# visibility verdict scans (RPC2) served by node0 LMS workers.
#
# Protocol mechanism exercised without fault injection (valid on both assert
# and non-assert builds):
#   1. Start a four-node shared-configuration cluster (cluster.lms_workers=2,
#      cluster.undo_cleaner_interval_ms=200, autovacuum=off).
#   2. Create three separated tables on node0 so cross-node PCM write
#      contention does not throttle either side of the block0 lock collision:
#      - block0_churn (64 rows, 4 disjoint 16-row shards): written exclusively
#        by 4 concurrent node0 workers so node0 runs at maximum commit rate,
#        holding Block0Slots[slot].data.content_lock exclusively across BIND,
#        COMMIT, CTRC flush_sync, and segment RECYCLE/REUSE flush_sync.
#      - block0_probe (24 rows inserted on node0 by 24 separate transactions
#        into a single heap block, exceeding the 8-slot per-page ITL limit so
#        at least 16 tuples carry recycled ITL slots; never scanned on node0
#        before load): read in shared mode by 12 concurrent workers on
#        node1..node3 using one transaction per SELECT so backend-local
#        per-lxid visibility memos reset every round and each SELECT issues
#        16..24 cross-node verdict RPCs to node0 without cross-node PCM X
#        handoffs.
#      - block0_target (1,200 rows inserted on node0 across 12 transactions,
#        12 disjoint 100-row shards): updated one row per transaction by the
#        12 workers on node1..node3 using RETURNING id || '|' || v to verify
#        exact single-row visibility and monotonic value progression on every
#        single statement.
#   3. Warm up node0 with 64 sequential updates on block0_churn (crossing the
#      48-slot per-segment capacity to exercise segment allocation/recycling),
#      then run one warm-up SELECT on block0_probe from each of node1..node3 to
#      verify single-block placement (24|24|1), cache the page in S mode, and
#      align Lamport SCN clocks before the concurrent load window starts.
#   4. Run all 16 persistent psql workers plus one lightweight node0
#      pg_stat_activity ClusterUndoBuf observer concurrently for a bounded
#      duration (default 25s, configurable via PGRAC_T489_DURATION_S).
#   5. Verify:
#      - zero 53R97, zero ERROR/FATAL/PANIC/Assertion on clients and all four
#        server logs;
#      - every point UPDATE affected exactly one row with the exact expected
#        incremented value, and every block0_probe SELECT returned 24|24;
#      - post-load table totals and all 16 disjoint shard sums match the client
#        commit ledger identically on all four nodes;
#      - pg_cluster_state proves heavy node0 durable commits/fsyncs, heavy
#        node0 by-xid scans and verdict serves, heavy node1..node3 verdict
#        wire traffic, zero denied/incomplete-scan/verdict-failclosed/53R97-
#        refuse counters, zero block-scan-unavailable (resolve=4) local
#        fresh-ref C1b pair refusals across all four nodes (recording all four
#        nodes' rtvis_resolve_failclosed_count deltas via note()), and if a
#        dedicated block0 lock-busy counter is exposed, asserts it > 0;
#      - normal four-node shutdown (ClusterPRE2::stop_cluster) closes cleanly
#        with valid CLOSED writer receipts.
#
# Regression gate note:
#   This test exercises the blocking shared-lock serialization path on own
#   undo block-zero buffers during concurrent commit/CTRC writes and cross-node
#   by-xid visibility scans; enable it as a GREEN gate on branches that include
#   the blocking shared-lock serialization fix.

use strict;
use warnings;

use FindBin;
use lib "$FindBin::RealBin/../../perl";

use IPC::Run qw(run timeout);
use JSON::PP qw(decode_json encode_json);
use PostgreSQL::Test::ClusterPRE2;
use Test::More;
use Time::HiRes qw(clock_gettime CLOCK_MONOTONIC);

my $cluster;
my @nodes;
my $cluster_started = 0;

END
{
	my $status = $?;
	if ($cluster_started && defined($cluster) && $cluster->{running})
	{
		local $?;
		eval { immediate_stop_cluster($cluster, \@nodes); };
	}
	$? = $status;
}

my $DURATION_S = $ENV{PGRAC_T489_DURATION_S} // 25;
die "invalid PGRAC_T489_DURATION_S: $DURATION_S"
  unless $DURATION_S =~ /^[1-9][0-9]*$/ && $DURATION_S >= 5 && $DURATION_S <= 180;

my $NODE0_WORKERS           = 4;
my $CHURN_SHARD_ROWS        = 16;
my $CHURN_TOTAL_ROWS        = $NODE0_WORKERS * $CHURN_SHARD_ROWS;    # 64
my $PROBE_ROWS              = 24;
my $REMOTE_WORKERS_PER_NODE = 4;
my $TARGET_SHARD_ROWS       = 100;
my $TARGET_TOTAL_ROWS       = 3 * $REMOTE_WORKERS_PER_NODE * $TARGET_SHARD_ROWS;    # 1200

my $MIN_NODE0_COMMITS       = 200;
my $MIN_NODE0_BY_XID_SCANS  = 500;
my $MIN_NODE0_SERVED        = 500;
my $MIN_PEER_VERDICT_WIRE   = 100;

my $SQL_TIMEOUT_S           = 60;
my $STATE_TIMEOUT_S         = 30;
my $PRE2_DIR                = "$FindBin::RealBin/../pre2";

my @VIS53R97_REFUSE_KEYS = qw(
  cr.vis53r97_leg_invalid_scn_refuse_count
  cr.vis53r97_leg_zero_match_refuse_count
  cr.vis53r97_leg_srv_other_refuse_count
  cr.vis53r97_leg_covers_refuse_count
  cr.vis53r97_leg_multi_unresolvable_count
  cr.vis53r97_leg_xmax_unprovable_count
);

my @VIS53R97_POSITIVE_KEYS = qw(
  cr.vis53r97_leg_xmin_overlay_verdict_ask_count
  cr.vis53r97_leg_xmin_overlay_verdict_hit_count
);

my $LOCK_BUSY_KEY_RE =
  qr/^(?:undo|cr)\..*(?:block0|own_scan|content_lock).*busy.*_count$/;

my $BAD_LOG_RE =
  qr/\b53R97\b|\bERROR:|\bFATAL:|\bPANIC:|TRAP:\s+FailedAssertion|\bFailedAssertion\b|abnormal database system shutdown/;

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

sub log_tail_excerpt
{
	my ($text, $max_lines) = @_;
	$max_lines //= 20;
	return '(empty)' unless defined($text) && length($text);
	my @lines = split /\n/, $text;
	if (@lines > $max_lines)
	{
		@lines = @lines[-$max_lines .. -1];
	}
	return join(' || ', @lines);
}

sub collect_matching_lines
{
	my ($text, $re, $limit) = @_;
	$limit //= 10;
	my @hits;
	return @hits unless defined($text) && length($text);
	for my $line (split /\n/, $text)
	{
		if ($line =~ $re)
		{
			push @hits, $line;
			last if @hits >= $limit;
		}
	}
	return @hits;
}

sub dump_all_node_logs_diag
{
	my ($nodes_ref, $offsets_ref, $reason) = @_;
	diag("server log diagnostics ($reason):");
	for my $i (0 .. $#$nodes_ref)
	{
		my $off      = (ref($offsets_ref) eq 'ARRAY' && defined($offsets_ref->[$i])) ? $offsets_ref->[$i] : 0;
		my $win_log  = eval { read_log_since($nodes_ref->[$i], $off) } // '';
		my $full_log = eval { read_log_since($nodes_ref->[$i], 0) }    // '';
		my @bad_win  = collect_matching_lines($win_log,  $BAD_LOG_RE, 10);
		my @bad_full = collect_matching_lines($full_log, $BAD_LOG_RE, 10);
		diag("node$i bad load+stop lines: " . join(' || ', @bad_win)) if @bad_win;
		diag("node$i bad full log lines: " . join(' || ', @bad_full)) if @bad_full;
		diag("node$i log tail: " . log_tail_excerpt($full_log, 24));
	}
}

# Parse multi-line "local fresh-ref C1b pair refused" diagnostics in a node's
# load-window log.  Match each LOG entry to the following DETAIL line emitted
# by the same backend PID (tolerating interleaved lines from concurrent PIDs)
# so resolve=4 (TT_SCAN_UNAVAILABLE, incomplete block0 scan) is distinguished
# cleanly from resolve=1 (RECYCLED_ZERO_MATCH, conservative local refusal).
sub inspect_freshref_pair_refusals
{
	my ($log_text) = @_;
	my @lines = defined($log_text) && length($log_text) ? split(/\n/, $log_text) : ();
	my (@resolve4_hits, @resolve1_hits, @other_hits, %resolve1_pids);
	my $total = 0;

	for (my $idx = 0; $idx < @lines; $idx++)
	{
		my $line = $lines[$idx];
		next unless $line =~ /\[(\d+)\]\s+LOG:\s+.*local fresh-ref C1b pair refused/;
		my $pid = $1;
		$total++;

		my $detail_line;
		my $max_scan = ($idx + 16 < @lines) ? $idx + 16 : $#lines;
		for (my $j = $idx + 1; $j <= $max_scan; $j++)
		{
			if ($lines[$j] =~ /\[$pid\]\s+DETAIL:\s+.*PGRAC_FAMILY=TT_AUTHORITY_DIAGNOSTIC\b/)
			{
				$detail_line = $lines[$j];
				last;
			}
		}

		if (!defined($detail_line) || $detail_line !~ /\bresolve=([0-9]+)\b/)
		{
			push @other_hits,
			  sprintf('pid=%s missing_resolve_detail log=%s detail=%s',
				$pid, $line, $detail_line // '(none)');
			next;
		}

		my $resolve_code = $1 + 0;
		if ($resolve_code == 4)
		{
			push @resolve4_hits, "$line || $detail_line";
		}
		elsif ($resolve_code == 1)
		{
			push @resolve1_hits, "$line || $detail_line";
			$resolve1_pids{$pid} = 1;
		}
		else
		{
			push @other_hits, "resolve=$resolve_code $line || $detail_line";
		}
	}

	my @resolve1_pid_errors;
	if (%resolve1_pids)
	{
		for my $line (@lines)
		{
			next unless $line =~ /\[(\d+)\]/ && $resolve1_pids{$1};
			if ($line =~ $BAD_LOG_RE)
			{
				push @resolve1_pid_errors, $line;
				last if @resolve1_pid_errors >= 10;
			}
		}
	}

	return {
		total               => $total,
		resolve4_hits       => \@resolve4_hits,
		resolve1_hits       => \@resolve1_hits,
		other_hits          => \@other_hits,
		resolve1_pid_errors => \@resolve1_pid_errors,
	};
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

sub safe_cluster_state_map
{
	my ($node, @categories) = @_;
	my $map = eval { cluster_state_map($node, @categories) };
	return ref($map) eq 'HASH' ? $map : {};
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

sub opt_int_metric
{
	my ($map, $key) = @_;
	return undef unless ref($map) eq 'HASH' && exists $map->{$key};
	my $v = $map->{$key};
	return undef unless defined($v) && $v =~ /^-?[0-9]+$/;
	return $v + 0;
}

sub metric_delta
{
	my ($before, $after, $key) = @_;
	return require_int_metric($after, $key) - require_int_metric($before, $key);
}

# Execute pg_ctl actions against one or more cluster nodes through the exact
# PRE2 BlackBox / CohortEntry driver (honoring PGRAC_PRE2_BINDIR and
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
			timeout($phase_budget + 5));
	};
	my $py_eval_err = $@ // '';
	if ($py_ok && length($py_out))
	{
		my $decoded = eval { decode_json($py_out) };
		if (ref($decoded) eq 'HASH' && ref($decoded->{results}) eq 'ARRAY')
		{
			return ($decoded->{results}, '');
		}
		return (undef, "invalid JSON from PRE2 pg_ctl helper: $py_out (stderr=$py_err)");
	}
	return (undef, "PRE2 pg_ctl helper failed (err=$py_eval_err stderr=$py_err)");
}

# Stop all members immediately via the PRE2 BlackBox / CohortEntry driver with
# per-node CohortEntry retry before host-level fail_ok fallback so failure
# diagnostics and cleanup never BAIL_OUT or leak namespaced processes.
sub immediate_stop_cluster
{
	my ($cl, $nodes_ref) = @_;
	return unless defined($cl);
	my @ids = (0 .. $#$nodes_ref);
	my ($res, $err) = run_pre2_pg_ctl(
		$cl, \@ids, 'stop', [ '-m', 'immediate', '-w', '-t', '10' ],
		timeout_s     => 15,
		check_stopped => 1);
	my %stopped;
	if (defined($res))
	{
		for my $r (@$res)
		{
			my $id = $r->{id};
			next unless defined($id) && $id >= 0 && $id < @$nodes_ref;
			if ($r->{stopped})
			{
				$stopped{$id} = 1;
				eval { $nodes_ref->[$id]->_update_pid(-1); };
			}
			else
			{
				diag(sprintf(
					'PRE2 adapter immediate stop for node%d returned rc=%d err=%s',
					$id, $r->{rc} // -1, $r->{error} // ''));
			}
		}
	}
	else
	{
		diag("PRE2 adapter batch immediate stop failed: $err");
	}

	# Per-node retry through the PRE2 BlackBox / CohortEntry driver before
	# falling back to host-level pg_ctl.
	for my $i (@ids)
	{
		next if $stopped{$i};
		my ($retry_res, $retry_err) = run_pre2_pg_ctl(
			$cl, [$i], 'stop', [ '-m', 'immediate', '-w', '-t', '10' ],
			timeout_s     => 15,
			check_stopped => 1);
		if (defined($retry_res) && @{$retry_res} && $retry_res->[0]{stopped})
		{
			$stopped{$i} = 1;
			eval { $nodes_ref->[$i]->_update_pid(-1); };
		}
		else
		{
			diag(sprintf(
				'PRE2 per-node immediate stop retry for node%d failed (err=%s)',
				$i,
				$retry_err
				  || ($retry_res && @{$retry_res} ? ($retry_res->[0]{error} // '') : '')));
		}
	}

	for my $i (@ids)
	{
		next if $stopped{$i};
		eval {
			local $ENV{PATH} = (defined($ENV{PGRAC_PRE2_BINDIR}) && -d $ENV{PGRAC_PRE2_BINDIR})
			  ? "$ENV{PGRAC_PRE2_BINDIR}:$ENV{PATH}"
			  : $ENV{PATH};
			$nodes_ref->[$i]->stop('immediate', fail_ok => 1);
		};
		eval { $nodes_ref->[$i]->_update_pid(-1); };
	}
	$cl->{running} = 0;
	return;
}

# Execute the concurrent four-node workload via standard-library Python3 driving
# 16 persistent psql sessions plus 1 node0 ClusterUndoBuf wait observer.
sub run_concurrent_workload
{
	my ($cfg_ref) = @_;
	my $duration  = $cfg_ref->{duration_s};
	my $payload   = encode_json($cfg_ref);

	my $py_driver = <<'PY';
import json
import os
import re
import shutil
import subprocess
import sys
import threading
import time

req = json.load(sys.stdin)
duration_s = float(req['duration_s'])
connstrs = req['connstrs']
psql_hint = req.get('psql_cmd', 'psql')
node0_workers = int(req['node0_workers'])
churn_shard_rows = int(req['churn_shard_rows'])
remote_workers_per_node = int(req['remote_workers_per_node'])
target_shard_rows = int(req['target_shard_rows'])
probe_expected = req['probe_expected']
initial_churn_v = int(req['initial_churn_v'])
initial_target_v = int(req['initial_target_v'])
hard_timeout_s = duration_s + 45.0
abort_error_threshold = 16


def resolve_psql():
    bindir = os.environ.get('PGRAC_PRE2_BINDIR')
    if bindir:
        candidate = os.path.join(bindir, 'psql')
        if os.path.isfile(candidate) and os.access(candidate, os.X_OK):
            return candidate
    if psql_hint:
        if os.path.isabs(psql_hint) and os.path.isfile(psql_hint):
            return psql_hint
        found = shutil.which(psql_hint)
        if found:
            return found
    found = shutil.which('psql')
    if found:
        return found
    raise RuntimeError('psql binary not found via PGRAC_PRE2_BINDIR or PATH')


psql_bin = resolve_psql()
procs_lock = threading.Lock()
active_procs = []
error_lock = threading.Lock()
total_errors = 0
stop_event = threading.Event()
err_re = re.compile(r'(53R97|ERROR:|FATAL:|PANIC:|Assertion|server closed the connection)')


def register_proc(proc):
    with procs_lock:
        active_procs.append(proc)


def bump_errors(n=1):
    global total_errors
    with error_lock:
        total_errors += n
        if total_errors >= abort_error_threshold:
            stop_event.set()


def spawn_psql(connstr):
    proc = subprocess.Popen(
        [
            psql_bin,
            '-XAtq',
            '-v', 'ON_ERROR_STOP=1',
            '-v', 'VERBOSITY=verbose',
            '-d', connstr,
        ],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        bufsize=1,
    )
    register_proc(proc)
    stderr_lines = []

    def drain_stderr():
        try:
            for line in proc.stderr:
                s = line.rstrip('\r\n')
                if len(stderr_lines) < 64:
                    stderr_lines.append(s)
        except Exception:
            pass

    t = threading.Thread(target=drain_stderr, daemon=True)
    t.start()
    return proc, stderr_lines, t


def send_and_collect(proc, sql_block, sentinel):
    proc.stdin.write(sql_block)
    proc.stdin.flush()
    lines = []
    while True:
        line = proc.stdout.readline()
        if line == '':
            return False, lines
        s = line.rstrip('\r\n')
        if s == sentinel:
            return True, lines
        if s != '':
            lines.append(s)


def close_psql(proc, stderr_thread):
    try:
        if proc.poll() is None and proc.stdin is not None:
            proc.stdin.write('\\q\n')
            proc.stdin.flush()
            proc.stdin.close()
    except Exception:
        pass
    try:
        proc.wait(timeout=10)
    except subprocess.TimeoutExpired:
        try:
            proc.kill()
        except Exception:
            pass
        try:
            proc.wait(timeout=5)
        except Exception:
            pass
    if stderr_thread is not None:
        stderr_thread.join(timeout=5)
    return proc.returncode


def finalize_worker_stderr(res, stderr_lines, rc):
    res['exit_code'] = rc if rc is not None else -1
    res['stderr_sample'] = stderr_lines[:10]
    for line in stderr_lines:
        if '53R97' in line:
            res['saw_53r97'] += 1
        if err_re.search(line):
            res['error_lines'] += 1
    if res['exit_code'] != 0:
        res['client_errors'] += 1
        if res['first_error'] == '':
            res['first_error'] = (
                '; '.join(stderr_lines[:5])
                if stderr_lines
                else f'psql exited with rc={res["exit_code"]}'
            )


total_actors = node0_workers + 3 * remote_workers_per_node + 1
start_barrier = threading.Barrier(total_actors, timeout=30.0)
results_lock = threading.Lock()
node0_results = []
remote_results = []
observer_result = {
    'samples': 0,
    'cluster_undo_buf_hits': 0,
    'max_waiters': 0,
    'errors': 0,
    'first_error': '',
}


def run_node0_worker(worker_idx):
    id_lo = worker_idx * churn_shard_rows + 1
    id_hi = id_lo + churn_shard_rows - 1
    expected_v = {rid: initial_churn_v for rid in range(id_lo, id_hi + 1)}
    res = {
        'node': 0,
        'worker': worker_idx,
        'id_lo': id_lo,
        'id_hi': id_hi,
        'commits': 0,
        'bad_rowcount_updates': 0,
        'bad_value_updates': 0,
        'client_errors': 0,
        'saw_53r97': 0,
        'error_lines': 0,
        'exit_code': -1,
        'first_error': '',
        'stderr_sample': [],
    }
    proc = None
    stderr_lines = []
    stderr_thread = None
    try:
        proc, stderr_lines, stderr_thread = spawn_psql(connstrs[0])
        ok, init_lines = send_and_collect(
            proc, 'SELECT 1;\n\\echo __READY__\n', '__READY__'
        )
        if not ok or init_lines != ['1']:
            res['client_errors'] += 1
            res['first_error'] = f'handshake failed: lines={init_lines}'
            bump_errors()
            start_barrier.abort()
            return

        start_barrier.wait()
        deadline = time.monotonic() + duration_s
        step = 0
        while not stop_event.is_set() and time.monotonic() < deadline:
            rid = id_lo + (step % churn_shard_rows)
            step += 1
            next_v = expected_v[rid] + 1
            sql = (
                'BEGIN;\n'
                f"UPDATE block0_churn SET v = v + 1 WHERE id = {rid} "
                "RETURNING id::text || '|' || v::text;\n"
                'COMMIT;\n'
                '\\echo __CHURN_DONE__\n'
            )
            ok, out_lines = send_and_collect(proc, sql, '__CHURN_DONE__')
            if not ok:
                res['client_errors'] += 1
                res['first_error'] = f'churn EOF on id={rid} out={out_lines}'
                bump_errors()
                break
            if len(out_lines) != 1:
                res['bad_rowcount_updates'] += 1
                res['first_error'] = (
                    f'churn rowcount mismatch on id={rid}: got {len(out_lines)} lines ({out_lines})'
                )
                bump_errors()
                break
            want = f'{rid}|{next_v}'
            if out_lines[0] != want:
                res['bad_value_updates'] += 1
                res['first_error'] = (
                    f'churn value mismatch on id={rid}: want={want} got={out_lines[0]}'
                )
                bump_errors()
                break
            expected_v[rid] = next_v
            res['commits'] += 1
    except threading.BrokenBarrierError:
        if res['first_error'] == '':
            res['first_error'] = 'start barrier aborted'
        res['client_errors'] += 1
    except Exception as exc:
        res['client_errors'] += 1
        if res['first_error'] == '':
            res['first_error'] = str(exc)
        bump_errors()
    finally:
        if proc is not None:
            rc = close_psql(proc, stderr_thread)
            finalize_worker_stderr(res, stderr_lines, rc)
        with results_lock:
            node0_results.append(res)


def run_remote_worker(node_id, local_idx):
    global_idx = (node_id - 1) * remote_workers_per_node + local_idx
    id_lo = global_idx * target_shard_rows + 1
    id_hi = id_lo + target_shard_rows - 1
    expected_v = {rid: initial_target_v for rid in range(id_lo, id_hi + 1)}
    res = {
        'node': node_id,
        'worker': local_idx,
        'global_worker': global_idx,
        'id_lo': id_lo,
        'id_hi': id_hi,
        'probe_reads': 0,
        'commits': 0,
        'bad_probe_reads': 0,
        'bad_rowcount_updates': 0,
        'bad_value_updates': 0,
        'client_errors': 0,
        'saw_53r97': 0,
        'error_lines': 0,
        'exit_code': -1,
        'first_error': '',
        'stderr_sample': [],
    }
    proc = None
    stderr_lines = []
    stderr_thread = None
    try:
        proc, stderr_lines, stderr_thread = spawn_psql(connstrs[node_id])
        ok, init_lines = send_and_collect(
            proc, 'SELECT 1;\n\\echo __READY__\n', '__READY__'
        )
        if not ok or init_lines != ['1']:
            res['client_errors'] += 1
            res['first_error'] = f'handshake failed: lines={init_lines}'
            bump_errors()
            start_barrier.abort()
            return

        start_barrier.wait()
        deadline = time.monotonic() + duration_s
        step = 0
        while not stop_event.is_set() and time.monotonic() < deadline:
            probe_sql = (
                'BEGIN;\n'
                "SELECT count(*)::text || '|' || sum(v)::text FROM block0_probe;\n"
                'COMMIT;\n'
                '\\echo __PROBE_DONE__\n'
            )
            ok, probe_lines = send_and_collect(proc, probe_sql, '__PROBE_DONE__')
            if not ok:
                res['client_errors'] += 1
                res['first_error'] = f'probe EOF on node{node_id} out={probe_lines}'
                bump_errors()
                break
            if probe_lines != [probe_expected]:
                res['bad_probe_reads'] += 1
                res['first_error'] = (
                    f'probe mismatch on node{node_id}: want=[{probe_expected}] got={probe_lines}'
                )
                bump_errors()
                break
            res['probe_reads'] += 1

            if stop_event.is_set() or time.monotonic() >= deadline:
                break

            rid = id_lo + (step % target_shard_rows)
            step += 1
            next_v = expected_v[rid] + 1
            upd_sql = (
                'BEGIN;\n'
                f"UPDATE block0_target SET v = v + 1 WHERE id = {rid} "
                "RETURNING id::text || '|' || v::text;\n"
                'COMMIT;\n'
                '\\echo __TARGET_DONE__\n'
            )
            ok, upd_lines = send_and_collect(proc, upd_sql, '__TARGET_DONE__')
            if not ok:
                res['client_errors'] += 1
                res['first_error'] = f'target EOF on node{node_id} id={rid} out={upd_lines}'
                bump_errors()
                break
            if len(upd_lines) != 1:
                res['bad_rowcount_updates'] += 1
                res['first_error'] = (
                    f'target rowcount mismatch on node{node_id} id={rid}: '
                    f'got {len(upd_lines)} lines ({upd_lines})'
                )
                bump_errors()
                break
            want = f'{rid}|{next_v}'
            if upd_lines[0] != want:
                res['bad_value_updates'] += 1
                res['first_error'] = (
                    f'target value mismatch on node{node_id} id={rid}: want={want} got={upd_lines[0]}'
                )
                bump_errors()
                break
            expected_v[rid] = next_v
            res['commits'] += 1
    except threading.BrokenBarrierError:
        if res['first_error'] == '':
            res['first_error'] = 'start barrier aborted'
        res['client_errors'] += 1
    except Exception as exc:
        res['client_errors'] += 1
        if res['first_error'] == '':
            res['first_error'] = str(exc)
        bump_errors()
    finally:
        if proc is not None:
            rc = close_psql(proc, stderr_thread)
            finalize_worker_stderr(res, stderr_lines, rc)
        with results_lock:
            remote_results.append(res)


def run_wait_observer():
    proc = None
    stderr_lines = []
    stderr_thread = None
    try:
        proc, stderr_lines, stderr_thread = spawn_psql(connstrs[0])
        ok, init_lines = send_and_collect(
            proc, 'SELECT 1;\n\\echo __READY__\n', '__READY__'
        )
        if not ok or init_lines != ['1']:
            observer_result['errors'] += 1
            observer_result['first_error'] = f'observer handshake failed: {init_lines}'
            start_barrier.abort()
            return

        start_barrier.wait()
        deadline = time.monotonic() + duration_s
        obs_sql = (
            "SELECT count(*)::text FROM pg_stat_activity "
            "WHERE wait_event_type = 'LWLock' AND wait_event = 'ClusterUndoBuf';\n"
            '\\echo __OBS_DONE__\n'
        )
        while not stop_event.is_set() and time.monotonic() < deadline:
            ok, lines = send_and_collect(proc, obs_sql, '__OBS_DONE__')
            if not ok or len(lines) != 1 or not lines[0].isdigit():
                observer_result['errors'] += 1
                observer_result['first_error'] = f'observer query failed: ok={ok} lines={lines}'
                break
            cnt = int(lines[0])
            observer_result['samples'] += 1
            if cnt > 0:
                observer_result['cluster_undo_buf_hits'] += 1
                if cnt > observer_result['max_waiters']:
                    observer_result['max_waiters'] = cnt
            time.sleep(0.05)
    except threading.BrokenBarrierError:
        observer_result['errors'] += 1
        observer_result['first_error'] = 'observer barrier aborted'
    except Exception as exc:
        observer_result['errors'] += 1
        observer_result['first_error'] = str(exc)
    finally:
        if proc is not None:
            rc = close_psql(proc, stderr_thread)
            if rc != 0 and observer_result['first_error'] == '':
                observer_result['errors'] += 1
                observer_result['first_error'] = '; '.join(stderr_lines[:5]) or f'rc={rc}'


threads = []
for w in range(node0_workers):
    threads.append(threading.Thread(target=run_node0_worker, args=(w,), daemon=True))
for nid in (1, 2, 3):
    for w in range(remote_workers_per_node):
        threads.append(threading.Thread(target=run_remote_worker, args=(nid, w), daemon=True))
threads.append(threading.Thread(target=run_wait_observer, daemon=True))

t_start = time.monotonic()
for t in threads:
    t.start()

hard_deadline = t_start + hard_timeout_s
timed_out = False
for t in threads:
    remaining = hard_deadline - time.monotonic()
    if remaining <= 0:
        timed_out = True
        break
    t.join(timeout=remaining)
    if t.is_alive():
        timed_out = True
        break

if timed_out:
    stop_event.set()
    with procs_lock:
        for p in active_procs:
            if p.poll() is None:
                try:
                    p.kill()
                except Exception:
                    pass
    for t in threads:
        t.join(timeout=5.0)

elapsed_s = round(time.monotonic() - t_start, 3)
node0_results.sort(key=lambda r: r['worker'])
remote_results.sort(key=lambda r: r['global_worker'])

summary = {
    'elapsed_s': elapsed_s,
    'timed_out': timed_out,
    'node0_workers': node0_results,
    'remote_workers': remote_results,
    'observer': observer_result,
    'node0_total_commits': sum(r['commits'] for r in node0_results),
    'remote_total_commits': sum(r['commits'] for r in remote_results),
    'remote_total_probe_reads': sum(r['probe_reads'] for r in remote_results),
    'bad_probe_reads': sum(r['bad_probe_reads'] for r in remote_results),
    'bad_rowcount_updates': (
        sum(r['bad_rowcount_updates'] for r in node0_results)
        + sum(r['bad_rowcount_updates'] for r in remote_results)
    ),
    'bad_value_updates': (
        sum(r['bad_value_updates'] for r in node0_results)
        + sum(r['bad_value_updates'] for r in remote_results)
    ),
    'client_error_count': (
        sum(r['client_errors'] for r in node0_results)
        + sum(r['client_errors'] for r in remote_results)
    ),
    'client_53r97_count': (
        sum(r['saw_53r97'] for r in node0_results)
        + sum(r['saw_53r97'] for r in remote_results)
    ),
    'worker_nonzero_exit_count': (
        sum(1 for r in node0_results if r['exit_code'] != 0)
        + sum(1 for r in remote_results if r['exit_code'] != 0)
    ),
}
print(json.dumps(summary))
PY

	my ($py_out, $py_err) = ('', '');
	my $py_ok = eval {
		run(
			[$ENV{PYTHON} // 'python3', '-c', $py_driver],
			'<',  \$payload,
			'>',  \$py_out,
			'2>', \$py_err,
			timeout($duration + 90));
	};
	my $eval_err = $@ // '';
	die "concurrent workload driver failed (eval_err=$eval_err stderr=$py_err)"
	  unless $py_ok && length($py_out);
	my $decoded = eval { decode_json($py_out) };
	die "invalid JSON from concurrent workload driver: $py_out (stderr=$py_err)"
	  unless ref($decoded) eq 'HASH';
	return $decoded;
}

# ---------------------------------------------------------------------------
# Step 0: Start four-node shared-configuration cluster and verify readiness.
# ---------------------------------------------------------------------------
$cluster = PostgreSQL::Test::ClusterPRE2->new_cluster(
	'undo_block0_lock_busy',
	nodes               => 4,
	blackbox            => 1,
	required_operations => [],
	extra_conf          => [
		'autovacuum=off',
		'log_error_verbosity=verbose',
		'cluster.lms_workers=2',
		'cluster.undo_cleaner_interval_ms=200',
	]);

$cluster_started = 1;
$cluster->start_cluster;
@nodes = $cluster->nodes;
is(scalar(@nodes), 4, 'step 0: four-node PRE2 cluster started');

for my $i (0 .. 3)
{
	my $cfg = $nodes[$i]->safe_psql(
		'postgres',
		"SELECT current_setting('cluster.shared_config') || '|' || "
		  . "current_setting('cluster.shared_catalog') || '|' || "
		  . "current_setting('cluster.crossnode_runtime_visibility') || '|' || "
		  . "current_setting('cluster.undo_gcs_coherence') || '|' || "
		  . "current_setting('cluster.lms_workers')",
		timeout => $STATE_TIMEOUT_S);
	is($cfg, 'on|on|on|on|2',
		"step 0: node$i runtime visibility, undo coherence, and lms_workers=2 enabled");

	my $st = cluster_state_map($nodes[$i], 'pcm', 'lmon');
	is($st->{'pcm.resource_x_gate_phase'} // '', 'open',
		"step 0: node$i resource_x_gate_phase is open");
	is($st->{'lmon.lmon_status'} // '', 'ready',
		"step 0: node$i lmon_status is ready");
}

# ---------------------------------------------------------------------------
# Step 1: Create separated tables and seed tuples exclusively on node0.
# ---------------------------------------------------------------------------
$nodes[0]->safe_psql(
	'postgres',
	q{
		CREATE TABLE block0_churn (
			id  integer PRIMARY KEY,
			v   integer NOT NULL,
			pad text    NOT NULL
		) WITH (fillfactor = 80, autovacuum_enabled = false);

		CREATE TABLE block0_probe (
			id  integer PRIMARY KEY,
			v   integer NOT NULL,
			pad text    NOT NULL
		) WITH (fillfactor = 80, autovacuum_enabled = false);

		CREATE TABLE block0_target (
			id         integer PRIMARY KEY,
			v          integer NOT NULL,
			owner_node integer NOT NULL,
			pad        text    NOT NULL
		) WITH (fillfactor = 80, autovacuum_enabled = false);

		INSERT INTO block0_churn (id, v, pad)
		SELECT g, 0, repeat('c', 96)
		FROM generate_series(1, 64) AS g;
	},
	timeout => $SQL_TIMEOUT_S);

# Seed block0_probe with 24 separate node0 transactions so all 24 rows share
# one heap block with 24 distinct node0 XIDs (> 8 ITL slots, guaranteeing at
# least 16 recycled ITL slots). Do not scan block0_probe on node0 before load.
for my $id (1 .. $PROBE_ROWS)
{
	$nodes[0]->safe_psql(
		'postgres',
		"INSERT INTO block0_probe (id, v, pad) VALUES ($id, 1, repeat('p', 32))",
		timeout => $SQL_TIMEOUT_S);
}

# Seed block0_target on node0 in 12 separate 100-row transactions (one shard
# per remote worker) so initial tuple xmin values all originate from node0.
for my $g (0 .. 11)
{
	my $owner = 1 + int($g / $REMOTE_WORKERS_PER_NODE);
	my $lo    = $g * $TARGET_SHARD_ROWS + 1;
	my $hi    = $lo + $TARGET_SHARD_ROWS - 1;
	$nodes[0]->safe_psql(
		'postgres',
		"INSERT INTO block0_target (id, v, owner_node, pad) "
		  . "SELECT g, 0, $owner, repeat('t', 180) "
		  . "FROM generate_series($lo, $hi) AS g",
		timeout => $SQL_TIMEOUT_S);
}

pass('step 1: seeded block0_churn (64), block0_probe (24 tx), block0_target (1200)');

# ---------------------------------------------------------------------------
# Step 2: Warm up node0 undo segments past 48 slots and prime node1..node3.
# ---------------------------------------------------------------------------
for my $id (1 .. $CHURN_TOTAL_ROWS)
{
	my $ret = $nodes[0]->safe_psql(
		'postgres',
		"UPDATE block0_churn SET v = v + 1 WHERE id = $id "
		  . "RETURNING id::text || '|' || v::text",
		timeout => $SQL_TIMEOUT_S);
	die "warm-up churn update failed on id=$id: got=$ret"
	  unless $ret eq "$id|1";
}

# Prime node1..node3: verify all 24 block0_probe rows reside in a single heap
# page (24|24|1), warm the shared S copy, and align Lamport SCN clocks before
# launching the concurrent load window.
my $probe_expected = "$PROBE_ROWS|$PROBE_ROWS";
for my $i (1 .. 3)
{
	my $probe_check = $nodes[$i]->safe_psql(
		'postgres',
		"SELECT count(*)::text || '|' || sum(v)::text || '|' || "
		  . "count(DISTINCT split_part(trim(both '()' FROM ctid::text), ',', 1))::text "
		  . "FROM block0_probe",
		timeout => $SQL_TIMEOUT_S);
	is($probe_check, "${probe_expected}|1",
		"step 2: node$i sees all $PROBE_ROWS block0_probe rows on 1 heap block");
}

# Snapshot pre-load pg_cluster_state counters and server log offsets.
my @state_before = map { cluster_state_map($nodes[$_], 'undo', 'cr') } (0 .. 3);
my @log_offsets  = map { my $s = -s $nodes[$_]->logfile; defined($s) ? $s : 0 } (0 .. 3);

# ---------------------------------------------------------------------------
# Step 3: Run high-rate node0 commits concurrently with node1..node3 RPC2
# verdict floods and point updates.
# ---------------------------------------------------------------------------
my $psql_cmd = $nodes[0]->installed_command('psql');
my @connstrs = map { $nodes[$_]->connstr('postgres') } (0 .. 3);

my $run_res = run_concurrent_workload(
	{
		duration_s              => $DURATION_S,
		connstrs                => \@connstrs,
		psql_cmd                => $psql_cmd,
		node0_workers           => $NODE0_WORKERS,
		churn_shard_rows        => $CHURN_SHARD_ROWS,
		remote_workers_per_node => $REMOTE_WORKERS_PER_NODE,
		target_shard_rows       => $TARGET_SHARD_ROWS,
		probe_expected          => $probe_expected,
		initial_churn_v         => 1,
		initial_target_v        => 0,
	});

note(
	sprintf(
		'step 3 summary: elapsed=%.3fs node0_commits=%d remote_commits=%d '
		  . 'remote_probe_reads=%d client_53r97=%d client_errors=%d '
		  . 'bad_probe=%d bad_rowcount=%d bad_value=%d '
		  . 'observer_samples=%d ClusterUndoBuf_hits=%d max_waiters=%d',
		$run_res->{elapsed_s} // 0,
		$run_res->{node0_total_commits} // 0,
		$run_res->{remote_total_commits} // 0,
		$run_res->{remote_total_probe_reads} // 0,
		$run_res->{client_53r97_count} // 0,
		$run_res->{client_error_count} // 0,
		$run_res->{bad_probe_reads} // 0,
		$run_res->{bad_rowcount_updates} // 0,
		$run_res->{bad_value_updates} // 0,
		$run_res->{observer}{samples} // 0,
		$run_res->{observer}{cluster_undo_buf_hits} // 0,
		$run_res->{observer}{max_waiters} // 0));

if (   ($run_res->{client_error_count} // 0) > 0
	|| ($run_res->{client_53r97_count} // 0) > 0
	|| ($run_res->{bad_probe_reads} // 0) > 0
	|| ($run_res->{bad_rowcount_updates} // 0) > 0
	|| ($run_res->{bad_value_updates} // 0) > 0)
{
	for my $w (@{ $run_res->{node0_workers} }, @{ $run_res->{remote_workers} })
	{
		next unless length($w->{first_error} // '');
		diag(
			sprintf(
				'worker failure node=%d worker=%d rc=%d saw_53r97=%d err=%s stderr=%s',
				$w->{node}, $w->{worker}, $w->{exit_code}, $w->{saw_53r97},
				$w->{first_error}, join(' || ', @{ $w->{stderr_sample} // [] })));
	}
}

ok(!$run_res->{timed_out}, 'step 3: concurrent workload completed within deadline');
is($run_res->{client_53r97_count}, 0, 'step 3: zero client 53R97 errors');
is($run_res->{client_error_count}, 0, 'step 3: zero client SQL/connection errors');
is($run_res->{worker_nonzero_exit_count}, 0, 'step 3: all 16 psql workers exited with status 0');
is($run_res->{bad_probe_reads}, 0,
	"step 3: every block0_probe SELECT returned exact $probe_expected");
is($run_res->{bad_rowcount_updates}, 0,
	'step 3: every point UPDATE across all 4 nodes affected exactly 1 row');
is($run_res->{bad_value_updates}, 0,
	'step 3: every point UPDATE RETURNING value matched expected monotonic increment');
is($run_res->{observer}{errors} // 0, 0,
	'step 3: node0 wait-event observer exited cleanly without SQL errors');

cmp_ok($run_res->{node0_total_commits}, '>=', $MIN_NODE0_COMMITS,
	"step 3: node0 executed at least $MIN_NODE0_COMMITS churn commits during load");
for my $w (@{ $run_res->{node0_workers} })
{
	cmp_ok($w->{commits}, '>', 0,
		"step 3: node0 worker $w->{worker} committed churn updates");
}
for my $w (@{ $run_res->{remote_workers} })
{
	cmp_ok($w->{probe_reads}, '>', 0,
		"step 3: node$w->{node} worker $w->{worker} completed block0_probe scans");
	cmp_ok($w->{commits}, '>', 0,
		"step 3: node$w->{node} worker $w->{worker} committed point updates");
}

# ---------------------------------------------------------------------------
# Step 4: Verify pg_cluster_state contention evidence and zero refusals.
# If any node crashed during Step 3 and left pg_cluster_state unreadable or
# incomplete, dump all four server log tails before aborting so the crash
# diagnostics are never lost behind an early metric_delta() die.
# ---------------------------------------------------------------------------
my @state_after = map { safe_cluster_state_map($nodes[$_], 'undo', 'cr') } (0 .. 3);

my @required_n0_keys = qw(
  undo.tt_durable_commit_count
  undo.commit_fsync_count
  undo.tt_durable_by_xid_scan_count
  cr.cr_server_verdict_served_count
  cr.cr_server_verdict_denied_count
  cr.undo_authority_scan_incomplete_reject_count
  cr.rtvis_resolve_failclosed_count
);
my @required_peer_keys = qw(
  cr.rtvis_verdict_wire_count
  cr.rtvis_verdict_failclosed_count
  cr.rtvis_resolve_failclosed_count
);
my @busy_keys = sort grep { $_ =~ $LOCK_BUSY_KEY_RE } keys %{ $state_after[0] };

my @state_problems;
for my $i (0 .. 3)
{
	my $readable = (ref($state_after[$i]) eq 'HASH' && scalar(keys %{ $state_after[$i] }) > 0) ? 1 : 0;
	ok($readable, "step 4: node$i pg_cluster_state readable after concurrent load");
	if (!$readable)
	{
		push @state_problems, "node$i pg_cluster_state unreadable/empty";
		next;
	}
	my @keys_to_check = @VIS53R97_REFUSE_KEYS;
	if ($i == 0)
	{
		push @keys_to_check, @required_n0_keys, @busy_keys;
	}
	else
	{
		push @keys_to_check, @required_peer_keys;
	}
	for my $k (@keys_to_check)
	{
		if (!defined(opt_int_metric($state_before[$i], $k)))
		{
			push @state_problems, "node$i missing/non-int before metric $k";
		}
		if (!defined(opt_int_metric($state_after[$i], $k)))
		{
			push @state_problems, "node$i missing/non-int after metric $k";
		}
	}
}
if (@state_problems)
{
	my $summary = join('; ', @state_problems);
	dump_all_node_logs_diag(\@nodes, \@log_offsets, "step 4 pg_cluster_state incomplete: $summary");
	die "step 4 aborted because cluster state is incomplete: $summary\n";
}

my $n0_durable_commits =
  metric_delta($state_before[0], $state_after[0], 'undo.tt_durable_commit_count');
my $n0_commit_fsyncs =
  metric_delta($state_before[0], $state_after[0], 'undo.commit_fsync_count');
my $n0_by_xid_scans =
  metric_delta($state_before[0], $state_after[0], 'undo.tt_durable_by_xid_scan_count');
my $n0_verdict_served =
  metric_delta($state_before[0], $state_after[0], 'cr.cr_server_verdict_served_count');
my $n0_verdict_denied =
  metric_delta($state_before[0], $state_after[0], 'cr.cr_server_verdict_denied_count');
my $n0_scan_incomplete = metric_delta(
	$state_before[0], $state_after[0],
	'cr.undo_authority_scan_incomplete_reject_count');
my $n0_resolve_fc =
  metric_delta($state_before[0], $state_after[0], 'cr.rtvis_resolve_failclosed_count');
my $n0_seg_alloc = opt_int_metric($state_after[0], 'undo.segment_allocated_count') // -1;
my $n0_recycles =
  defined(opt_int_metric($state_before[0], 'undo.retention_recycle_count'))
  && defined(opt_int_metric($state_after[0], 'undo.retention_recycle_count'))
  ? (opt_int_metric($state_after[0], 'undo.retention_recycle_count')
	  - opt_int_metric($state_before[0], 'undo.retention_recycle_count'))
  : -1;

note(
	sprintf(
		'step 4 node0 deltas: durable_commits=%d commit_fsyncs=%d by_xid_scans=%d '
		  . 'verdict_served=%d verdict_denied=%d scan_incomplete_reject=%d '
		  . 'resolve_failclosed=%d seg_allocated=%d retention_recycles=%d',
		$n0_durable_commits, $n0_commit_fsyncs, $n0_by_xid_scans,
		$n0_verdict_served,  $n0_verdict_denied, $n0_scan_incomplete,
		$n0_resolve_fc,      $n0_seg_alloc,      $n0_recycles));

cmp_ok($n0_durable_commits, '>=', $run_res->{node0_total_commits},
	'step 4: node0 undo.tt_durable_commit_count covered all node0 commits');
cmp_ok($n0_commit_fsyncs, '>', 0,
	'step 4: node0 performed durable undo commit fsyncs during concurrent churn commits');
cmp_ok($n0_by_xid_scans, '>=', $MIN_NODE0_BY_XID_SCANS,
	"step 4: node0 performed >= $MIN_NODE0_BY_XID_SCANS own durable by-xid scans");
cmp_ok($n0_verdict_served, '>=', $MIN_NODE0_SERVED,
	"step 4: node0 LMS served >= $MIN_NODE0_SERVED cross-node visibility verdicts");
is($n0_verdict_denied, 0,
	'step 4: node0 cr.cr_server_verdict_denied_count delta is 0');
is($n0_scan_incomplete, 0,
	'step 4: node0 cr.undo_authority_scan_incomplete_reject_count delta is 0');

# Assert dedicated block0 lock-busy counter > 0 whenever exposed by the build.
if (@busy_keys)
{
	my $busy_total = 0;
	for my $k (@busy_keys)
	{
		my $d = metric_delta($state_before[0], $state_after[0], $k);
		note("step 4 lock-busy counter node0 $k delta=$d");
		$busy_total += $d;
	}
	cmp_ok($busy_total, '>', 0,
		'step 4: node0 dedicated block0 content_lock busy counter increased (> 0)');
}
else
{
	note(
		sprintf(
			'step 4: no dedicated block0 lock-busy pg_cluster_state counter exposed; '
			  . 'contention evidenced by concurrent node0 durable_commits=%d + '
			  . 'commit_fsyncs=%d + by_xid_scans=%d + ClusterUndoBuf wait samples=%d/%d',
			$n0_durable_commits, $n0_commit_fsyncs, $n0_by_xid_scans,
			$run_res->{observer}{cluster_undo_buf_hits} // 0,
			$run_res->{observer}{samples} // 0));
}

for my $i (0 .. 3)
{
	for my $rk (@VIS53R97_REFUSE_KEYS)
	{
		my $d = metric_delta($state_before[$i], $state_after[$i], $rk);
		is($d, 0, "step 4: node$i $rk delta is 0");
	}
}

for my $i (1 .. 3)
{
	my $wire =
	  metric_delta($state_before[$i], $state_after[$i], 'cr.rtvis_verdict_wire_count');
	my $v_fc = metric_delta(
		$state_before[$i], $state_after[$i], 'cr.rtvis_verdict_failclosed_count');
	my $r_fc = metric_delta(
		$state_before[$i], $state_after[$i], 'cr.rtvis_resolve_failclosed_count');
	my $ask =
	  defined(opt_int_metric($state_before[$i], $VIS53R97_POSITIVE_KEYS[0]))
	  && defined(opt_int_metric($state_after[$i], $VIS53R97_POSITIVE_KEYS[0]))
	  ? metric_delta($state_before[$i], $state_after[$i], $VIS53R97_POSITIVE_KEYS[0])
	  : -1;
	my $hit =
	  defined(opt_int_metric($state_before[$i], $VIS53R97_POSITIVE_KEYS[1]))
	  && defined(opt_int_metric($state_after[$i], $VIS53R97_POSITIVE_KEYS[1]))
	  ? metric_delta($state_before[$i], $state_after[$i], $VIS53R97_POSITIVE_KEYS[1])
	  : -1;

	note(
		sprintf(
			'step 4 node%d deltas: verdict_wire=%d verdict_failclosed=%d '
			  . 'resolve_failclosed=%d overlay_ask=%d overlay_hit=%d',
			$i, $wire, $v_fc, $r_fc, $ask, $hit));

	cmp_ok($wire, '>=', $MIN_PEER_VERDICT_WIRE,
		"step 4: node$i issued >= $MIN_PEER_VERDICT_WIRE cross-node verdict RPCs");
	is($v_fc, 0, "step 4: node$i cr.rtvis_verdict_failclosed_count delta is 0");
}

# cr.rtvis_resolve_failclosed_count also counts conservative local-origin
# self-resolution refusals during concurrent same-node pre-commit ITL windows,
# so all four nodes' counter deltas are recorded via note() above without an
# upper bound and we directly check the incomplete block-scan failure signature
# (resolve=4, TT_SCAN_UNAVAILABLE) in every node's Step 4 load-window log.
# Conservative resolve=1 (RECYCLED_ZERO_MATCH) refusals are permitted only when
# none of them results in a client error or same-PID server error.
my $client_err_total =
  ($run_res->{client_error_count} // 0)
  + ($run_res->{client_53r97_count} // 0)
  + ($run_res->{worker_nonzero_exit_count} // 0);

for my $i (0 .. 3)
{
	my $r_fc =
	  metric_delta($state_before[$i], $state_after[$i], 'cr.rtvis_resolve_failclosed_count');
	my $win_log  = read_log_since($nodes[$i], $log_offsets[$i]);
	my $ref_info = inspect_freshref_pair_refusals($win_log);
	my $n_r4     = scalar(@{ $ref_info->{resolve4_hits} });
	my $n_r1     = scalar(@{ $ref_info->{resolve1_hits} });
	my $n_other  = scalar(@{ $ref_info->{other_hits} });
	my $n_r1_err = scalar(@{ $ref_info->{resolve1_pid_errors} });

	note(
		sprintf(
			'step 4 node%d resolve_failclosed archival: counter_delta=%d '
			  . 'freshref_refused_total=%d resolve1=%d resolve4=%d other=%d '
			  . 'resolve1_pid_errors=%d client_err_total=%d',
			$i, $r_fc, $ref_info->{total}, $n_r1, $n_r4, $n_other,
			$n_r1_err, $client_err_total));

	is($n_r4, 0,
		"step 4: node$i load-window log has zero 'local fresh-ref C1b pair refused' with resolve=4 (TT_SCAN_UNAVAILABLE)")
	  or diag("node$i resolve=4 hits: " . join(' ; ', @{ $ref_info->{resolve4_hits} }));
	is($n_other, 0,
		"step 4: node$i load-window log has zero unexpected/unmatched 'local fresh-ref C1b pair refused' entries")
	  or diag("node$i unexpected freshref hits: " . join(' ; ', @{ $ref_info->{other_hits} }));

	my $r1_with_err = ($n_r1 > 0) ? ($client_err_total + $n_r1_err) : 0;
	is($r1_with_err, 0,
		"step 4: node$i resolve=1 conservative fresh-ref refusals ($n_r1) corresponded to zero client or same-PID server errors")
	  or diag(
		sprintf(
			'node%d resolve=1 error correlation: client_err_total=%d pid_errors=%s',
			$i, $client_err_total, join(' || ', @{ $ref_info->{resolve1_pid_errors} })));
}

# ---------------------------------------------------------------------------
# Step 5: Verify full data invariants independently on all four nodes.
# ---------------------------------------------------------------------------
my $expected_churn_sum  = $CHURN_TOTAL_ROWS + $run_res->{node0_total_commits};
my $expected_target_sum = $run_res->{remote_total_commits};

my $expected_churn_shards = join(
	',',
	map {
		my $w = $_;
		sprintf('%d:%d:%d', $w->{worker}, $CHURN_SHARD_ROWS, $CHURN_SHARD_ROWS + $w->{commits});
	} @{ $run_res->{node0_workers} });

my $expected_target_shards = join(
	',',
	map {
		my $w = $_;
		sprintf('%d:%d:%d', $w->{global_worker}, $TARGET_SHARD_ROWS, $w->{commits});
	} @{ $run_res->{remote_workers} });

for my $i (0 .. 3)
{
	my $inv_ok = eval {
		my $churn_tot = $nodes[$i]->safe_psql(
			'postgres',
			"SELECT count(*)::text || '|' || sum(v)::text FROM block0_churn",
			timeout => $SQL_TIMEOUT_S);
		is($churn_tot, "$CHURN_TOTAL_ROWS|$expected_churn_sum",
			"step 5: node$i block0_churn count and sum(v) match ledger");

		my $churn_shards = $nodes[$i]->safe_psql(
			'postgres',
			"SELECT string_agg(shard::text || ':' || cnt::text || ':' || total_v::text, ',' ORDER BY shard) "
			  . "FROM ( "
			  . "  SELECT ((id - 1) / $CHURN_SHARD_ROWS) AS shard, count(*) AS cnt, sum(v) AS total_v "
			  . "  FROM block0_churn GROUP BY 1 "
			  . ") s",
			timeout => $SQL_TIMEOUT_S);
		is($churn_shards, $expected_churn_shards,
			"step 5: node$i all 4 block0_churn worker shards match ledger");

		my $target_tot = $nodes[$i]->safe_psql(
			'postgres',
			"SELECT count(*)::text || '|' || sum(v)::text FROM block0_target",
			timeout => $SQL_TIMEOUT_S);
		is($target_tot, "$TARGET_TOTAL_ROWS|$expected_target_sum",
			"step 5: node$i block0_target count and sum(v) match ledger");

		my $target_shards = $nodes[$i]->safe_psql(
			'postgres',
			"SELECT string_agg(shard::text || ':' || cnt::text || ':' || total_v::text, ',' ORDER BY shard) "
			  . "FROM ( "
			  . "  SELECT ((id - 1) / $TARGET_SHARD_ROWS) AS shard, count(*) AS cnt, sum(v) AS total_v "
			  . "  FROM block0_target GROUP BY 1 "
			  . ") s",
			timeout => $SQL_TIMEOUT_S);
		is($target_shards, $expected_target_shards,
			"step 5: node$i all 12 block0_target worker shards match ledger");

		my $probe_tot = $nodes[$i]->safe_psql(
			'postgres',
			"SELECT count(*)::text || '|' || sum(v)::text FROM block0_probe",
			timeout => $SQL_TIMEOUT_S);
		is($probe_tot, $probe_expected,
			"step 5: node$i block0_probe remains intact ($probe_expected)");
		1;
	};
	if (!$inv_ok)
	{
		my $err = $@ // 'unknown error';
		chomp($err);
		dump_all_node_logs_diag(\@nodes, \@log_offsets, "step 5 node$i invariant query failed: $err");
		die "step 5 node$i invariant query failed: $err\n";
	}
}

# ---------------------------------------------------------------------------
# Step 6: Normal four-node shutdown and full server log verification.
# ---------------------------------------------------------------------------
my $receipt  = eval { $cluster->stop_cluster };
my $stop_err = $@ // '';
chomp($stop_err);
my $stop_ok = (defined($receipt) && !$stop_err) ? 1 : 0;
ok($stop_ok, 'step 6: four-node normal shutdown succeeded with CLOSED writer receipts')
  or diag("stop_cluster failed: $stop_err");
dump_all_node_logs_diag(\@nodes, \@log_offsets, "step 6 stop_cluster failed: $stop_err")
  unless $stop_ok;

for my $i (0 .. 3)
{
	my $load_and_stop_log = read_log_since($nodes[$i], $log_offsets[$i]);
	my $full_log          = read_log_since($nodes[$i], 0);
	my @bad_window        = collect_matching_lines($load_and_stop_log, $BAD_LOG_RE, 10);
	my @bad_full          = collect_matching_lines($full_log, $BAD_LOG_RE, 10);

	is(scalar(@bad_window), 0,
		"step 6: node$i load+stop log contains zero 53R97/ERROR/FATAL/PANIC/Assertion")
	  or diag("node$i bad load+stop lines: " . join(' || ', @bad_window));
	is(scalar(@bad_full), 0,
		"step 6: node$i full log contains zero 53R97/ERROR/FATAL/PANIC/Assertion")
	  or diag("node$i bad full log lines: " . join(' || ', @bad_full));

	like($full_log, qr/cluster normal-stop: protocol closed/,
		"step 6: node$i logged cluster normal-stop: protocol closed")
	  or diag("node$i log tail: " . log_tail_excerpt($full_log, 20));
	like($full_log, qr/database system is shut down/,
		"step 6: node$i logged clean shutdown")
	  or diag("node$i log tail: " . log_tail_excerpt($full_log, 20));
}

done_testing();
