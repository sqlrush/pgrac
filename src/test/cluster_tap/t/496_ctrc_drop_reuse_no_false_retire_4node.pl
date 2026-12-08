#!/usr/bin/env perl
# Copyright (c) 2026, pgrac contributors
# Author: SqlRush <sqlrush@gmail.com>
#
# Four-node shared-config (ClusterPRE2) no-injection regression test verifying
# exact SPACE-incarnation matching for KO-retired CTRC receipt discharge across
# TRUNCATE relfilenode replacement, cross-node peer DROP (ITL + Current-MX),
# and live-table mixed retention without false retirement.
#
# Scenario (standard production path, zero injection points):
#   0. Start a four-node shared-configuration cluster with autovacuum=off,
#      log_error_verbosity=verbose, and cluster.trace_normal_stop=on.
#   1. Create an unrelated REPEATABLE READ anchor table (ctrc_horizon_pin_496),
#      a TRUNCATE target table (ctrc_trunc_496), two peer-DROP tables
#      (ctrc_peer_itl_496 and ctrc_peer_mx_496), and a live control table
#      (ctrc_live_496) on node3, recording baseline relfilenodes and metrics.
#   2. Pin node3's local undo retention horizon via an open REPEATABLE READ
#      session that reads ctrc_horizon_pin_496 and ctrc_live_496, then:
#        - UPDATE ctrc_live_496 and ctrc_trunc_496 on node3;
#        - TRUNCATE ctrc_trunc_496 on node3 (retiring old relfilenode), then
#          INSERT + UPDATE the new incarnation of ctrc_trunc_496;
#        - UPDATE ctrc_peer_itl_496 on node3;
#        - create cross-node Current-MX row locks on ctrc_peer_mx_496 from
#          node2 and node3 concurrently and commit both sessions;
#        - DROP ctrc_peer_itl_496 and ctrc_peer_mx_496 from peer node1, then
#          CHECKPOINT and wait for KO drop drain on node1 and node3.
#   3. While the horizon-pin session remains open, verify node3's
#      ctrc.receipt_drop_retired_count advances (> 0), all four nodes keep
#      ctrc.receipt_drop_probe_invalid_count == 0 and zero blocked counters,
#      node3's pinned REPEATABLE READ snapshot still sees 100% pre-UPDATE
#      rows in ctrc_live_496 (zero false visibility / zero false retire), and
#      node0 observes the updated rows of the new ctrc_trunc_496 incarnation.
#   4. Commit and close the horizon-pin session, wait for normal CTRC cleanout
#      of the live tables, and verify ctrc.receipt_drop_retired_count does not
#      increase after unpinning (live + new-TRUNCATE receipts use normal path).
#   5. Run four-node ClusterPRE2::stop_cluster, assert clean normal shutdown
#      with zero PANIC/FATAL/ERROR/Assertion across all four nodes, and assert
#      per-node LOG-once for PGRAC_FAMILY=CTRC_DROP_RETIRE (<= 1 per node,
#      == 1 on every node with receipt_drop_retired_count > 0, == 0 otherwise)
#      and 0 occurrences of PGRAC_FAMILY=CTRC_DROP_RETIRE_INVALID.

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

my $CLUSTER_NAME          = 'ctrc_drop_496';
my $ROW_COUNT             = 2560;
my $MX_ROW_COUNT          = 256;
my $MIN_MAIN_BLOCKS       = 64;
my $SQL_TIMEOUT_S         = 30;
my $STATE_TIMEOUT_S       = 20;
my $CHECKPOINT_TIMEOUT_S  = 60;
my $DROP_DRAIN_TIMEOUT_S  = 25;
my $RETIRE_WAIT_TIMEOUT_S = 25;
my $PIN_EXIT_TIMEOUT_S    = 10;
my $STOP_POLL_S           = 20;
my $PRE2_DIR              = "$FindBin::RealBin/../pre2";

my $DROP_RETIRE_LOG_RE  = qr/PGRAC_FAMILY=CTRC_DROP_RETIRE\b/;
my $DROP_INVALID_LOG_RE = qr/PGRAC_FAMILY=CTRC_DROP_RETIRE_INVALID\b/;
my $BAD_LOG_RE =
  qr/NORMAL_STOP_CHECKPOINT_CONTEXT_INVALID|pre-checkpoint barrier failed|\bPANIC:|\bFATAL:|\bERROR:|TRAP:\s+FailedAssertion|\bFailedAssertion\b|Segmentation fault|abnormal database system shutdown/;

my $cluster;
my @nodes;
my $pin_session;
my $mx_sess_n2;
my $mx_sess_n3;

END
{
	my $status = $?;
	for my $sess_ref (\$mx_sess_n2, \$mx_sess_n3, \$pin_session)
	{
		if (defined($$sess_ref))
		{
			local $?;
			eval { $$sess_ref->quit; };
			undef $$sess_ref;
		}
	}
	if (defined($cluster) && $cluster->{running})
	{
		local $?;
		eval { immediate_stop_cluster($cluster, \@nodes); };
	}
	$? = $status;
}

sub format_wall_timestamp
{
	my ($sec, $usec) = gettimeofday();
	return sprintf('%s.%03d',
		strftime('%Y-%m-%d %H:%M:%S', localtime($sec)),
		int($usec / 1000));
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
	$max_lines //= 30;
	return '(empty)' unless defined($text) && length($text);
	my @lines = split /\n/, $text;
	if (@lines > $max_lines)
	{
		@lines = @lines[-$max_lines .. -1];
	}
	return join(' || ', @lines);
}

sub count_matching_lines
{
	my ($text, $re) = @_;
	return 0 unless defined($text) && length($text);
	my $count = 0;
	for my $line (split /\n/, $text)
	{
		$count++ if $line =~ $re;
	}
	return $count;
}

sub cluster_state_map
{
	my ($node, @categories) = @_;
	my $in_list = join(', ', map { "'$_'" } @categories);
	my $raw     = $node->safe_psql(
		'postgres',
		"SELECT category::text || '|' || key::text || '|' || value::text "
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

sub wait_ko_drop_pending_drained
{
	my ($node, $timeout_s) = @_;
	my $deadline   = clock_gettime(CLOCK_MONOTONIC) + $timeout_s;
	my $clean_hits = 0;
	my $last_st    = {};
	while (1)
	{
		$last_st = cluster_state_map($node, 'ko', 'ctrc');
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

# Wait until (receipt_drop_retired_count, receipt_applied, participant_draining)
# satisfies any supplied bounds and stays unchanged while cleaner_attempt_count
# advances by at least ($applied + 32) over at least ($applied/32 * 0.25 + 0.5)s.
# That guarantees more than one full CTRC_CLEANER_RECEIPT_BATCH (32) sweep has
# completed with zero further change, draining all transient newest-UBA and
# dropped-table receipts so only horizon-pinned HISTORY_FLOOR receipts remain.
sub wait_ctrc_pinned_settled
{
	my ($node, $min_retired, $max_applied, $max_draining, $timeout_s) = @_;
	my $deadline = clock_gettime(CLOCK_MONOTONIC) + $timeout_s;
	my $last_st  = {};
	my ($stable_key, $stable_since, $stable_attempts);

	while (1)
	{
		my $now = clock_gettime(CLOCK_MONOTONIC);
		$last_st = cluster_state_map($node, 'ctrc');
		my $ret      = require_int_metric($last_st, 'ctrc.receipt_drop_retired_count');
		my $applied  = require_int_metric($last_st, 'ctrc.receipt_applied');
		my $draining = require_int_metric($last_st, 'ctrc.participant_draining');
		my $attempts = require_int_metric($last_st, 'ctrc.cleaner_attempt_count');

		my $meets = 1;
		$meets = 0 if defined($min_retired)  && $ret < $min_retired;
		$meets = 0 if defined($max_applied)  && $applied > $max_applied;
		$meets = 0 if defined($max_draining) && $draining > $max_draining;

		if ($meets)
		{
			my $key = "$ret|$applied|$draining";
			if (!defined($stable_key) || $key ne $stable_key)
			{
				$stable_key      = $key;
				$stable_since    = $now;
				$stable_attempts = $attempts;
			}
			else
			{
				my $need_s        = ($applied / 32.0) * 0.25 + 0.5;
				my $need_attempts = $applied + 32;
				return $last_st
				  if ($now - $stable_since) >= $need_s
				  && ($attempts - $stable_attempts) >= $need_attempts;
			}
		}
		else
		{
			undef $stable_key;
			undef $stable_since;
			undef $stable_attempts;
		}
		last if $now >= $deadline;
		sleep(0.15);
	}
	return $last_st;
}

sub wait_ctrc_applied_drained
{
	my ($node, $timeout_s) = @_;
	my $deadline   = clock_gettime(CLOCK_MONOTONIC) + $timeout_s;
	my $clean_hits = 0;
	my $last_st    = {};
	while (1)
	{
		$last_st = cluster_state_map($node, 'ctrc');
		my $applied  = require_int_metric($last_st, 'ctrc.receipt_applied');
		my $draining = require_int_metric($last_st, 'ctrc.participant_draining');
		if ($applied == 0 && $draining == 0)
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

sub wait_backend_gone
{
	my ($node, $pid, $timeout_s) = @_;
	my $deadline = clock_gettime(CLOCK_MONOTONIC) + $timeout_s;
	while (1)
	{
		my $cnt = $node->safe_psql(
			'postgres',
			"SELECT count(*)::text FROM pg_stat_activity WHERE pid = $pid",
			timeout => $STATE_TIMEOUT_S);
		return 1 if defined($cnt) && $cnt eq '0';
		last if clock_gettime(CLOCK_MONOTONIC) >= $deadline;
		sleep(0.1);
	}
	return 0;
}

sub run_pre2_pg_ctl
{
	my ($cl, $node_ids_ref, $action, $extra_args_ref, %opts) = @_;
	my $cmd_timeout_s = $opts{timeout_s}     // 15;
	my $check_stopped = $opts{check_stopped} ? 1 : 0;
	my @ids           = @$node_ids_ref;
	my $phase_budget  = scalar(@ids) * $cmd_timeout_s + 30;
	$phase_budget = 45 if $phase_budget < 45;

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
    entry = {'id': nid, 'rc': -1, 'stopped': False, 'stdout': '', 'stderr': '', 'error': ''}
    if node is None:
        entry['error'] = f'unknown node id {nid}'
        results.append(entry)
        continue
    try:
        argv = [action, '-D', node['data_dir']]
        if action == 'start':
            argv.extend(['-l', node['logfile']])
        argv.extend(extra_args)
        res = driver.command('pg_ctl', argv, check=False, seconds=cmd_timeout)
        entry['rc'] = res.returncode
        entry['stdout'] = (res.stdout or '').strip()
        entry['stderr'] = (res.stderr or '').strip()
        if check_stopped:
            entry['stopped'] = driver.is_stopped(node)
        if res.returncode != 0:
            entry['error'] = entry['stderr'] or entry['stdout']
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
			timeout($phase_budget + 15));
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

sub wait_nodes_stopped
{
	my ($cl, $nodes_ref, $timeout_s) = @_;
	my @members  = @$nodes_ref;
	my @ids      = (0 .. $#members);
	my $deadline = clock_gettime(CLOCK_MONOTONIC) + $timeout_s;
	my %stopped;
	my $last_err = '';

	while (1)
	{
		my @pending = grep { !$stopped{$_} } @ids;
		return (\%stopped, '') unless @pending;

		my ($res, $err) = run_pre2_pg_ctl(
			$cl, \@pending, 'status', [],
			timeout_s     => 10,
			check_stopped => 1);
		$last_err = $err if defined($err) && length($err);
		if (defined($res))
		{
			for my $entry (@$res)
			{
				my $nid = $entry->{id};
				if ($entry->{stopped} && !-e ($members[$nid]->data_dir . '/postmaster.pid'))
				{
					$stopped{$nid} = 1;
				}
			}
		}
		last if scalar(keys %stopped) == scalar(@ids);
		last if clock_gettime(CLOCK_MONOTONIC) >= $deadline;
		sleep(0.2);
	}
	return (\%stopped, $last_err);
}

sub immediate_stop_cluster
{
	my ($cl, $nodes_ref) = @_;
	return unless defined($cl);
	my @members = ref($nodes_ref) eq 'ARRAY' ? @$nodes_ref : ();
	my @all_ids = (0 .. $#members);
	my %stopped;
	if (@all_ids && defined($cl->{layout}))
	{
		my (undef, $send_err) = run_pre2_pg_ctl(
			$cl, \@all_ids, 'stop', ['-m', 'immediate', '-W'],
			timeout_s     => 15,
			check_stopped => 0);
		diag("immediate_stop_cluster send warning: $send_err")
		  if defined($send_err) && length($send_err);

		my ($done_ref, $wait_err) = wait_nodes_stopped($cl, \@members, $STOP_POLL_S);
		%stopped = %$done_ref if defined($done_ref);
		diag("immediate_stop_cluster wait warning: $wait_err")
		  if defined($wait_err) && length($wait_err);

		for my $idx (@all_ids)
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
				diag("immediate_stop_cluster node$idx retry warning: $retry_err");
			}
		}
	}
	for my $idx (@all_ids)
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
# Step 0: Start 4-node shared-config cluster with autovacuum off.
# ---------------------------------------------------------------------------
$cluster = PostgreSQL::Test::ClusterPRE2->new_cluster(
	$CLUSTER_NAME,
	nodes      => 4,
	extra_conf => [
		'autovacuum = off',
		'log_error_verbosity = verbose',
		'cluster.trace_normal_stop = on',
	]);
@nodes = @{ $cluster->{nodes} };
my ($node0, $node1, $node2, $node3) = @nodes;

$cluster->start_cluster;

for my $idx (0 .. 3)
{
	my $n = $nodes[$idx];
	is($n->safe_psql('postgres', 'SHOW cluster.shared_config', timeout => $SQL_TIMEOUT_S),
		'on', "step 0: node$idx runs with cluster.shared_config = on");
	is($n->safe_psql('postgres', 'SHOW cluster.shared_catalog', timeout => $SQL_TIMEOUT_S),
		'on', "step 0: node$idx runs with cluster.shared_catalog = on");
	my $st = cluster_state_map($n, 'pcm', 'lmon', 'lms', 'ctrc');
	is($st->{'pcm.resource_x_gate_phase'},
		'open', "step 0: node$idx Resource-X gate is open");
	is($st->{'lmon.lmon_status'},
		'ready', "step 0: node$idx LMON status is ready");
	is($st->{'lms.lms_state'},
		'ready', "step 0: node$idx LMS state is ready");
	is(require_int_metric($st, 'ctrc.receipt_drop_retired_count'),
		0, "step 0: node$idx ctrc.receipt_drop_retired_count starts at 0");
	is(require_int_metric($st, 'ctrc.receipt_drop_probe_invalid_count'),
		0, "step 0: node$idx ctrc.receipt_drop_probe_invalid_count starts at 0");
}

# ---------------------------------------------------------------------------
# Step 1: Create anchor, TRUNCATE, peer-DROP (ITL + MX), and live tables.
# ---------------------------------------------------------------------------
$node3->safe_psql(
	'postgres',
	"CREATE TABLE ctrc_horizon_pin_496 (id integer NOT NULL);\n"
	  . "INSERT INTO ctrc_horizon_pin_496 VALUES (1);\n"
	  . "CREATE TABLE ctrc_live_496 (id integer NOT NULL, pad text NOT NULL);\n"
	  . "INSERT INTO ctrc_live_496\n"
	  . "SELECT g, repeat('l', 240) FROM generate_series(1, $ROW_COUNT) g;\n"
	  . "CREATE TABLE ctrc_trunc_496 (id integer NOT NULL, pad text NOT NULL);\n"
	  . "INSERT INTO ctrc_trunc_496\n"
	  . "SELECT g, repeat('t', 240) FROM generate_series(1, $ROW_COUNT) g;\n"
	  . "CREATE TABLE ctrc_peer_itl_496 (id integer NOT NULL, pad text NOT NULL);\n"
	  . "INSERT INTO ctrc_peer_itl_496\n"
	  . "SELECT g, repeat('p', 240) FROM generate_series(1, $ROW_COUNT) g;\n"
	  . "CREATE TABLE ctrc_peer_mx_496 (id integer PRIMARY KEY, pad text NOT NULL);\n"
	  . "INSERT INTO ctrc_peer_mx_496\n"
	  . "SELECT g, repeat('m', 120) FROM generate_series(1, $MX_ROW_COUNT) g;",
	timeout => $SQL_TIMEOUT_S);

for my $tbl (qw(ctrc_live_496 ctrc_trunc_496 ctrc_peer_itl_496))
{
	my $blocks = $node3->safe_psql(
		'postgres',
		"SELECT (pg_relation_size('$tbl', 'main') / current_setting('block_size')::bigint)::text",
		timeout => $SQL_TIMEOUT_S);
	cmp_ok($blocks, '>=', $MIN_MAIN_BLOCKS,
		"step 1: $tbl spans at least $MIN_MAIN_BLOCKS MAIN blocks ($blocks)");
}

my $trunc_relnode_before = $node3->safe_psql(
	'postgres',
	"SELECT relfilenode::text FROM pg_class WHERE oid = 'ctrc_trunc_496'::regclass",
	timeout => $SQL_TIMEOUT_S);
like($trunc_relnode_before, qr/^[1-9][0-9]*$/,
	"step 1: recorded initial ctrc_trunc_496 relfilenode ($trunc_relnode_before)");

# Advance local SCN on every node (> 0) so all four nodes emit UNDO_HORIZON
# reports and drain any bulk-create CTRC receipts before taking baselines.
for my $idx (0 .. 3)
{
	my $val = 10 + $idx;
	$nodes[$idx]->safe_psql(
		'postgres',
		"INSERT INTO ctrc_horizon_pin_496 VALUES ($val);",
		timeout => $SQL_TIMEOUT_S);
}

for my $idx (0 .. 3)
{
	my $st = wait_ctrc_applied_drained($nodes[$idx], $RETIRE_WAIT_TIMEOUT_S);
	is(require_int_metric($st, 'ctrc.receipt_applied'),
		0, "step 1: node$idx ctrc.receipt_applied drained to 0 before baseline");
	is(require_int_metric($st, 'ctrc.participant_draining'),
		0, "step 1: node$idx ctrc.participant_draining drained to 0 before baseline");
}

my @base_ctrc    = map { cluster_state_map($nodes[$_], 'ctrc') } (0 .. 3);
my $n1_ko_before = cluster_state_map($node1, 'ko');
my $n3_ko_before = cluster_state_map($node3, 'ko');

# ---------------------------------------------------------------------------
# Step 2: Pin node3's undo retention horizon, run mixed live + TRUNCATE +
#         peer-DROP (ITL + Current-MX) workload, and drain KO drops.
# ---------------------------------------------------------------------------
$pin_session = $node3->background_psql(
	'postgres',
	timeout      => 180,
	on_error_die => 1);
$pin_session->query_safe('BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ');
my $pin_anchor_cnt = $pin_session->query_safe('SELECT count(*)::text FROM ctrc_horizon_pin_496');
my $pin_live_before = $pin_session->query_safe(
	"SELECT count(*)::text FROM ctrc_live_496 WHERE pad = repeat('l', 240)");
my $pin_pid      = $pin_session->query_safe('SELECT pg_backend_pid()::text');
my $pin_start_ts = format_wall_timestamp();

is($pin_anchor_cnt, '5',
	'step 2: horizon-pin REPEATABLE READ session observed all 5 ctrc_horizon_pin_496 rows');
is($pin_live_before, "$ROW_COUNT",
	"step 2: horizon-pin snapshot observed all $ROW_COUNT initial ctrc_live_496 rows");
like($pin_pid, qr/^[1-9][0-9]*$/,
	"step 2: captured node3 horizon-pin backend pid ($pin_pid)");
note("step 2 horizon-pin started: pid=$pin_pid ts=$pin_start_ts");

# 2a. Update live control table first and wait for steady state so transient
#     newest-UBA receipts are cleared by the normal cleaner, leaving pure
#     horizon-pinned live receipts. Then update old incarnation of
#     ctrc_trunc_496 and wait for steady state to measure its pure pinned delta.
$node3->safe_psql(
	'postgres',
	"UPDATE ctrc_live_496 SET pad = repeat('L', 240) WHERE id % 20 = 1;",
	timeout => $SQL_TIMEOUT_S);
my $n3_pre_trunc = wait_ctrc_pinned_settled(
	$node3, undef, undef, undef, $RETIRE_WAIT_TIMEOUT_S);
my $applied_pre_trunc = require_int_metric($n3_pre_trunc, 'ctrc.receipt_applied');
my $retired_pre_trunc = require_int_metric($n3_pre_trunc, 'ctrc.receipt_drop_retired_count');
cmp_ok($applied_pre_trunc, '>', 0,
	"step 2a: node3 live-table UPDATE settled with horizon-pinned CTRC receipts ($applied_pre_trunc)");

$node3->safe_psql(
	'postgres',
	"UPDATE ctrc_trunc_496 SET pad = repeat('T', 240) WHERE id % 20 = 1;",
	timeout => $SQL_TIMEOUT_S);
my $n3_post_trunc_upd = wait_ctrc_pinned_settled(
	$node3, undef, undef, undef, $RETIRE_WAIT_TIMEOUT_S);
my $k_trunc_pinned =
  require_int_metric($n3_post_trunc_upd, 'ctrc.receipt_applied') - $applied_pre_trunc;
cmp_ok($k_trunc_pinned, '>', 0,
	"step 2a: node3 ctrc_trunc_496 UPDATE settled with horizon-pinned CTRC receipts before TRUNCATE (k_trunc_pinned=$k_trunc_pinned)");

# 2b. TRUNCATE ctrc_trunc_496 (old relfilenode retires), checkpoint/drain KO,
#     wait for steady state with all k_trunc_pinned old-incarnation receipts
#     discharged, then write the new incarnation and settle node3's live
#     horizon-pinned baseline before peer DROP.
$node3->safe_psql(
	'postgres',
	'TRUNCATE TABLE ctrc_trunc_496;',
	timeout => $SQL_TIMEOUT_S);
my $trunc_relnode_after = $node3->safe_psql(
	'postgres',
	"SELECT relfilenode::text FROM pg_class WHERE oid = 'ctrc_trunc_496'::regclass",
	timeout => $SQL_TIMEOUT_S);
like($trunc_relnode_after, qr/^[1-9][0-9]*$/,
	"step 2b: recorded post-TRUNCATE ctrc_trunc_496 relfilenode ($trunc_relnode_after)");
isnt($trunc_relnode_after, $trunc_relnode_before,
	'step 2b: TRUNCATE replaced ctrc_trunc_496 relfilenode');

$node3->safe_psql('postgres', 'CHECKPOINT', timeout => $CHECKPOINT_TIMEOUT_S);
my $n3_ko_after_trunc = wait_ko_drop_pending_drained($node3, $DROP_DRAIN_TIMEOUT_S);
is($n3_ko_after_trunc->{'ko.drop_pending_locator'},
	undef, 'step 2b: node3 ko.drop_pending_locator drained after TRUNCATE');

my $n3_after_trunc_retire = wait_ctrc_pinned_settled(
	$node3, $retired_pre_trunc + $k_trunc_pinned, undef, undef, $RETIRE_WAIT_TIMEOUT_S);
cmp_ok(
	require_int_metric($n3_after_trunc_retire, 'ctrc.receipt_drop_retired_count'),
	'>=',
	$retired_pre_trunc + $k_trunc_pinned,
	"step 2b: node3 discharged all $k_trunc_pinned pinned old-incarnation TRUNCATE receipts before new-incarnation writes");

$node3->safe_psql(
	'postgres',
	"INSERT INTO ctrc_trunc_496\n"
	  . "SELECT g, repeat('n', 240) FROM generate_series(1, 256) g;\n"
	  . "UPDATE ctrc_trunc_496 SET pad = repeat('N', 240) WHERE id % 4 = 1;",
	timeout => $SQL_TIMEOUT_S);

my $n3_pre_peer = wait_ctrc_pinned_settled(
	$node3, undef, undef, undef, $RETIRE_WAIT_TIMEOUT_S);
my $n3_live_applied     = require_int_metric($n3_pre_peer, 'ctrc.receipt_applied');
my $n3_live_draining    = require_int_metric($n3_pre_peer, 'ctrc.participant_draining');
my $n3_retired_pre_peer = require_int_metric($n3_pre_peer, 'ctrc.receipt_drop_retired_count');
cmp_ok($n3_live_applied, '>', $applied_pre_trunc,
	"step 2b: new ctrc_trunc_496 incarnation writes settled with horizon-pinned live receipts ($n3_live_applied > $applied_pre_trunc)");

# 2c. Write ITL receipts on ctrc_peer_itl_496 and wait for steady state so
#     k_peer_itl_pinned measures pure horizon-pinned receipts before starting
#     concurrent Current-MX sessions and peer DROP on node1.
$node3->safe_psql(
	'postgres',
	"UPDATE ctrc_peer_itl_496 SET pad = repeat('P', 240) WHERE id % 20 = 1;",
	timeout => $SQL_TIMEOUT_S);
my $n3_post_peer_itl = wait_ctrc_pinned_settled(
	$node3, undef, undef, undef, $RETIRE_WAIT_TIMEOUT_S);
my $k_peer_itl_pinned =
  require_int_metric($n3_post_peer_itl, 'ctrc.receipt_applied') - $n3_live_applied;
cmp_ok($k_peer_itl_pinned, '>', 0,
	"step 2c: node3 ctrc_peer_itl_496 UPDATE settled with horizon-pinned CTRC receipts before peer DROP (k_peer_itl_pinned=$k_peer_itl_pinned)");

$mx_sess_n2 = $node2->background_psql('postgres', timeout => 60, on_error_die => 1);
$mx_sess_n3 = $node3->background_psql('postgres', timeout => 60, on_error_die => 1);
$mx_sess_n2->query_safe('BEGIN');
$mx_sess_n3->query_safe('BEGIN');
my $mx_n2_locked = $mx_sess_n2->query_safe(
	'SELECT count(*)::text FROM (SELECT id FROM ctrc_peer_mx_496 WHERE id <= 64 ORDER BY id FOR KEY SHARE) s');
my $mx_n3_locked = $mx_sess_n3->query_safe(
	'SELECT count(*)::text FROM (SELECT id FROM ctrc_peer_mx_496 WHERE id <= 64 ORDER BY id FOR SHARE) s');
is($mx_n2_locked, '64', 'step 2c: node2 acquired FOR KEY SHARE locks on 64 ctrc_peer_mx_496 rows');
is($mx_n3_locked, '64', 'step 2c: node3 acquired concurrent FOR SHARE locks on 64 ctrc_peer_mx_496 rows');
$mx_sess_n2->query_safe('COMMIT');
$mx_sess_n3->query_safe('COMMIT');
$mx_sess_n2->quit;
$mx_sess_n3->quit;
undef $mx_sess_n2;
undef $mx_sess_n3;

$node1->safe_psql(
	'postgres',
	"DROP TABLE ctrc_peer_itl_496;\nDROP TABLE ctrc_peer_mx_496;",
	timeout => $SQL_TIMEOUT_S);

for my $tbl (qw(ctrc_peer_itl_496 ctrc_peer_mx_496))
{
	my $reg = $node3->safe_psql(
		'postgres',
		"SELECT coalesce(to_regclass('$tbl')::text, '')",
		timeout => $STATE_TIMEOUT_S);
	is($reg, '', "step 2c: $tbl is absent from node3 catalog after peer DROP on node1");
}

$node1->safe_psql('postgres', 'CHECKPOINT', timeout => $CHECKPOINT_TIMEOUT_S);
$node3->safe_psql('postgres', 'CHECKPOINT', timeout => $CHECKPOINT_TIMEOUT_S);
my $n1_ko_after = wait_ko_drop_pending_drained($node1, $DROP_DRAIN_TIMEOUT_S);
my $n3_ko_after = wait_ko_drop_pending_drained($node3, $DROP_DRAIN_TIMEOUT_S);
is($n1_ko_after->{'ko.drop_pending_locator'},
	undef, 'step 2c: node1 ko.drop_pending_locator drained to empty');
is($n3_ko_after->{'ko.drop_pending_locator'},
	undef, 'step 2c: node3 ko.drop_pending_locator drained to empty');
is(
	sum_prefix_counters($n1_ko_after, 'ko.native_failure_')
	  - sum_prefix_counters($n1_ko_before, 'ko.native_failure_'),
	0,
	'step 2c: node1 ko.native_failure_*_count delta is 0');
is(
	sum_prefix_counters($n3_ko_after, 'ko.native_failure_')
	  - sum_prefix_counters($n3_ko_before, 'ko.native_failure_'),
	0,
	'step 2c: node3 ko.native_failure_*_count delta is 0');

# ---------------------------------------------------------------------------
# Step 3: While horizon pin is still open, wait for EVERY dropped-table
#         receipt (TRUNCATE + peer ITL + peer MX) to finish discharging
#         across all relevant nodes before sampling @retired_before_unpin.
# ---------------------------------------------------------------------------
# node0 never wrote and node2 only locked the dropped ctrc_peer_mx_496, so
# both must fully drain before we freeze @retired_before_unpin. (node1 ran
# DROP TABLE and retains live catalog-table receipts until unpinning.)
for my $idx (0, 2)
{
	my $st = wait_ctrc_applied_drained($nodes[$idx], $RETIRE_WAIT_TIMEOUT_S);
	is(require_int_metric($st, 'ctrc.receipt_applied'),
		0, "step 3: node$idx ctrc.receipt_applied drained to 0 after peer DROP");
	is(require_int_metric($st, 'ctrc.participant_draining'),
		0, "step 3: node$idx ctrc.participant_draining drained to 0 after peer DROP");
}

my $n3_base_retired = require_int_metric($base_ctrc[3], 'ctrc.receipt_drop_retired_count');
my $n3_pinned_ctrc  = wait_ctrc_pinned_settled(
	$node3, $n3_retired_pre_peer + $k_peer_itl_pinned,
	$n3_live_applied, $n3_live_draining, $RETIRE_WAIT_TIMEOUT_S);
my $n3_retired_after_peer =
  require_int_metric($n3_pinned_ctrc, 'ctrc.receipt_drop_retired_count');
my $n3_applied_after_peer  = require_int_metric($n3_pinned_ctrc, 'ctrc.receipt_applied');
my $n3_draining_after_peer = require_int_metric($n3_pinned_ctrc, 'ctrc.participant_draining');
my $n3_retired_pinned      = $n3_retired_after_peer - $n3_base_retired;

cmp_ok($n3_retired_after_peer, '>=', $n3_retired_pre_peer + $k_peer_itl_pinned,
	"step 3: node3 peer DROP independently discharged >= $k_peer_itl_pinned pinned receipts ($n3_retired_pre_peer -> $n3_retired_after_peer)");
cmp_ok($n3_applied_after_peer, '<=', $n3_live_applied,
	"step 3: node3 dropped-table applied receipts settled back to live baseline ($n3_applied_after_peer <= $n3_live_applied)");
cmp_ok($n3_draining_after_peer, '<=', $n3_live_draining,
	"step 3: node3 dropped-table draining participants settled back to live baseline ($n3_draining_after_peer <= $n3_live_draining)");
cmp_ok($n3_retired_pinned, '>=', $k_trunc_pinned + $k_peer_itl_pinned,
	"step 3: node3 total drop-retired delta covers TRUNCATE + peer DROP pinned receipts (delta=$n3_retired_pinned)");

my @retired_before_unpin;
for my $idx (0 .. 3)
{
	my $st = cluster_state_map($nodes[$idx], 'ctrc');
	my $ret = require_int_metric($st, 'ctrc.receipt_drop_retired_count');
	my $inv = require_int_metric($st, 'ctrc.receipt_drop_probe_invalid_count');
	push @retired_before_unpin, $ret;
	is($inv - require_int_metric($base_ctrc[$idx], 'ctrc.receipt_drop_probe_invalid_count'),
		0, "step 3: node$idx ctrc.receipt_drop_probe_invalid_count delta is 0");
	is(require_int_metric($st, 'ctrc.participant_blocked'),
		0, "step 3: node$idx ctrc.participant_blocked is 0");
	is(require_int_metric($st, 'ctrc.receipt_blocked'),
		0, "step 3: node$idx ctrc.receipt_blocked is 0");
	is(require_int_metric($st, 'ctrc.origin_blocked'),
		0, "step 3: node$idx ctrc.origin_blocked is 0");
}

# Live control table snapshot consistency while pinned (zero false visibility).
my $pin_live_after = $pin_session->query_safe(
	"SELECT count(*)::text FROM ctrc_live_496 WHERE pad = repeat('l', 240)");
is($pin_live_after, "$ROW_COUNT",
	"step 3: pinned REPEATABLE READ snapshot still sees all $ROW_COUNT pre-UPDATE rows in ctrc_live_496");
my $pin_live_false = $pin_session->query_safe(
	"SELECT count(*)::text FROM ctrc_live_496 WHERE pad = repeat('L', 240)");
is($pin_live_false, '0',
	'step 3: pinned REPEATABLE READ snapshot sees 0 post-UPDATE rows in ctrc_live_496');

# Cross-node visibility of live table and new TRUNCATE incarnation from node0.
my $n0_trunc_updated = $node0->safe_psql(
	'postgres',
	"SELECT count(*)::text FROM ctrc_trunc_496 WHERE pad = repeat('N', 240)",
	timeout => $SQL_TIMEOUT_S);
is($n0_trunc_updated, '64',
	'step 3: node0 observes all 64 updated rows in new ctrc_trunc_496 incarnation');
my $n0_live_updated = $node0->safe_psql(
	'postgres',
	"SELECT count(*)::text FROM ctrc_live_496 WHERE pad = repeat('L', 240)",
	timeout => $SQL_TIMEOUT_S);
is($n0_live_updated, '128',
	'step 3: node0 observes all 128 updated rows in live ctrc_live_496');

# ---------------------------------------------------------------------------
# Step 4: Release horizon pin, wait for normal cleanout of live tables, and
#         confirm drop-retired counters do not advance for live tables.
# ---------------------------------------------------------------------------
$pin_session->query_safe('COMMIT');
$pin_session->quit;
undef $pin_session;
ok(wait_backend_gone($node3, $pin_pid, $PIN_EXIT_TIMEOUT_S),
	"step 4: horizon-pin backend pid $pin_pid exited pg_stat_activity");

# Advance every node's local SCN past Step 2's commits so the cluster undo
# retention floor unblocks normal HISTORY_FLOOR cleanout of all live tables
# (including node1's catalog-table receipts and node3's live/new-TRUNCATE rows).
for my $idx (0 .. 3)
{
	my $val = 20 + $idx;
	$nodes[$idx]->safe_psql(
		'postgres',
		"INSERT INTO ctrc_horizon_pin_496 VALUES ($val);",
		timeout => $SQL_TIMEOUT_S);
}

for my $idx (0 .. 3)
{
	my $st = wait_ctrc_applied_drained($nodes[$idx], $RETIRE_WAIT_TIMEOUT_S);
	is(require_int_metric($st, 'ctrc.receipt_applied'),
		0, "step 4: node$idx live-table CTRC receipts drained to 0 after unpinning");
	is(require_int_metric($st, 'ctrc.participant_draining'),
		0, "step 4: node$idx CTRC draining participants drained to 0 after unpinning");
}

my @final_retired_delta;
for my $idx (0 .. 3)
{
	my $st = cluster_state_map($nodes[$idx], 'ctrc');
	my $cur = require_int_metric($st, 'ctrc.receipt_drop_retired_count');
	my $inv = require_int_metric($st, 'ctrc.receipt_drop_probe_invalid_count');
	is($cur, $retired_before_unpin[$idx],
		"step 4: node$idx ctrc.receipt_drop_retired_count did not grow after unpinning live tables ($cur)");
	is($inv - require_int_metric($base_ctrc[$idx], 'ctrc.receipt_drop_probe_invalid_count'),
		0, "step 4: node$idx ctrc.receipt_drop_probe_invalid_count remains 0 after unpinning");
	push @final_retired_delta,
	  $cur - require_int_metric($base_ctrc[$idx], 'ctrc.receipt_drop_retired_count');
}

# ---------------------------------------------------------------------------
# Step 5: Execute four-node normal stop and verify clean logs + per-node
#         LOG-once invariant.
# ---------------------------------------------------------------------------
my @stop_off = map { log_size($nodes[$_]) } (0 .. 3);
my $stopped  = eval { $cluster->stop_cluster; 1 };
my $stop_err = $@ // '';
chomp($stop_err);

my @full_logs = map { read_log_since($nodes[$_], 0) } (0 .. 3);
my @stop_logs = map { read_log_since($nodes[$_], $stop_off[$_]) } (0 .. 3);

ok($stopped,
	'step 5: four-node normal stop completed cleanly after TRUNCATE + peer DROP + live mix')
  or diag("step 5 stop_cluster failed: $stop_err");

if (!$stopped)
{
	for my $idx (0 .. 3)
	{
		diag("node$idx log tail: " . log_tail_excerpt($stop_logs[$idx], 30));
	}
	immediate_stop_cluster($cluster, \@nodes);
}
else
{
	my $nodes_with_retire = 0;
	for my $idx (0 .. 3)
	{
		like($stop_logs[$idx], qr/cluster normal-stop: protocol closed/,
			"step 5: node$idx closed the normal-stop protocol cleanly");
		like($stop_logs[$idx], qr/database system is shut down/,
			"step 5: node$idx recorded clean database shutdown");
		unlike($full_logs[$idx], $BAD_LOG_RE,
			"step 5: node$idx full log contains zero ERROR, FATAL, PANIC, Assertion, or abnormal shutdown markers");

		my $retire_logs  = count_matching_lines($full_logs[$idx], $DROP_RETIRE_LOG_RE);
		my $invalid_logs = count_matching_lines($full_logs[$idx], $DROP_INVALID_LOG_RE);
		is($invalid_logs, 0,
			"step 5: node$idx emitted 0 PGRAC_FAMILY=CTRC_DROP_RETIRE_INVALID logs");
		cmp_ok($retire_logs, '<=', 1,
			"step 5: node$idx emitted at most 1 PGRAC_FAMILY=CTRC_DROP_RETIRE log ($retire_logs)");
		if ($final_retired_delta[$idx] > 0)
		{
			$nodes_with_retire++;
			is($retire_logs, 1,
				"step 5: node$idx emitted exact LOG-once (== 1) for receipt_drop_retired_count=$final_retired_delta[$idx]");
		}
		else
		{
			is($retire_logs, 0,
				"step 5: node$idx emitted 0 drop-retire logs when receipt_drop_retired_count delta is 0");
		}
	}
	cmp_ok($nodes_with_retire, '>=', 1,
		"step 5: at least one node discharged retired receipts with exact LOG-once ($nodes_with_retire)");
}

done_testing();
