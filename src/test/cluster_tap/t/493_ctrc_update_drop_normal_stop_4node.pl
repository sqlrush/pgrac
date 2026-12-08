#!/usr/bin/env perl
# Copyright (c) 2026, pgrac contributors
# Author: SqlRush <sqlrush@gmail.com>
#
# Four-node shared-config (ClusterPRE2) deterministic no-injection reproducer
# for normal shutdown stalling on orphaned CTRC ITL receipts after a multi-row
# UPDATE followed by DROP TABLE while an unrelated REPEATABLE READ reader pins
# the local undo retention horizon below the UPDATE commit SCN.
#
# Scenario (standard production path, zero fault deferral):
#   1. Start a four-node shared-configuration cluster with autovacuum=off,
#      log_error_verbosity=verbose, and cluster.trace_normal_stop=on, and
#      verify all four nodes reach open Resource-X and ready LMON/LMS state.
#   2. On node3 only, create an unrelated anchor table (ctrc_horizon_pin, 1
#      row) and the multi-block target table (ctrc_drop_repro, 2560 padded
#      rows, >= 64 MAIN blocks), record ctrc_drop_repro's physical relation
#      list (main table plus any TOAST table and TOAST index), then open a
#      separate REPEATABLE READ session on node3 that reads ctrc_horizon_pin
#      and stays open to deterministically pin node3's undo retention horizon
#      below the upcoming UPDATE commit SCN without holding any lock on
#      ctrc_drop_repro.
#   3. While the horizon-pin session remains open, execute two consecutive
#      committed transactions on node3:
#        - multi-row UPDATE ctrc_drop_repro SET pad = repeat('u', 240)
#          WHERE id % 20 = 1;
#        - DROP TABLE ctrc_drop_repro;
#      Verify catalog absence, run CHECKPOINT, wait for
#      ko.drop_pending_locator to drain to empty, and verify clean cross-node
#      KO barrier counters (one committed-discard ACK per peer per dropped
#      physical relation, zero lockfail/inbound_full/native_failure_*).
#   4. Confirm the horizon-pin session remained live throughout DROP drain,
#      COMMIT and disconnect it before shutdown (recording start/end
#      timestamps via note()), and wait until its backend disappears from
#      pg_stat_activity.
#   5. Run four-node ClusterPRE2::stop_cluster and assert clean normal
#      shutdown across all four nodes without CTRC owner drain timeout or
#      pre-checkpoint barrier PANIC.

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

my $CLUSTER_NAME         = 'ctrc_drop_493';
my $ROW_COUNT            = 2560;
my $MIN_MAIN_BLOCKS      = 64;
my $SQL_TIMEOUT_S        = 30;
my $STATE_TIMEOUT_S      = 20;
my $CHECKPOINT_TIMEOUT_S = 60;
my $DROP_DRAIN_TIMEOUT_S = 20;
my $PIN_EXIT_TIMEOUT_S   = 10;
my $STOP_POLL_S          = 20;
my $PRE2_DIR             = "$FindBin::RealBin/../pre2";

my $CTRC_RETAINED_RE      = qr/CTRC ITL receipt retained/;
my $CTRC_HISTORY_FLOOR_RE = qr/PGRAC_REASON=HISTORY_FLOOR\b/;
my $CTRC_REVALIDATE_RE    = qr/PGRAC_REASON=SLOT_REVALIDATE\b/;
my $CTRC_STOP_PENDING_RE  = qr/module=CTRC\s+reason=NORMAL_STOP_CTRC_OWNER_RESULT\b/;
my $STOP_EVENT_RE =
  qr/NORMAL_STOP_CTRC_OWNER_RESULT|NORMAL_STOP_CHECKPOINT_CONTEXT_INVALID|pre-checkpoint barrier failed|\bPANIC:|\bFATAL:/;
my $BAD_LOG_RE =
  qr/NORMAL_STOP_CHECKPOINT_CONTEXT_INVALID|pre-checkpoint barrier failed|\bPANIC:|\bFATAL:|\bERROR:|TRAP:\s+FailedAssertion|\bFailedAssertion\b|Segmentation fault|abnormal database system shutdown/;

my $cluster;
my @nodes;
my $pin_session;

END
{
	my $status = $?;
	if (defined($pin_session))
	{
		local $?;
		eval { $pin_session->quit; };
		undef $pin_session;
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

sub extract_matching_lines
{
	my ($text, $re, $max_lines) = @_;
	$max_lines //= 40;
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

# Poll pg_cluster_state until ko.drop_pending_locator stays absent across two
# consecutive samples (after CHECKPOINT promotes DROP_WORK).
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

sub wait_backend_gone
{
	my ($node, $pid, $timeout_s) = @_;
	my $deadline = clock_gettime(CLOCK_MONOTONIC) + $timeout_s;
	while (1)
	{
		my $cnt = $node->safe_psql(
			'postgres',
			"SELECT count(*) FROM pg_stat_activity WHERE pid = $pid",
			timeout => $STATE_TIMEOUT_S);
		return 1 if defined($cnt) && $cnt eq '0';
		last if clock_gettime(CLOCK_MONOTONIC) >= $deadline;
		sleep(0.1);
	}
	return 0;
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

# Stop running nodes immediately via the PRE2 adapter so no postmaster or
# backend lingers after a normal-stop failure.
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
# Step 0: Start a 4-node shared-config cluster with autovacuum off and
#         verbose/normal-stop tracing enabled (standard production path).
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
my $node3 = $nodes[3];

$cluster->start_cluster;

for my $idx (0 .. 3)
{
	my $n = $nodes[$idx];
	is($n->safe_psql('postgres', 'SHOW cluster.shared_config', timeout => $SQL_TIMEOUT_S),
		'on', "step 0: node$idx runs with cluster.shared_config = on");
	is($n->safe_psql('postgres', 'SHOW cluster.shared_catalog', timeout => $SQL_TIMEOUT_S),
		'on', "step 0: node$idx runs with cluster.shared_catalog = on");
	is($n->safe_psql('postgres', 'SHOW log_error_verbosity', timeout => $SQL_TIMEOUT_S),
		'verbose', "step 0: node$idx runs with log_error_verbosity = verbose");
	is($n->safe_psql('postgres', 'SHOW cluster.trace_normal_stop', timeout => $SQL_TIMEOUT_S),
		'on', "step 0: node$idx runs with cluster.trace_normal_stop = on");

	my $st = cluster_state_map($n, 'pcm', 'lmon', 'lms');
	is($st->{'pcm.resource_x_gate_phase'},
		'open', "step 0: node$idx Resource-X gate is open");
	is($st->{'lmon.lmon_status'},
		'ready', "step 0: node$idx LMON status is ready");
	is($st->{'lms.lms_state'},
		'ready', "step 0: node$idx LMS state is ready");
}

# ---------------------------------------------------------------------------
# Step 1: On node3, create an unrelated anchor table (ctrc_horizon_pin) and a
#         multi-block target table (ctrc_drop_repro, 2560 rows), pin node3's
#         undo retention horizon via a separate REPEATABLE READ reader on
#         ctrc_horizon_pin, then execute multi-row UPDATE -> DROP TABLE ->
#         CHECKPOINT -> KO drop drain before committing/closing the anchor.
# ---------------------------------------------------------------------------
$node3->safe_psql(
	'postgres',
	"CREATE TABLE ctrc_horizon_pin (id integer NOT NULL);\n"
	  . "INSERT INTO ctrc_horizon_pin VALUES (1);\n"
	  . "CREATE TABLE ctrc_drop_repro (id integer NOT NULL, pad text NOT NULL);\n"
	  . "INSERT INTO ctrc_drop_repro\n"
	  . "SELECT g, repeat('d', 240) FROM generate_series(1, $ROW_COUNT) g;",
	timeout => $SQL_TIMEOUT_S);

my $row_count = $node3->safe_psql(
	'postgres',
	'SELECT count(*) FROM ctrc_drop_repro',
	timeout => $SQL_TIMEOUT_S);
is($row_count, "$ROW_COUNT",
	"step 1: ctrc_drop_repro contains $ROW_COUNT rows on node3 before UPDATE + DROP");

my $main_blocks = $node3->safe_psql(
	'postgres',
	"SELECT pg_relation_size('ctrc_drop_repro', 'main') / current_setting('block_size')::bigint",
	timeout => $SQL_TIMEOUT_S);
cmp_ok($main_blocks, '>=', $MIN_MAIN_BLOCKS,
	"step 1: ctrc_drop_repro spans at least $MIN_MAIN_BLOCKS MAIN blocks ($main_blocks)");

my $rel_raw = $node3->safe_psql(
	'postgres',
	q{
		WITH target AS (
			SELECT oid, reltoastrelid
			FROM pg_class
			WHERE oid = 'ctrc_drop_repro'::regclass
		)
		SELECT c.relname::text || '|' || c.relkind::text || '|' || c.relfilenode::text
		FROM pg_class c
		WHERE c.relfilenode <> 0
		  AND (
			c.oid = (SELECT oid FROM target)
			OR c.oid = (SELECT reltoastrelid FROM target)
			OR c.oid IN (
				SELECT i.indexrelid
				FROM pg_index i
				WHERE i.indrelid = (SELECT reltoastrelid FROM target)
			)
		  )
		ORDER BY c.oid
	},
	timeout => $SQL_TIMEOUT_S);
my @dropped_rels = grep { length($_) } split /\n/, $rel_raw;
cmp_ok(scalar(@dropped_rels), '>=', 1,
	'step 1: resolved physical relations for ctrc_drop_repro before DROP');
note('step 1: ctrc_drop_repro physical relations=' . join(', ', @dropped_rels));

my $n3_before_drop = cluster_state_map($node3, 'ko');
my $n3_update_off  = log_size($node3);

# Open a separate REPEATABLE READ session on node3 reading only the unrelated
# anchor table ctrc_horizon_pin. Its FirstXactSnapshot pins node3's local undo
# retention horizon strictly below the upcoming UPDATE commit SCN while
# holding no lock on ctrc_drop_repro, eliminating timing races during DROP.
$pin_session = $node3->background_psql(
	'postgres',
	timeout      => 120,
	on_error_die => 1);
$pin_session->query_safe('BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ');
my $pin_rows_before = $pin_session->query_safe('SELECT count(*) FROM ctrc_horizon_pin');
my $pin_pid         = $pin_session->query_safe('SELECT pg_backend_pid()::text');
my $pin_start_ts    = format_wall_timestamp();
my $pin_start_mono  = clock_gettime(CLOCK_MONOTONIC);

is($pin_rows_before, '1',
	'step 1: horizon-pin REPEATABLE READ session on node3 observed ctrc_horizon_pin row before UPDATE');
like($pin_pid, qr/^[1-9][0-9]*$/,
	"step 1: captured node3 horizon-pin backend pid ($pin_pid)");
note(
	sprintf(
		'step 1 horizon-pin session started: pid=%s start_ts=%s table=ctrc_horizon_pin rows=%s',
		$pin_pid, $pin_start_ts, $pin_rows_before));

# While the horizon-pin session stays open, run multi-row UPDATE followed by
# DROP TABLE as two consecutive committed transactions on node3.
$node3->safe_psql(
	'postgres',
	"UPDATE ctrc_drop_repro SET pad = repeat('u', 240) WHERE id % 20 = 1;",
	timeout => $SQL_TIMEOUT_S);
$node3->safe_psql(
	'postgres',
	'DROP TABLE ctrc_drop_repro;',
	timeout => $SQL_TIMEOUT_S);

my $after_reg = $node3->safe_psql(
	'postgres',
	q{SELECT coalesce(to_regclass('ctrc_drop_repro')::text, '')},
	timeout => $STATE_TIMEOUT_S);
is($after_reg, '', 'step 1: ctrc_drop_repro is absent from node3 catalog after DROP TABLE');

$node3->safe_psql('postgres', 'CHECKPOINT', timeout => $CHECKPOINT_TIMEOUT_S);
my $n3_after_drop = wait_ko_drop_pending_drained($node3, $DROP_DRAIN_TIMEOUT_S);

is($n3_after_drop->{'ko.drop_pending_locator'},
	undef, 'step 1: node3 ko.drop_pending_locator drained to empty before normal stop');

for my $metric (qw(ko.lockfail_count ko.inbound_full_count))
{
	my $d = require_int_metric($n3_after_drop, $metric)
	  - require_int_metric($n3_before_drop, $metric);
	is($d, 0, "step 1: node3 $metric delta is 0 across DROP TABLE");
}
is(
	sum_prefix_counters($n3_after_drop, 'ko.native_failure_')
	  - sum_prefix_counters($n3_before_drop, 'ko.native_failure_'),
	0,
	'step 1: node3 ko.native_failure_*_count delta is 0 across DROP TABLE');
my $expected_ko_acks = 3 * scalar(@dropped_rels);
is(
	require_int_metric($n3_after_drop, 'ko.ack_received_count')
	  - require_int_metric($n3_before_drop, 'ko.ack_received_count'),
	$expected_ko_acks,
	"step 1: node3 ko.ack_received_count advanced by $expected_ko_acks (3 peers x "
	  . scalar(@dropped_rels)
	  . ' dropped physical relations)');
is(
	require_int_metric($n3_after_drop, 'ko.native_count')
	  - require_int_metric($n3_before_drop, 'ko.native_count'),
	0,
	'step 1: node3 ko.native_count unchanged (full cross-node KO barrier ran)');

# Confirm the horizon-pin REPEATABLE READ session stayed alive throughout
# UPDATE -> DROP -> CHECKPOINT -> KO drop drain, then COMMIT and disconnect it
# cleanly before entering normal shutdown so no user transaction remains open.
my $pin_rows_after = $pin_session->query_safe('SELECT count(*) FROM ctrc_horizon_pin');
is($pin_rows_after, '1',
	'step 1: horizon-pin REPEATABLE READ session remained active through DROP drain');
$pin_session->query_safe('COMMIT');
$pin_session->quit;
undef $pin_session;

my $pin_end_ts = format_wall_timestamp();
my $pin_held_s = clock_gettime(CLOCK_MONOTONIC) - $pin_start_mono;
note(
	sprintf(
		'step 1 horizon-pin session ended: pid=%s start_ts=%s end_ts=%s held=%.3fs',
		$pin_pid, $pin_start_ts, $pin_end_ts, $pin_held_s));
ok(wait_backend_gone($node3, $pin_pid, $PIN_EXIT_TIMEOUT_S),
	"step 1: horizon-pin backend pid $pin_pid exited pg_stat_activity before normal stop");

my $n3_pre_stop_log = read_log_since($node3, $n3_update_off);
note(
	sprintf(
		'step 1 post-DROP node3 CTRC observation: retained=%d history_floor=%d slot_revalidate=%d',
		count_matching_lines($n3_pre_stop_log, $CTRC_RETAINED_RE),
		count_matching_lines($n3_pre_stop_log, $CTRC_HISTORY_FLOOR_RE),
		count_matching_lines($n3_pre_stop_log, $CTRC_REVALIDATE_RE)));

# ---------------------------------------------------------------------------
# Step 2: Execute four-node normal stop and assert clean shutdown.
# ---------------------------------------------------------------------------
my @stop_off = map { log_size($nodes[$_]) } (0 .. 3);
my $stopped  = eval { $cluster->stop_cluster; 1 };
my $stop_err = $@ // '';
chomp($stop_err);

my @full_logs     = map { read_log_since($nodes[$_], 0) } (0 .. 3);
my @stop_logs     = map { read_log_since($nodes[$_], $stop_off[$_]) } (0 .. 3);
my $n3_update_log = read_log_since($node3, $n3_update_off);

my $ctrc_pending_hits = count_matching_lines($stop_logs[3], $CTRC_STOP_PENDING_RE);
my $barrier_panic_hits =
  count_matching_lines($stop_logs[3], qr/pre-checkpoint barrier failed/);
note(
	sprintf(
		'step 2 normal-stop observation on node3: stopped=%d ctrc_retained=%d '
		  . 'ctrc_history_floor=%d ctrc_owner_pending=%d barrier_panic=%d',
		$stopped ? 1 : 0,
		count_matching_lines($n3_update_log, $CTRC_RETAINED_RE),
		count_matching_lines($n3_update_log, $CTRC_HISTORY_FLOOR_RE),
		$ctrc_pending_hits,
		$barrier_panic_hits));

ok($stopped,
	'step 2: four-node normal stop after multi-row UPDATE + DROP TABLE completed cleanly')
  or diag("step 2 stop_cluster failed: $stop_err");

if (!$stopped)
{
	my @history_hits = extract_matching_lines($n3_update_log, $CTRC_HISTORY_FLOOR_RE, 8);
	for my $line (@history_hits)
	{
		diag("node3 ctrc history_floor sample: $line");
	}
	my @stop_hits = extract_matching_lines($stop_logs[3], $STOP_EVENT_RE, 35);
	for my $line (@stop_hits)
	{
		diag("node3 stop event: $line");
	}
	for my $idx (0 .. 3)
	{
		diag("node$idx log tail: " . log_tail_excerpt($stop_logs[$idx], 30));
	}
	immediate_stop_cluster($cluster, \@nodes);
}
else
{
	for my $idx (0 .. 3)
	{
		like($stop_logs[$idx], qr/cluster normal-stop: protocol closed/,
			"step 2: node$idx closed the normal-stop protocol cleanly");
		like($stop_logs[$idx], qr/database system is shut down/,
			"step 2: node$idx recorded clean database shutdown");
		unlike($full_logs[$idx], $BAD_LOG_RE,
			"step 2: node$idx full log contains zero ERROR, FATAL, PANIC, Assertion, or abnormal shutdown markers");
	}
}

done_testing();
