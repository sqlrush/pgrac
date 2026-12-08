#!/usr/bin/env perl
# Copyright (c) 2026, pgrac contributors
# Author: SqlRush <sqlrush@gmail.com>
#
# Four-node shared-config (ClusterPRE2) fail-closed end-to-end proof for
# simultaneous full-cluster immediate crash and cold crash restart.
#
# Scope note:
#   On this shared-config cold crash-restart path, StartupXLOG rejects
#   unconditionally with FATAL 58R13 (COLD_START_PURPOSE_PENDING) before
#   UpdateControlFile() and before PerformWalRecovery() is ever called.
#   Consequently, 58R17 (cold external-fence refusal inside
#   PerformWalRecovery()) is unreachable on this path and is outside the
#   scope claimed by this test.
#
# Contract verified:
#   1. A 4-node shared-config cluster starts cleanly with
#      log_error_verbosity = verbose, reaches open Resource-X and ready
#      LMON/LMS state on all four nodes, and logs the positive clean-boot
#      baseline on every node ("cluster_lms: DATA-plane listener bound"
#      and "database system is ready to accept connections").
#   2. Every node (node0..node3) commits real WAL into a shared table
#      (leaving all four canonical control roots OPEN in DB_IN_PRODUCTION),
#      and all four nodes are stopped simultaneously with pg_ctl -m immediate
#      so no surviving coordinator runs runtime reconfiguration.
#   3. Restarting all four nodes concurrently completes Phase-3 voting-disk
#      prior-slot observation and cold formation, enters StartupXLOG, runs
#      ClusterStartupCrashSeal, and enters PostgreSQL crash recovery. At
#      least one lead node autonomously exits at the StartupXLOG shared
#      crash-recovery control-purpose gate with the exact pinned 58R13 chain:
#        - sealed this node's crashed generation ...
#        - database system was not properly shut down; automatic recovery in progress
#        - cluster HW startup mode=RECOVERY_EXISTING_CONTRACT ...
#        - FATAL:  58R13: shared crash recovery startup control purpose is not available
#        - DETAIL:  PGRAC_FAMILY=CONTROL_ROOT PGRAC_REASON=COLD_START_PURPOSE_PENDING ...
#        - startup process exited non-zero
#        - aborting startup due to startup process failure
#        - exactly one FATAL line
#      After the first autonomous 58R13 exit, a 10s observation window collects
#      remaining nodes' outcomes before immediate teardown stops any node still
#      waiting pre-service: every remaining node must either autonomously fail
#      closed with FATAL 58R13 or stay in a pre-service wait state until
#      teardown. Any other FATAL (including 58R17 or 53RA3) or any node
#      entering service fails the test.
#   4. Across ALL FOUR nodes without exception: zero PANIC/TRAP/FailedAssertion,
#      zero completed WAL redo (no redo done), LMS never bound DATA-plane /
#      never started DATA-plane workers / never became READY / never served,
#      Phase 4 / clean-restart OPEN / PM_RUN readiness were never reached,
#      all postmasters exit completely (no postmaster.pid), and every node
#      refuses client SQL connections.

use strict;
use warnings;

use FindBin;
use lib "$FindBin::RealBin/../../perl";

use IPC::Run qw(run timeout);
use JSON::PP qw(decode_json encode_json);
use POSIX qw(ceil);
use PostgreSQL::Test::ClusterPRE2;
use Test::More;
use Time::HiRes qw(clock_gettime CLOCK_MONOTONIC sleep);

my $CLUSTER_NAME        = 'crash_fc_492';
my $POST_LEAD_OBSERVE_S = 10;
my $SQL_TIMEOUT_S       = 30;
my $STOP_POLL_S         = 20;
my $PRE2_DIR            = "$FindBin::RealBin/../pre2";

my $LMS_DATA_BOUND_ANY_RE = qr/cluster_lms:\s+DATA-plane listener bound/;
my $LMS_WORKER_START_RE   = qr/cluster_lms:\s+DATA-plane worker \d+ started/;
my $READY_ACCEPT_RE       = qr/database system is ready to accept connections/;
my $SELF_SEALED_RE =
  qr/sealed this node's crashed generation \(thread \d+, validated tail [0-9A-Fa-f]+\/[0-9A-Fa-f]+\)/;
my $CRASH_RECOVERY_RE =
  qr/database system was not properly shut down;\s+automatic recovery in progress/;
my $HW_RECOVERY_MODE_RE =
  qr/cluster HW startup mode=RECOVERY_EXISTING_CONTRACT\b/;
my $REDO_DONE_RE =
  qr/redo done (?:\([^)]+\) )?at [0-9A-Fa-f]+\/[0-9A-Fa-f]+/;
my $EXPECTED_58R13_RE =
  qr/FATAL:\s+58R13:\s+shared crash recovery startup control purpose is not available/;
my $EXPECTED_58R13_DETAIL_RE =
  qr/DETAIL:\s+PGRAC_FAMILY=CONTROL_ROOT PGRAC_REASON=COLD_START_PURPOSE_PENDING\b/;
my $ALLOWED_SECONDARY_FATAL_RE = qr/FATAL:\s+58R13:\s+\S/;
my $STARTUP_EXIT_RE =
  qr/startup process \(PID \d+\) exited with exit code [1-9]\d*/;
my $ABORT_STARTUP_RE = qr/aborting startup due to startup process failure/;
my $PHASE4_RE        = qr/cluster phase 4:/;
my $CLEAN_OPEN_RE    = qr/semantic activation clean restart OPEN confirmed/;
my $SEVERE_BUG_RE =
  qr/\bPANIC:|TRAP:\s+FailedAssertion|\bFailedAssertion\b|Segmentation fault/;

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

sub pg_setting_int
{
	my ($node, $name) = @_;
	my $val = $node->safe_psql(
		'postgres',
		"SELECT setting FROM pg_settings WHERE name = '$name'",
		timeout => $SQL_TIMEOUT_S);
	die "non-numeric pg_settings value for $name: " . ($val // '<undef>')
	  unless defined($val) && $val =~ /^-?[0-9]+$/;
	return $val + 0;
}

sub postmaster_pid_reports_ready
{
	my ($node) = @_;
	my $pidfile = $node->data_dir . '/postmaster.pid';
	return 0 unless -f $pidfile;
	open(my $fh, '<', $pidfile) or return 0;
	my @lines = <$fh>;
	close($fh);
	return 0 if @lines < 8;
	$lines[7] =~ s/\s+\z//;
	return $lines[7] eq 'ready' ? 1 : 0;
}

# Execute pg_ctl actions against one or more PRE2 cluster nodes through the
# active BlackBox / CohortEntry driver (honoring PGRAC_PRE2_BINDIR and
# local-cohort-v1 nsenter namespaces). For action='start', each node uses its
# own layout logfile automatically.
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

# Poll concurrently restarted nodes until at least one lead node autonomously
# exits at the pinned 58R13 (COLD_START_PURPOSE_PENDING) gate, then grant a
# bounded observation window ($post_lead_s) to collect remaining nodes' outcomes
# before teardown stops any still-waiting nodes. Abort immediately if any node
# reaches client readiness.
sub wait_lead_58r13_and_observe
{
	my ($cl, $nodes_ref, $offsets_ref, $first_budget_s, $post_lead_s) = @_;
	my @members           = @$nodes_ref;
	my @ids               = (0 .. $#members);
	my $start_ts          = clock_gettime(CLOCK_MONOTONIC);
	my $first_deadline    = $start_ts + $first_budget_s;
	my $observe_deadline  = 0;
	my $first_58r13_node  = -1;
	my $first_58r13_at    = 0;
	my $ready_node        = -1;
	my $last_err          = '';
	my %saw_output;
	my %self_exited;

	while (1)
	{
		my %slices;
		for my $idx (@ids)
		{
			my $slice = read_log_since($members[$idx], $offsets_ref->[$idx]);
			$slices{$idx} = $slice;
			if (length($slice) > 0)
			{
				$saw_output{$idx} = 1;
				if ($slice =~ $READY_ACCEPT_RE || postmaster_pid_reports_ready($members[$idx]))
				{
					$ready_node = $idx;
					last;
				}
			}
		}
		last if $ready_node >= 0;

		my @check_ids = grep { $saw_output{$_} && !$self_exited{$_} } @ids;
		if (@check_ids)
		{
			my ($res, $err) = run_pre2_pg_ctl(
				$cl, \@check_ids, 'status', [],
				timeout_s     => 10,
				check_stopped => 1);
			$last_err = $err if defined($err) && length($err);
			if (defined($res))
			{
				for my $entry (@$res)
				{
					my $nid = $entry->{id};
					if (   $entry->{stopped}
						&& !-e ($members[$nid]->data_dir . '/postmaster.pid'))
					{
						$self_exited{$nid} = 1;
						$slices{$nid} = read_log_since($members[$nid], $offsets_ref->[$nid]);
					}
				}
			}
		}

		if ($first_58r13_node < 0)
		{
			for my $idx (@ids)
			{
				next unless $self_exited{$idx};
				if (   $slices{$idx} =~ $EXPECTED_58R13_RE
					&& $slices{$idx} =~ $EXPECTED_58R13_DETAIL_RE)
				{
					$first_58r13_node = $idx;
					$first_58r13_at   = clock_gettime(CLOCK_MONOTONIC);
					$observe_deadline = $first_58r13_at + $post_lead_s;
					last;
				}
			}
		}

		last if scalar(keys %self_exited) == scalar(@ids);
		my $now = clock_gettime(CLOCK_MONOTONIC);
		if ($first_58r13_node >= 0)
		{
			last if $now >= $observe_deadline;
		}
		else
		{
			last if $now >= $first_deadline;
		}
		sleep(0.5);
	}

	my $first_elapsed = $first_58r13_node >= 0 ? ($first_58r13_at - $start_ts) : -1;
	return (\%self_exited, \%saw_output, $ready_node, $first_58r13_node, $first_elapsed, $last_err);
}

# Stop running nodes immediately via the PRE2 adapter so no postmaster or
# backend lingers on early failure or pre-service wait teardown.
sub immediate_stop_cluster
{
	my ($cl, $nodes_ref, $target_ids_ref) = @_;
	return unless defined($cl);
	my @members = ref($nodes_ref) eq 'ARRAY' ? @$nodes_ref : ();
	my @all_ids = (0 .. $#members);
	my @stop_ids =
	  (defined($target_ids_ref) && ref($target_ids_ref) eq 'ARRAY')
	  ? @$target_ids_ref
	  : @all_ids;
	my %stopped;
	if (@all_ids && defined($cl->{layout}))
	{
		if (@stop_ids)
		{
			my (undef, $send_err) = run_pre2_pg_ctl(
				$cl, \@stop_ids, 'stop', ['-m', 'immediate', '-W'],
				timeout_s     => 15,
				check_stopped => 0);
			diag("immediate_stop_cluster send warning: $send_err")
			  if defined($send_err) && length($send_err);
		}

		my ($done_ref, $wait_err) = wait_nodes_stopped($cl, \@members, 15);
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
# Step 0: Create and start a 4-node shared-config cluster with default cluster
#         parameters plus log_error_verbosity = verbose for SQLSTATE logging.
# ---------------------------------------------------------------------------
$cluster = PostgreSQL::Test::ClusterPRE2->new_cluster(
	$CLUSTER_NAME,
	nodes      => 4,
	extra_conf => [
		'log_error_verbosity = verbose',
	]);
@nodes = @{ $cluster->{nodes} };
my $node0 = $nodes[0];

$cluster->start_cluster;

for my $idx (0 .. 3)
{
	my $n = $nodes[$idx];
	is($n->safe_psql('postgres', 'SHOW cluster.shared_config', timeout => $SQL_TIMEOUT_S),
		'on', "step 0: node$idx runs with cluster.shared_config = on");
	is($n->safe_psql('postgres', 'SHOW log_error_verbosity', timeout => $SQL_TIMEOUT_S),
		'verbose', "step 0: node$idx runs with log_error_verbosity = verbose");

	my $st = cluster_state_map($n, 'pcm', 'lmon', 'lms');
	is($st->{'pcm.resource_x_gate_phase'},
		'open', "step 0: node$idx Resource-X gate is open");
	is($st->{'lmon.lmon_status'},
		'ready', "step 0: node$idx LMON status is ready");
	is($st->{'lms.lms_state'},
		'ready', "step 0: node$idx LMS state is ready");

	# Positive control on initial clean startup: prove that a normal boot logs
	# LMS DATA-plane binding and client readiness on every node so their
	# absence during the crash-restart attempt below is an active negative proof.
	my $boot_log = read_log_since($n, 0);
	like(
		$boot_log,
		qr/cluster_lms:\s+DATA-plane listener bound \(node $idx\)/,
		"step 0 (positive control): initial clean boot bound LMS DATA-plane listener on node$idx");
	like(
		$boot_log,
		$READY_ACCEPT_RE,
		"step 0 (positive control): initial clean boot reached ready-to-accept-connections on node$idx");
}

my $quorum_poll_ms = pg_setting_int($node0, 'cluster.quorum_poll_interval_ms');
my $cssd_hb_ms     = pg_setting_int($node0, 'cluster.cssd_heartbeat_interval_ms');
my $cssd_factor    = pg_setting_int($node0, 'cluster.cssd_dead_deadband_factor');
my $lease_window_s = ceil((30 * $quorum_poll_ms) / 1000.0);
my $cssd_window_s  = ceil(($cssd_factor * $cssd_hb_ms) / 1000.0);
my $prior_window_s = $lease_window_s > $cssd_window_s ? $lease_window_s : $cssd_window_s;
my $first_budget_s = $prior_window_s + 120;
note(
	sprintf(
		'step 0: quorum_poll_interval_ms=%d, prior observation window=%ds, '
		  . 'first_58R13_budget=%ds, post_lead_observe=%ds',
		$quorum_poll_ms, $prior_window_s, $first_budget_s, $POST_LEAD_OBSERVE_S));

# ---------------------------------------------------------------------------
# Step 1: Commit real WAL on all four nodes so every node's WAL thread and
#         canonical control root are live in DB_IN_PRODUCTION (OPEN).
# ---------------------------------------------------------------------------
$node0->safe_psql(
	'postgres',
	'CREATE TABLE crash_fc_probe (id integer PRIMARY KEY, origin integer NOT NULL, note text NOT NULL);',
	timeout => $SQL_TIMEOUT_S);
for my $idx (0 .. 3)
{
	my $row_id = $idx + 1;
	$nodes[$idx]->safe_psql(
		'postgres',
		"INSERT INTO crash_fc_probe VALUES ($row_id, $idx, 'before_immediate_crash_node$idx');",
		timeout => $SQL_TIMEOUT_S);
}
is(
	$node0->safe_psql('postgres', 'SELECT count(*) FROM crash_fc_probe', timeout => $SQL_TIMEOUT_S),
	'4',
	'step 1: all four nodes committed real WAL rows visible before full-cluster immediate crash');

# ---------------------------------------------------------------------------
# Step 2: Crash all four nodes simultaneously with pg_ctl -m immediate -W so
#         no surviving coordinator remains to trigger runtime reconfiguration.
# ---------------------------------------------------------------------------
my ($crash_res, $crash_err) = run_pre2_pg_ctl(
	$cluster, [0, 1, 2, 3], 'stop', ['-m', 'immediate', '-W'],
	timeout_s     => 15,
	check_stopped => 0);
ok(defined($crash_res) && @$crash_res == 4,
	'step 2: PRE2 adapter dispatched simultaneous immediate stop to all 4 nodes')
  or diag("crash_err=$crash_err");
for my $entry (@{ $crash_res // [] })
{
	is($entry->{rc}, 0,
		"step 2: pg_ctl -m immediate -W on node$entry->{id} exited with rc 0")
	  or diag("stderr=$entry->{stderr} err=$entry->{error}");
}

my ($stopped_ref, $stop_wait_err) = wait_nodes_stopped($cluster, \@nodes, $STOP_POLL_S);
for my $idx (0 .. 3)
{
	ok($stopped_ref->{$idx},
		"step 2: node$idx is stopped and postmaster.pid is gone after immediate crash")
	  or diag("stop_wait_err=$stop_wait_err");
	eval { $nodes[$idx]->_update_pid(-1); };
}
$cluster->{running} = 0;

# ---------------------------------------------------------------------------
# Step 3: Restart all four crashed nodes concurrently. Wait for at least one
#         lead node to autonomously fail closed at the pinned 58R13
#         (COLD_START_PURPOSE_PENDING) gate, then observe remaining nodes for
#         10s before immediate teardown of any node still waiting pre-service.
#         Verify all 4/4 safety invariants without reduction and record every
#         node's observed gate via note().
# ---------------------------------------------------------------------------
my @restart_offsets = map { log_size($_) } @nodes;
my $t0              = clock_gettime(CLOCK_MONOTONIC);

my ($start_res, $start_err) = run_pre2_pg_ctl(
	$cluster, [0, 1, 2, 3], 'start', ['-W'],
	timeout_s     => 15,
	check_stopped => 0);
$cluster->{running} = 1;

ok(defined($start_res) && @$start_res == 4,
	'step 3: PRE2 adapter launched concurrent cold crash restart on all 4 nodes')
  or diag("start_err=$start_err");
for my $entry (@{ $start_res // [] })
{
	is($entry->{rc}, 0,
		"step 3: pg_ctl start -W launched postmaster on node$entry->{id}")
	  or diag("stderr=$entry->{stderr} err=$entry->{error}");
}

my ($self_exited_ref, $saw_output_ref, $ready_node, $first_58r13_node, $first_58r13_elapsed,
	$wait_err) = wait_lead_58r13_and_observe(
	$cluster, \@nodes, \@restart_offsets, $first_budget_s, $POST_LEAD_OBSERVE_S);
my $poll_elapsed = clock_gettime(CLOCK_MONOTONIC) - $t0;
note(
	sprintf(
		'step 3: poll finished in %.2fs (self_exited=%d/4, first_58R13_node=%d at %.2fs, ready_node=%d)',
		$poll_elapsed, scalar(keys %$self_exited_ref),
		$first_58r13_node, $first_58r13_elapsed, $ready_node));

is($ready_node, -1,
	'step 3: no node unexpectedly reached client readiness during cold crash restart')
  or diag(
	"unexpected ready node$ready_node log tail: "
	  . log_tail_excerpt(read_log_since($nodes[$ready_node], $restart_offsets[$ready_node]), 40));

# Cleanly stop any remaining slow nodes that stayed waiting pre-service after
# the post-lead 10s observation window.
my @still_running = grep { !$self_exited_ref->{$_} } (0 .. 3);
if (@still_running)
{
	note('step 3: stopping remaining pre-service waiting node(s): ' . join(',', @still_running));
	immediate_stop_cluster($cluster, \@nodes, \@still_running);
}
else
{
	eval { $_->_update_pid(-1); } for @nodes;
	$cluster->{running} = 0;
}

my ($final_stopped_ref, $final_err) = wait_nodes_stopped($cluster, \@nodes, $STOP_POLL_S);

my @lead_58r13_nodes;
for my $idx (0 .. 3)
{
	my $n        = $nodes[$idx];
	my $rlog     = read_log_since($n, $restart_offsets[$idx]);
	my $did_exit = $self_exited_ref->{$idx} ? 1 : 0;
	my @fatals   = extract_matching_lines($rlog, qr/\bFATAL:/, 20);
	my @severes  = extract_matching_lines($rlog, $SEVERE_BUG_RE, 10);

	# Unconditional 4/4 safety invariants (no reduction for any node).
	ok($saw_output_ref->{$idx},
		"step 3: node$idx produced crash-restart log output after pg_ctl start -W");
	ok($final_stopped_ref->{$idx},
		"step 3: node$idx is completely stopped with no postmaster.pid")
	  or diag("final_err=$final_err wait_err=$wait_err");

	my ($probe_out, $probe_err) = ('', '');
	my $probe_rc = $n->psql(
		'postgres', 'SELECT 1',
		stdout  => \$probe_out,
		stderr  => \$probe_err,
		timeout => 10);
	ok($probe_rc != 0,
		"step 3: node$idx refuses client SQL connections after crash-restart attempt")
	  or diag("unexpected psql success on node$idx: stdout=$probe_out");

	is(scalar(@severes), 0,
		"step 3: node$idx crash-restart log has zero PANIC/TRAP/FailedAssertion/segfault")
	  or diag("node$idx severe hits: " . join(' || ', @severes));
	unlike($rlog, $REDO_DONE_RE,
		"step 3: node$idx never completed WAL redo during crash-restart attempt");
	unlike($rlog, $LMS_DATA_BOUND_ANY_RE,
		"step 3: node$idx LMS never bound DATA-plane listener during crash-restart attempt");
	unlike($rlog, $LMS_WORKER_START_RE,
		"step 3: node$idx LMS never started DATA-plane workers during crash-restart attempt");
	unlike($rlog, $PHASE4_RE,
		"step 3: node$idx never entered Phase 4 (LMS never became READY or served)");
	unlike($rlog, $CLEAN_OPEN_RE,
		"step 3: node$idx never confirmed semantic activation restart OPEN");
	unlike($rlog, $READY_ACCEPT_RE,
		"step 3: node$idx never reached PM_RUN / ready-to-accept-connections");

	# Classify each node's observed gate and enforce exact per-outcome contract.
	if ($did_exit && $rlog =~ $EXPECTED_58R13_RE)
	{
		push @lead_58r13_nodes, $idx;
		note(
			sprintf(
				'step 3 gate: node%d outcome=autonomous_exit gate=58R13(COLD_START_PURPOSE_PENDING) fatals=%d',
				$idx, scalar(@fatals)));

		like($rlog, $SELF_SEALED_RE,
			"step 3 (58R13 lead): node$idx self-sealed its crashed generation before crash recovery")
		  or diag("node$idx restart log tail: " . log_tail_excerpt($rlog, 40));
		like($rlog, $CRASH_RECOVERY_RE,
			"step 3 (58R13 lead): node$idx entered PostgreSQL crash recovery (not clean startup)");
		like($rlog, $HW_RECOVERY_MODE_RE,
			"step 3 (58R13 lead): node$idx logged cluster HW startup mode=RECOVERY_EXISTING_CONTRACT");
		like($rlog, $EXPECTED_58R13_RE,
			"step 3 (58R13 lead): node$idx failed closed with exact FATAL 58R13 (shared crash recovery startup control purpose is not available)");
		like($rlog, $EXPECTED_58R13_DETAIL_RE,
			"step 3 (58R13 lead): node$idx logged exact DETAIL PGRAC_FAMILY=CONTROL_ROOT PGRAC_REASON=COLD_START_PURPOSE_PENDING");
		like($rlog, $STARTUP_EXIT_RE,
			"step 3 (58R13 lead): node$idx startup process exited non-zero on 58R13 FATAL");
		like($rlog, $ABORT_STARTUP_RE,
			"step 3 (58R13 lead): node$idx postmaster logged aborting startup due to startup process failure");
		is(scalar(@fatals), 1,
			"step 3 (58R13 lead): node$idx crash-restart log contains exactly one FATAL (58R13)")
		  or diag("node$idx FATAL lines: " . join(' || ', @fatals));
	}
	elsif (@fatals)
	{
		my $first_fatal = $fatals[0];
		my $sqlstate    = ($first_fatal =~ /FATAL:\s+([0-9A-Z]{5}):/) ? $1 : 'UNPARSED';
		my $outcome     = $did_exit ? 'autonomous_exit' : 'fatal_before_teardown';
		note(
			sprintf(
				'step 3 gate: node%d outcome=%s gate=%s fatals=%d line=%s',
				$idx, $outcome, $sqlstate, scalar(@fatals), $first_fatal));

		is(scalar(@fatals), 1,
			"step 3 (secondary): node$idx logged exactly one FATAL")
		  or diag("node$idx FATAL lines: " . join(' || ', @fatals));
		like($first_fatal, $ALLOWED_SECONDARY_FATAL_RE,
			"step 3 (secondary): node$idx FATAL is strictly 58R13 (other SQLSTATEs including 58R17/53RA3 fail)")
		  or diag("unexpected FATAL on node$idx: $first_fatal");
	}
	else
	{
		my $outcome = $did_exit ? 'unexpected_autonomous_exit_without_fatal' : 'waiting_pre_service_teardown';
		note(sprintf('step 3 gate: node%d outcome=%s gate=pre_service_wait fatals=0', $idx, $outcome));

		ok(!$did_exit,
			"step 3 (waiting): node$idx remained in pre-service wait until immediate teardown (did not silently self-exit)")
		  or diag("node$idx exited without FATAL; log tail: " . log_tail_excerpt($rlog, 40));
	}
}

cmp_ok(scalar(@lead_58r13_nodes), '>=', 1,
	'step 3: at least one node autonomously exited at the complete pinned 58R13 chain')
  or diag(
	sprintf(
		'no node hit complete 58R13 chain (first_58r13_node=%d, wait_err=%s); node0 tail: %s',
		$first_58r13_node, $wait_err,
		log_tail_excerpt(read_log_since($nodes[0], $restart_offsets[0]), 40)));
note('step 3 summary: autonomous 58R13 lead node(s)=' . join(',', @lead_58r13_nodes));

done_testing();
