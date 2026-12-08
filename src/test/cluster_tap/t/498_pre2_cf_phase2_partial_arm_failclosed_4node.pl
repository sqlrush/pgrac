#!/usr/bin/env perl
# Copyright (c) 2026, pgrac contributors
# Author: SqlRush <sqlrush@gmail.com>
#
# Four-node shared-config (ClusterPRE2) fail-closed end-to-end verification for
# partial-arm unverified cross-node storage rename contract handling (requires
# an --enable-injection-points build; running against a non-injection build
# fails hard rather than silently skipping):
#
#   Only node1 is armed with cluster-cf-phase2-skip-ack and phase3_timeout=60
#   (P2 topology, default cssd_dead_deadband_factor=3). Because node0's
#   rendezvous peer is node1 while node1/2/3 pair with node0, only node0 fails
#   verification and exits autonomously in postmaster phase 3 (before CSSD/
#   QVOTEC start or any formation marker write) with FATAL 58R18 within 60 s.
#   Verified peers node1/2/3 wait in phase 3 for complete cold formation, emit
#   periodic COLD_FORMATION_PENDING WARNING diagnostics identifying missing
#   peer node0, and autonomously exit with FATAL 53R08 (COLD_FORMATION_TIMEOUT)
#   identifying missing peer node0 within 120 s total. All 4 postmaster.pid
#   files disappear, zero lingering postgres processes remain, and no node
#   becomes ready to accept connections.

use strict;
use warnings;

use Cwd qw(realpath);
use FindBin;
use lib "$FindBin::RealBin/../../perl";

use IPC::Run qw(run timeout);
use JSON::PP qw(decode_json encode_json);
use PostgreSQL::Test::ClusterPRE2;
use Test::More;
use Time::HiRes qw(clock_gettime CLOCK_MONOTONIC sleep);

my $PRE2_DIR          = "$FindBin::RealBin/../pre2";
my $INJECT_POINT_NAME = 'cluster-cf-phase2-skip-ack';
my $INJECT_CONF_LINE  = "cluster.injection_points = '${INJECT_POINT_NAME}:skip:0'";
my $NODE0_LIMIT_S     = 60;
my $SUBCASE_B_LIMIT_S = 120;

my $INJECT_SKIP_RE =
  qr/cluster injection skip:\s+cluster-cf-phase2-skip-ack\b/;
my $VERIFIED_RE =
  qr/cluster cf phase-2:\s+cross-node storage rename contract verified with node \d+/;
my $WARN_TIMEOUT_RE =
  qr/WARNING:\s+(?:01000:\s+)?cluster cf phase-2:\s+cross-node storage rename contract rendezvous with node \d+ did not complete within 30000 ms/;
my $FATAL_58R18_RE =
  qr/FATAL:\s+58R18:\s+shared storage cross-node rename contract is not verified; aborting startup/;
my $HINT_58R18_RE =
  qr/HINT:\s+Confirm shared storage supports atomic cross-node rename visibility/;
my $WARN_PHASE3_COLD_RE =
  qr/WARNING:\s+(?:01000:\s+)?cluster phase 3:\s+waiting for cold formation from missing declared cluster member\(s\)/;
my $FATAL_53R08_RE =
  qr/FATAL:\s+53R08:\s+cluster startup phase phase3_recovery exceeded timeout/;
my $HINT_53R08_RE =
  qr/HINT:\s+Start missing cluster member\(s\) \(\[[^\]]*\bnode0\b[^\]]*\]\).*cluster\.phase3_timeout/;
my $ABORT_STARTUP_RE =
  qr/aborting startup due to startup process failure/;
my $FORMATION_MARKER_RE =
  qr/formation marker/i;
my $CSSD_OR_QUORUM_START_RE =
  qr/\bcssd:\s|cluster startup:\s+waiting for recovery quorum|cluster phase 3:\s+recovery quorum established/;
my $READY_ACCEPT_RE =
  qr/database system is ready to accept connections/;
my $SEVERE_BUG_RE =
  qr/\bPANIC:|TRAP:\s+FailedAssertion|\bFailedAssertion\b|Segmentation fault/;

my @active_clusters;

END
{
	my $status = $?;
	for my $cl (@active_clusters)
	{
		next unless defined($cl) && $cl->{running};
		local $?;
		eval { immediate_stop_cluster($cl, $cl->{nodes}); };
	}
	$? = $status;
}

sub resolve_pg_config_bin
{
	if (defined($ENV{PGRAC_PRE2_BINDIR}) && length($ENV{PGRAC_PRE2_BINDIR}))
	{
		my $candidate = $ENV{PGRAC_PRE2_BINDIR} . '/pg_config';
		return $candidate if -x $candidate;
	}
	return 'pg_config';
}

sub require_injection_build_or_fail
{
	my $pg_config = resolve_pg_config_bin();
	my ($out, $err) = ('', '');
	my $ok = eval {
		run([$pg_config, '--configure'], '>', \$out, '2>', \$err, timeout(15));
		1;
	};
	my $has_inj = ($ok && defined($out) && $out =~ /--enable-injection-points\b/) ? 1 : 0;
	ok($has_inj,
		'prerequisite: active build includes --enable-injection-points (no silent SKIP on non-injection builds)')
	  or do {
		diag("pg_config=$pg_config ok=" . ($ok ? 1 : 0) . " configure=$out err=$err");
		done_testing();
		exit(1);
	  };
}

sub append_local_conf
{
	my ($node, $line) = @_;
	my $conf_path = $node->data_dir . '/postgresql.conf';
	open(my $fh, '>>', $conf_path) or die "open $conf_path for append: $!";
	print {$fh} "\n$line\n" or die "write $conf_path: $!";
	close($fh) or die "close $conf_path: $!";
}

sub read_log_all
{
	my ($node) = @_;
	my $path = $node->logfile;
	return '' unless -f $path;
	open(my $fh, '<', $path) or die "open $path: $!";
	binmode($fh);
	local $/ = undef;
	my $data = <$fh>;
	close($fh) or die "close $path: $!";
	return defined($data) ? $data : '';
}

sub log_tail_excerpt
{
	my ($text, $max_lines) = @_;
	$max_lines //= 35;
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

sub find_lingering_postgres_pids
{
	my ($data_dir) = @_;
	my $real_dir = realpath($data_dir) // $data_dir;
	my ($out, $err) = ('', '');
	my $run_ok = 0;
	my $eval_ok = eval {
		$run_ok = run(['ps', '-axo', 'pid=,comm=,args='], '>', \$out, '2>', \$err, timeout(10)) ? 1 : 0;
		1;
	};
	if (!$eval_ok || !$run_ok)
	{
		my $exc = $@ // '';
		chomp($exc);
		my $rc = defined($?) ? ($? >> 8) : -1;
		return (0, [],
			"ps failed (eval_ok=" . ($eval_ok ? 1 : 0)
			  . " run_ok=$run_ok rc=$rc exc='$exc' err='$err')");
	}
	my @pids;
	for my $line (split /\n/, $out)
	{
		next unless $line =~ /^\s*(\d+)\s+(\S+)\s+(.*)$/;
		my ($pid, $comm, $args) = ($1 + 0, $2, $3);
		next if $pid == $$;
		next unless $comm =~ /(?:^|\/)(?:postgres|postmaster)\z/
		  || $args =~ /(?:^|\s)\S*\/postgres(?:\s|\z)/;
		my $matches = (index($args, $data_dir) >= 0 || index($args, $real_dir) >= 0) ? 1 : 0;
		if (!$matches && -l "/proc/$pid/cwd")
		{
			my $cwd = readlink("/proc/$pid/cwd");
			$matches = 1 if defined($cwd) && ($cwd eq $data_dir || $cwd eq $real_dir);
		}
		next unless $matches;
		push @pids, $pid;
	}
	return (1, \@pids, '');
}

sub wait_no_lingering_postgres_pids
{
	my ($data_dir, $timeout_s) = @_;
	$timeout_s //= 5;
	my $deadline = clock_gettime(CLOCK_MONOTONIC) + $timeout_s;
	my ($ps_ok, $pids_ref, $ps_err) = (0, [], 'uninitialized');
	while (1)
	{
		($ps_ok, $pids_ref, $ps_err) = find_lingering_postgres_pids($data_dir);
		return (0, [], $ps_err) unless $ps_ok;
		return (1, [], '') unless @$pids_ref;
		last if clock_gettime(CLOCK_MONOTONIC) >= $deadline;
		sleep(0.1);
	}
	return ($ps_ok, $pids_ref, $ps_err);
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

# Wait until every node in $target_ids_ref has autonomously exited (stopped and
# postmaster.pid removed), while verifying no node in the cluster reaches
# ready-to-accept-connections.
sub wait_targets_self_exit
{
	my ($cl, $nodes_ref, $target_ids_ref, $deadline_ts) = @_;
	my @members = @$nodes_ref;
	my @all_ids = (0 .. $#members);
	my @targets = @$target_ids_ref;
	my %stopped;
	my %saw_output;
	my $ready_node = -1;
	my $last_err   = '';

	while (1)
	{
		for my $idx (@all_ids)
		{
			my $log = read_log_all($members[$idx]);
			if (length($log) > 0)
			{
				$saw_output{$idx} = 1;
				if ($log =~ $READY_ACCEPT_RE || postmaster_pid_reports_ready($members[$idx]))
				{
					$ready_node = $idx;
					last;
				}
			}
		}
		last if $ready_node >= 0;

		my @pending = grep { !$stopped{$_} && $saw_output{$_} } @targets;
		if (@pending)
		{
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
					if (   $entry->{stopped}
						&& !-e ($members[$nid]->data_dir . '/postmaster.pid'))
					{
						$stopped{$nid} = 1;
					}
				}
			}
		}

		my @remaining = grep { !$stopped{$_} } @targets;
		last unless @remaining;
		last if clock_gettime(CLOCK_MONOTONIC) >= $deadline_ts;
		sleep(0.5);
	}
	return (\%stopped, $ready_node, $last_err);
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

		my ($done_ref, $wait_err) = wait_nodes_stopped($cl, \@members, 15);
		%stopped = %$done_ref if defined($done_ref);
		diag("immediate_stop_cluster wait warning: $wait_err")
		  if defined($wait_err) && length($wait_err);
	}
	for my $idx (@all_ids)
	{
		if ($stopped{$idx})
		{
			eval { $members[$idx]->_update_pid(-1); };
			next;
		}
		eval {
			$members[$idx]->stop('immediate', fail_ok => 1);
			$members[$idx]->_update_pid(-1);
		};
	}
	$cl->{running} = 0;
}

# ---------------------------------------------------------------------------
# Prerequisite: verify --enable-injection-points (hard fail if absent).
# ---------------------------------------------------------------------------
require_injection_build_or_fail();

# ---------------------------------------------------------------------------
# Subcase B: Partial arm (P2 topology: only node1 armed, phase3_timeout=60,
#            default cssd_dead_deadband_factor=3).
#            node0 fails 58R18 <= 60 s; node1/2/3 warn missing node0 in phase 3
#            and fail 53R08 <= 120 s total.
# ---------------------------------------------------------------------------
my $cl_b = PostgreSQL::Test::ClusterPRE2->new_cluster(
	'cf_p2_fc_p2_495b',
	nodes      => 4,
	extra_conf => [
		'log_error_verbosity = verbose',
		'cluster.cssd_heartbeat_interval_ms = 1000',
		'cluster.phase3_timeout = 60',
	]);
push @active_clusters, $cl_b;
my @nodes_b = @{ $cl_b->{nodes} };

# Arm only node1 (the rendezvous responder for node0).
append_local_conf($nodes_b[1], $INJECT_CONF_LINE);

my $t0_b = clock_gettime(CLOCK_MONOTONIC);
my ($start_b_res, $start_b_err) = run_pre2_pg_ctl(
	$cl_b, [0, 1, 2, 3], 'start', ['-W'],
	timeout_s     => 15,
	check_stopped => 0);
$cl_b->{running} = 1;
ok(defined($start_b_res) && @$start_b_res == 4,
	'subcase B: launched all 4 nodes (only node1 armed) with pg_ctl start -W')
  or diag("start_b_err=$start_b_err");
for my $entry (@{ $start_b_res // [] })
{
	is($entry->{rc}, 0,
		"subcase B: pg_ctl start -W launched postmaster on node$entry->{id}")
	  or diag("stderr=$entry->{stderr} err=$entry->{error}");
}

my ($stopped_b0_ref, $ready_b0, $wait_b0_err) =
  wait_targets_self_exit($cl_b, \@nodes_b, [0], $t0_b + $NODE0_LIMIT_S);
my $elapsed_b0 = clock_gettime(CLOCK_MONOTONIC) - $t0_b;
note(
	sprintf(
		'subcase B: node0 exit poll finished in %.2fs (node0_stopped=%d, ready_node=%d)',
		$elapsed_b0, $stopped_b0_ref->{0} ? 1 : 0, $ready_b0));

my ($stopped_b123_ref, $ready_b123, $wait_b123_err) =
  wait_targets_self_exit($cl_b, \@nodes_b, [1, 2, 3], $t0_b + $SUBCASE_B_LIMIT_S);
my $elapsed_b_total = clock_gettime(CLOCK_MONOTONIC) - $t0_b;
note(
	sprintf(
		'subcase B: peers exit poll finished in %.2fs total (peers_stopped=%d/3, ready_node=%d)',
		$elapsed_b_total, scalar(keys %$stopped_b123_ref), $ready_b123));

is($ready_b0, -1,
	'subcase B: no node became ready during node0 58R18 window');
is($ready_b123, -1,
	'subcase B: no node became ready during node1/2/3 phase-3 53R08 window');

my %stopped_b_all = (
	($stopped_b0_ref->{0} ? (0 => 1) : ()),
	%$stopped_b123_ref,
);
if (scalar(keys %stopped_b_all) < 4)
{
	immediate_stop_cluster($cl_b, \@nodes_b);
}
else
{
	eval { $_->_update_pid(-1); } for @nodes_b;
	$cl_b->{running} = 0;
}

# Common 4/4 invariants for Subcase B.
for my $idx (0 .. 3)
{
	my $n       = $nodes_b[$idx];
	my $log     = read_log_all($n);
	my @severes = extract_matching_lines($log, $SEVERE_BUG_RE, 10);

	ok(!-e ($n->data_dir . '/postmaster.pid'),
		"subcase B: node$idx has no postmaster.pid after exit");
	my ($p_out, $p_err) = ('', '');
	my $p_rc = $n->psql('postgres', 'SELECT 1', stdout => \$p_out, stderr => \$p_err, timeout => 10);
	ok($p_rc != 0,
		"subcase B: node$idx refuses client SQL connections");
	my ($ps_ok, $lingering_ref, $ps_err) = wait_no_lingering_postgres_pids($n->data_dir, 5);
	is($ps_ok ? scalar(@$lingering_ref) : -1, 0,
		"subcase B: node$idx has zero lingering postgres processes for its data directory")
	  or diag("subcase B node$idx ps_ok=$ps_ok ps_err=$ps_err lingering PIDs: " . join(',', @$lingering_ref));
	is(scalar(@severes), 0,
		"subcase B: node$idx logged zero PANIC/TRAP/FailedAssertion/segfault")
	  or diag("subcase B node$idx severe hits: " . join(' || ', @severes));
	unlike($log, $READY_ACCEPT_RE,
		"subcase B: node$idx never became ready to accept connections");
}

# node0 (unverified node) assertions.
{
	my $log0 = read_log_all($nodes_b[0]);
	ok($stopped_b0_ref->{0},
		"subcase B: unverified node0 autonomously exited within ${NODE0_LIMIT_S}s")
	  or diag("wait_b0_err=$wait_b0_err; node0 tail: " . log_tail_excerpt($log0, 40));
	unlike($log0, $INJECT_SKIP_RE,
		'subcase B: node0 was not armed with injection skip');
	unlike($log0, $VERIFIED_RE,
		'subcase B: node0 never verified the cross-node storage contract');
	like($log0, $WARN_TIMEOUT_RE,
		'subcase B: node0 logged CF phase-2 rendezvous timeout WARNING (30000 ms)');
	like(
		$log0,
		qr/DETAIL:\s+PGRAC_FAMILY=CF_PHASE2 PGRAC_REASON=RENDEZVOUS_TIMEOUT node=0 peer=1 timeout_ms=30000 cssd_heartbeat_interval_ms=1000\b/,
		'subcase B: node0 logged structured RENDEZVOUS_TIMEOUT DETAIL with peer=1');
	like($log0, $FATAL_58R18_RE,
		'subcase B: node0 failed closed with FATAL 58R18');
	like(
		$log0,
		qr/DETAIL:\s+PGRAC_FAMILY=CF_PHASE2 PGRAC_REASON=STORAGE_CONTRACT_UNVERIFIED node=0 configured_nodes=4 contract_state=\d+\b/,
		'subcase B: node0 logged structured STORAGE_CONTRACT_UNVERIFIED DETAIL');
	like($log0, $HINT_58R18_RE,
		'subcase B: node0 emitted actionable 58R18 HINT');
	unlike($log0, $ABORT_STARTUP_RE,
		'subcase B: node0 exited directly in postmaster phase 3 without startup process failure');
	unlike($log0, $FORMATION_MARKER_RE,
		'subcase B: unverified node0 never submitted a cold-formation marker');
	unlike($log0, $CSSD_OR_QUORUM_START_RE,
		'subcase B: unverified node0 never started CSSD or entered recovery quorum');
}

# node1 (only armed node) explicit injection hit; node2/node3 unarmed.
like(read_log_all($nodes_b[1]), $INJECT_SKIP_RE,
	"subcase B: armed node1 triggered $INJECT_POINT_NAME injection skip");
unlike(read_log_all($nodes_b[2]), $INJECT_SKIP_RE,
	'subcase B: unarmed node2 did not trigger injection skip');
unlike(read_log_all($nodes_b[3]), $INJECT_SKIP_RE,
	'subcase B: unarmed node3 did not trigger injection skip');

# node1/2/3 (verified peers waiting in phase 3 for complete cold formation) assertions.
for my $idx (1, 2, 3)
{
	my $log = read_log_all($nodes_b[$idx]);
	my @p3_warns = extract_matching_lines(
		$log,
		qr/DETAIL:\s+PGRAC_FAMILY=COLD_FORMATION PGRAC_REASON=COLD_FORMATION_PENDING node=$idx\b.*missing_peers=\[[^\]]*\bnode0\b/,
		40);

	ok($stopped_b123_ref->{$idx},
		"subcase B: verified peer node$idx autonomously exited within ${SUBCASE_B_LIMIT_S}s total")
	  or diag("wait_b123_err=$wait_b123_err; node$idx tail: " . log_tail_excerpt($log, 45));
	like(
		$log,
		qr/cluster cf phase-2:\s+cross-node storage rename contract verified with node 0/,
		"subcase B: node$idx verified the cross-node storage rename contract with node 0");
	unlike($log, qr/FATAL:\s+58R18:/,
		"subcase B: verified peer node$idx did not raise FATAL 58R18");
	unlike($log, qr/PGRAC_REASON=STORAGE_CONTRACT_UNVERIFIED/,
		"subcase B: verified peer node$idx logged zero STORAGE_CONTRACT_UNVERIFIED");
	like($log, $WARN_PHASE3_COLD_RE,
		"subcase B: verified peer node$idx emitted periodic phase-3 cold-formation WARNING");
	cmp_ok(scalar(@p3_warns), '>=', 1,
		"subcase B: verified peer node$idx emitted >= 1 COLD_FORMATION_PENDING WARNING naming missing node0")
	  or diag("subcase B node$idx tail: " . log_tail_excerpt($log, 45));
	like($log, $FATAL_53R08_RE,
		"subcase B: verified peer node$idx failed closed with FATAL 53R08 at phase3_timeout");
	like(
		$log,
		qr/DETAIL:\s+PGRAC_FAMILY=COLD_FORMATION PGRAC_REASON=COLD_FORMATION_TIMEOUT node=$idx\b.*missing_peers=\[[^\]]*\bnode0\b/,
		"subcase B: verified peer node$idx logged COLD_FORMATION_TIMEOUT DETAIL naming missing node0");
	like($log, $HINT_53R08_RE,
		"subcase B: verified peer node$idx emitted actionable 53R08 HINT naming missing node0 and phase3_timeout");
	unlike($log, $ABORT_STARTUP_RE,
		"subcase B: verified peer node$idx exited directly in postmaster phase 3 without startup process failure");
}

done_testing();
