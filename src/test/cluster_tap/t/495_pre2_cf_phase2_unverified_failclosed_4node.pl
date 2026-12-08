#!/usr/bin/env perl
# Copyright (c) 2026, pgrac contributors
# Author: SqlRush <sqlrush@gmail.com>
#
# Four-node shared-config (ClusterPRE2) fail-closed end-to-end verification for
# unverified cross-node storage rename contract handling with all 4 nodes armed
# (requires an --enable-injection-points build; running against a non-injection
# build fails hard rather than silently skipping):
#
#   All four nodes are armed with cluster-cf-phase2-skip-ack, suppress phase-2
#   ACK publication, time out after the 30000 ms rendezvous floor with a
#   structured WARNING, and autonomously abort directly in postmaster phase 3
#   (before starting CSSD/QVOTEC or forking the startup process) with FATAL
#   58R18 (STORAGE_CONTRACT_UNVERIFIED) and an actionable HINT within 60 s.
#   All postmaster.pid files disappear, client connections are refused, zero
#   lingering postgres processes remain, logs contain neither startup process
#   failure nor formation marker, LMON logs STORAGE_CONTRACT_UNVERIFIED at most
#   once per node, zero PANIC/FailedAssertion occur, and no node becomes ready
#   to accept connections.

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
my $SUBCASE_A_LIMIT_S = 60;

my $INJECT_SKIP_RE =
  qr/cluster injection skip:\s+cluster-cf-phase2-skip-ack\b/;
my $WARN_TIMEOUT_RE =
  qr/WARNING:\s+(?:01000:\s+)?cluster cf phase-2:\s+cross-node storage rename contract rendezvous with node \d+ did not complete within 30000 ms/;
my $FATAL_58R18_RE =
  qr/FATAL:\s+58R18:\s+shared storage cross-node rename contract is not verified; aborting startup/;
my $HINT_58R18_RE =
  qr/HINT:\s+Confirm shared storage supports atomic cross-node rename visibility/;
my $ABORT_STARTUP_RE =
  qr/aborting startup due to startup process failure/;
my $FORMATION_MARKER_RE =
  qr/formation marker/i;
my $CSSD_OR_QUORUM_START_RE =
  qr/\bcssd:\s|cluster startup:\s+waiting for recovery quorum|cluster phase 3:\s+recovery quorum established/;
my $LMON_UNVERIFIED_RE =
  qr/PGRAC_FAMILY=SHARED_CONFIG_DELIVERY PGRAC_REASON=STORAGE_CONTRACT_UNVERIFIED\b/;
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
# Subcase A: All 4 nodes armed -> 4/4 autonomous FATAL 58R18 exit <= 60 s.
# ---------------------------------------------------------------------------
my $cl_a = PostgreSQL::Test::ClusterPRE2->new_cluster(
	'cf_p2_fc_all_495a',
	nodes      => 4,
	extra_conf => [
		'log_error_verbosity = verbose',
		'cluster.cssd_heartbeat_interval_ms = 1000',
	]);
push @active_clusters, $cl_a;
my @nodes_a = @{ $cl_a->{nodes} };

for my $idx (0 .. 3)
{
	append_local_conf($nodes_a[$idx], $INJECT_CONF_LINE);
}

my $t0_a = clock_gettime(CLOCK_MONOTONIC);
my ($start_a_res, $start_a_err) = run_pre2_pg_ctl(
	$cl_a, [0, 1, 2, 3], 'start', ['-W'],
	timeout_s     => 15,
	check_stopped => 0);
$cl_a->{running} = 1;
ok(defined($start_a_res) && @$start_a_res == 4,
	'subcase A: launched all 4 armed nodes with pg_ctl start -W')
  or diag("start_a_err=$start_a_err");
for my $entry (@{ $start_a_res // [] })
{
	is($entry->{rc}, 0,
		"subcase A: pg_ctl start -W launched postmaster on node$entry->{id}")
	  or diag("stderr=$entry->{stderr} err=$entry->{error}");
}

my ($stopped_a_ref, $ready_a, $wait_a_err) =
  wait_targets_self_exit($cl_a, \@nodes_a, [0, 1, 2, 3], $t0_a + $SUBCASE_A_LIMIT_S);
my $elapsed_a = clock_gettime(CLOCK_MONOTONIC) - $t0_a;
note(
	sprintf(
		'subcase A: autonomous exit poll finished in %.2fs (stopped=%d/4, ready_node=%d)',
		$elapsed_a, scalar(keys %$stopped_a_ref), $ready_a));

is($ready_a, -1,
	'subcase A: no node unexpectedly reached ready-to-accept-connections')
  or diag("ready node$ready_a tail: " . log_tail_excerpt(read_log_all($nodes_a[$ready_a]), 40));

if (scalar(keys %$stopped_a_ref) < 4)
{
	immediate_stop_cluster($cl_a, \@nodes_a);
}
else
{
	eval { $_->_update_pid(-1); } for @nodes_a;
	$cl_a->{running} = 0;
}

for my $idx (0 .. 3)
{
	my $n   = $nodes_a[$idx];
	my $log = read_log_all($n);
	my @severes = extract_matching_lines($log, $SEVERE_BUG_RE, 10);
	my @lmon_hits = extract_matching_lines($log, $LMON_UNVERIFIED_RE, 20);

	ok($stopped_a_ref->{$idx},
		"subcase A: node$idx autonomously exited within ${SUBCASE_A_LIMIT_S}s")
	  or diag("wait_a_err=$wait_a_err; node$idx tail: " . log_tail_excerpt($log, 40));
	ok(!-e ($n->data_dir . '/postmaster.pid'),
		"subcase A: node$idx has no postmaster.pid after exit");

	my ($p_out, $p_err) = ('', '');
	my $p_rc = $n->psql('postgres', 'SELECT 1', stdout => \$p_out, stderr => \$p_err, timeout => 10);
	ok($p_rc != 0,
		"subcase A: node$idx refuses client SQL connections");
	my ($ps_ok, $lingering_ref, $ps_err) = wait_no_lingering_postgres_pids($n->data_dir, 5);
	is($ps_ok ? scalar(@$lingering_ref) : -1, 0,
		"subcase A: node$idx has zero lingering postgres processes for its data directory")
	  or diag("node$idx ps_ok=$ps_ok ps_err=$ps_err lingering PIDs: " . join(',', @$lingering_ref));

	like($log, $INJECT_SKIP_RE,
		"subcase A: node$idx triggered $INJECT_POINT_NAME injection skip")
	  or diag("node$idx tail: " . log_tail_excerpt($log, 40));
	like($log, $WARN_TIMEOUT_RE,
		"subcase A: node$idx logged CF phase-2 rendezvous timeout WARNING (30000 ms)");
	like(
		$log,
		qr/DETAIL:\s+PGRAC_FAMILY=CF_PHASE2 PGRAC_REASON=RENDEZVOUS_TIMEOUT node=$idx peer=\d+ timeout_ms=30000 cssd_heartbeat_interval_ms=1000\b/,
		"subcase A: node$idx logged structured CF_PHASE2 RENDEZVOUS_TIMEOUT DETAIL");
	like($log, $FATAL_58R18_RE,
		"subcase A: node$idx failed closed with FATAL 58R18");
	like(
		$log,
		qr/DETAIL:\s+PGRAC_FAMILY=CF_PHASE2 PGRAC_REASON=STORAGE_CONTRACT_UNVERIFIED node=$idx configured_nodes=4 contract_state=\d+\b/,
		"subcase A: node$idx logged structured STORAGE_CONTRACT_UNVERIFIED DETAIL");
	like($log, $HINT_58R18_RE,
		"subcase A: node$idx emitted actionable 58R18 HINT");
	unlike($log, $ABORT_STARTUP_RE,
		"subcase A: node$idx exited directly in postmaster phase 3 without startup process failure");
	unlike($log, $FORMATION_MARKER_RE,
		"subcase A: node$idx never submitted a cold-formation marker while unverified");
	unlike($log, $CSSD_OR_QUORUM_START_RE,
		"subcase A: node$idx never started CSSD or entered recovery quorum while unverified");
	cmp_ok(scalar(@lmon_hits), '<=', 1,
		"subcase A: node$idx LMON logged STORAGE_CONTRACT_UNVERIFIED at most once (log-once guard)")
	  or diag("node$idx LMON hits: " . join(' || ', @lmon_hits));
	is(scalar(@severes), 0,
		"subcase A: node$idx logged zero PANIC/TRAP/FailedAssertion/segfault")
	  or diag("node$idx severe hits: " . join(' || ', @severes));
	unlike($log, $READY_ACCEPT_RE,
		"subcase A: node$idx never became ready to accept connections");
}

done_testing();
