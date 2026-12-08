#!/usr/bin/env perl
# Copyright (c) 2026, pgrac contributors
# Author: SqlRush <sqlrush@gmail.com>
#
# Four-node shared-config (ClusterPRE2) end-to-end verification that staggered
# cold start honors the 30 s floor
# max(30000 ms, 3 * cluster.cssd_heartbeat_interval_ms) even when
# cluster.cf_enqueue_timeout_ms is small:
#
#   With cluster.cf_enqueue_timeout_ms=1000 and
#   cluster.cssd_heartbeat_interval_ms=2000, node0/node2/node3 start first and
#   node1 starts 10 s later (exceeding both 1 s and 6 s while staying inside
#   the 30 s rendezvous floor). All four nodes must still verify the storage
#   contract, reach OPEN, report the configured GUC values via SHOW/pg_settings,
#   execute cross-node DML, and stop cleanly.

use strict;
use warnings;

use Cwd qw(abs_path);
use FindBin;
use lib "$FindBin::RealBin/../../perl";

use IPC::Run qw(run timeout);
use JSON::PP qw(decode_json encode_json);
use PostgreSQL::Test::ClusterPRE2;
use Test::More;
use Time::HiRes qw(clock_gettime CLOCK_MONOTONIC sleep);

my $PRE2_DIR      = "$FindBin::RealBin/../pre2";
my $SQL_TIMEOUT_S = 30;
my $STAGGER_S     = 10;
my $START_BUDGET  = ($ENV{PGRAC_PRE2_START_BUDGET} && $ENV{PGRAC_PRE2_START_BUDGET} =~ /^[1-9][0-9]*$/)
  ? ($ENV{PGRAC_PRE2_START_BUDGET} + 0)
  : 120;
my $STOP_BUDGET   = ($ENV{PGRAC_PRE2_STOP_BUDGET} && $ENV{PGRAC_PRE2_STOP_BUDGET} =~ /^[1-9][0-9]*$/)
  ? ($ENV{PGRAC_PRE2_STOP_BUDGET} + 0)
  : 120;

my $VERIFIED_RE =
  qr/cluster cf phase-2:\s+cross-node storage rename contract verified with node \d+/;
my $SEVERE_BUG_RE =
  qr/\bPANIC:|TRAP:\s+FailedAssertion|\bFailedAssertion\b|Segmentation fault/;
my $NORMAL_SHUTDOWN_RE =
  qr/database system is shut down/;
my $ABNORMAL_SHUTDOWN_RE =
  qr/PANIC:|terminated by signal|abnormal database system shutdown|reinitializing|server process .*exited with exit code [1-9]/;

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

sub log_size
{
	my ($node) = @_;
	my $path = $node->logfile;
	return 0 unless -f $path;
	my $sz = -s $path;
	return defined($sz) ? $sz : 0;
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

# Match BlackBox.native_ready(): require postmaster.pid line 8 == 'ready'
# before opening any SQL probe so startup does not log 57P03 FATALs.
sub native_ready
{
	my ($node) = @_;
	my $data_dir = $node->data_dir;
	my $pidfile  = $data_dir . '/postmaster.pid';
	return 0 unless -f $pidfile;
	open(my $fh, '<', $pidfile) or return 0;
	my @lines = <$fh>;
	close($fh);
	return 0 if @lines < 8;
	for my $line (@lines)
	{
		$line =~ s/[\r\n]+\z//;
	}
	return 0 unless $lines[0] =~ /^[1-9][0-9]*$/;
	my $pid_dir  = abs_path($lines[1]);
	my $real_dir = abs_path($data_dir);
	return 0 unless defined($pid_dir) && defined($real_dir) && $pid_dir eq $real_dir;
	$lines[7] =~ s/^\s+|\s+\z//g;
	return $lines[7] eq 'ready' ? 1 : 0;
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

# Execute a clean normal fast shutdown equivalent to BlackBox.shared_stop()
# without requiring blackbox-state.json (which is only created by shared_start):
#   1. Snapshot all 4 postmasters and every descendant PID from ps.
#   2. Dispatch pg_ctl stop -m fast -W to each node sequentially.
#   3. Wait until all 4 nodes report stopped (pg_ctl status == 3) and zero
#      owned postmaster/descendant PIDs remain in the process table.
sub clean_normal_stop_cluster
{
	my ($cl, $budget_s) = @_;
	$budget_s //= 120;

	my $py_helper = <<'PY';
import json
import os
from pathlib import Path
import shutil
import sys
import time

pre2_dir = sys.argv[1]
sys.path.insert(0, pre2_dir)
from blackbox import BlackBox

req = json.load(sys.stdin)
layout = req['layout']
budget = float(req.get('budget_s', 120))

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
driver.phase_budget(budget)
nodes = list(layout.get('nodes', []))

out = {
    'ok': False,
    'dispatch_ok': False,
    'all_stopped': False,
    'survivors': None,
    'exited_pids': [],
    'dispatch_results': [],
    'error': '',
}

try:
    process_table = BlackBox.processes()
    owned = {}
    for node in nodes:
        if driver.is_stopped(node):
            raise RuntimeError(f"node{node['id']} already stopped before normal shutdown")
        pid_lines = (Path(node['data_dir']) / 'postmaster.pid').read_text().splitlines()
        if not pid_lines or not pid_lines[0].isdigit():
            raise RuntimeError(f"node{node['id']} postmaster.pid missing valid PID")
        pid = int(pid_lines[0])
        if pid not in process_table:
            raise RuntimeError(f"node{node['id']} postmaster PID {pid} missing from process inventory")
        owned[pid] = process_table[pid][1]
    while True:
        more = {pid: info[1] for pid, info in process_table.items()
                if info[0] in owned and pid not in owned}
        if not more:
            break
        owned.update(more)

    driver.record(dict(before_normal_stop=owned, nodes=[n['id'] for n in nodes]))
    dispatch_ok = True
    for node in nodes:
        res = driver.command(
            'pg_ctl',
            ['stop', '-D', node['data_dir'], '-m', 'fast', '-W'],
            check=False,
            seconds=15,
        )
        entry = {
            'id': node['id'],
            'rc': res.returncode,
            'stdout': (res.stdout or '').strip(),
            'stderr': (res.stderr or '').strip(),
        }
        out['dispatch_results'].append(entry)
        if res.returncode != 0:
            dispatch_ok = False
    out['dispatch_ok'] = dispatch_ok

    while True:
        current = BlackBox.processes()
        survivors = [pid for pid, identity in owned.items()
                     if pid in current and current[pid][1] == identity]
        stopped = all(driver.is_stopped(node) for node in nodes)
        out['survivors'] = sorted(survivors)
        out['all_stopped'] = bool(stopped)
        if stopped and not survivors:
            break
        driver.remaining()
        time.sleep(0.1)

    driver.record(dict(normal_stop_complete=True, exited_pids=sorted(owned)))
    out['exited_pids'] = sorted(owned)
    out['ok'] = bool(out['dispatch_ok'] and out['all_stopped'] and not out['survivors'])
except Exception as exc:
    out['error'] = str(exc)

print(json.dumps(out))
PY

	my $payload = encode_json(
		{
			layout   => $cl->{layout},
			budget_s => $budget_s,
		});
	my ($py_out, $py_err) = ('', '');
	my $py_ok = eval {
		run(
			[$ENV{PYTHON} // 'python3', '-c', $py_helper, $PRE2_DIR],
			'<',  \$payload,
			'>',  \$py_out,
			'2>', \$py_err,
			timeout($budget_s + 20));
		1;
	};
	if (!$py_ok)
	{
		my $err = $@ // 'unknown helper error';
		chomp($err);
		return (undef, "clean_normal_stop_cluster failed: $err stderr=$py_err");
	}
	my $decoded = eval { decode_json($py_out) };
	if (!$decoded || ref($decoded) ne 'HASH')
	{
		return (undef, "clean_normal_stop_cluster invalid JSON: out=$py_out err=$py_err");
	}
	return ($decoded, $decoded->{error} // '');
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

sub verify_gucs_logs_and_dml
{
	my ($label, $nodes_ref, $table_name) = @_;
	my @members = @$nodes_ref;

	for my $idx (0 .. $#members)
	{
		my $n = $members[$idx];
		is(
			$n->safe_psql('postgres', 'SHOW cluster.cf_enqueue_timeout_ms', timeout => $SQL_TIMEOUT_S),
			'1s',
			"$label: node$idx SHOW cluster.cf_enqueue_timeout_ms is 1s");
		is(
			$n->safe_psql(
				'postgres',
				"SELECT setting FROM pg_settings WHERE name = 'cluster.cf_enqueue_timeout_ms'",
				timeout => $SQL_TIMEOUT_S),
			'1000',
			"$label: node$idx pg_settings cluster.cf_enqueue_timeout_ms is 1000 ms");
		is(
			$n->safe_psql('postgres', 'SHOW cluster.cssd_heartbeat_interval_ms', timeout => $SQL_TIMEOUT_S),
			'2s',
			"$label: node$idx SHOW cluster.cssd_heartbeat_interval_ms is 2s");
		is(
			$n->safe_psql(
				'postgres',
				"SELECT setting FROM pg_settings WHERE name = 'cluster.cssd_heartbeat_interval_ms'",
				timeout => $SQL_TIMEOUT_S),
			'2000',
			"$label: node$idx pg_settings cluster.cssd_heartbeat_interval_ms is 2000 ms");

		my $log     = read_log_all($n);
		my @severes = extract_matching_lines($log, $SEVERE_BUG_RE, 10);
		like($log, $VERIFIED_RE,
			"$label: node$idx verified the cross-node storage rename contract")
		  or diag("$label node$idx log tail: " . log_tail_excerpt($log, 40));
		unlike($log, qr/PGRAC_REASON=RENDEZVOUS_TIMEOUT/,
			"$label: node$idx logged zero CF phase-2 RENDEZVOUS_TIMEOUT warnings");
		unlike($log, qr/FATAL:\s+58R18:/,
			"$label: node$idx logged zero FATAL 58R18 refusals");
		unlike($log, qr/PGRAC_REASON=STORAGE_CONTRACT_UNVERIFIED/,
			"$label: node$idx logged zero STORAGE_CONTRACT_UNVERIFIED diagnostics");
		unlike($log, qr/PGRAC_REASON=MOUNT_WAIT_(?:PENDING|TIMEOUT)/,
			"$label: node$idx logged zero W3 mount-wait pending/timeout diagnostics");
		is(scalar(@severes), 0,
			"$label: node$idx logged zero PANIC/TRAP/FailedAssertion/segfault")
		  or diag("$label node$idx severe hits: " . join(' || ', @severes));
	}

	$members[0]->safe_psql(
		'postgres',
		"CREATE TABLE $table_name (id integer PRIMARY KEY, origin integer NOT NULL, note text NOT NULL);",
		timeout => $SQL_TIMEOUT_S);
	for my $idx (0 .. $#members)
	{
		my $row_id = $idx + 1;
		$members[$idx]->safe_psql(
			'postgres',
			"INSERT INTO $table_name VALUES ($row_id, $idx, '${label}_node$idx');",
			timeout => $SQL_TIMEOUT_S);
	}
	for my $idx (0 .. $#members)
	{
		is(
			$members[$idx]->safe_psql(
				'postgres',
				"SELECT count(*) FROM $table_name",
				timeout => $SQL_TIMEOUT_S),
			'4',
			"$label: node$idx reads all 4 cross-node committed rows");
	}
}

sub wait_staggered_cluster_open
{
	my ($cl, $nodes_ref, $budget_s) = @_;
	my @members  = @$nodes_ref;
	my $deadline = clock_gettime(CLOCK_MONOTONIC) + $budget_s;
	my %ready;
	my $sysid;

	while (1)
	{
		for my $idx (0 .. $#members)
		{
			next if $ready{$idx};
			my $n = $members[$idx];
			next unless native_ready($n);
			my ($out, $err) = ('', '');
			my $rc = $n->psql(
				'postgres',
				q{SELECT system_identifier::text || '|' || catalog_version_no FROM pg_control_system()},
				stdout  => \$out,
				stderr  => \$err,
				timeout => 10);
			next unless $rc == 0 && defined($out);
			$out =~ s/\s+\z//;
			my ($cur_sysid, $cat_ver) = split /\|/, $out;
			next unless defined($cur_sysid) && $cur_sysid =~ /^[1-9][0-9]*$/
			  && ($cat_ver // '') eq '202612060';
			$sysid //= $cur_sysid;
			die "staggered cold start observed mismatched system_identifier ($cur_sysid != $sysid)"
			  unless $cur_sysid eq $sysid;
			$n->_update_pid(-1);
			$ready{$idx} = 1;
		}
		last if scalar(keys %ready) == scalar(@members);
		last if clock_gettime(CLOCK_MONOTONIC) >= $deadline;
		sleep(0.2);
	}

	return (0, "only " . scalar(keys %ready) . "/4 nodes became SQL-ready within ${budget_s}s")
	  unless scalar(keys %ready) == scalar(@members);

	for my $idx (0 .. $#members)
	{
		my $mode = $members[$idx]->safe_psql(
			'postgres',
			q{SELECT current_setting('cluster.enabled') || '|' ||
			         current_setting('cluster.shared_catalog') || '|' ||
			         current_setting('cluster.shared_config') || '|' ||
			         current_setting('cluster.controlfile_shared_authority') || '|' ||
			         current_setting('cluster.merged_recovery')},
			timeout => $SQL_TIMEOUT_S);
		return (0, "node$idx mode mismatch: $mode")
		  unless $mode eq 'on|on|on|on|on';
		my $nid = $members[$idx]->safe_psql('postgres', 'SHOW cluster.node_id', timeout => $SQL_TIMEOUT_S);
		return (0, "node$idx cluster.node_id mismatch: $nid")
		  unless $nid eq "$idx";
	}

	my $root = $cl->_driver('root_observation', {});
	return (0, 'missing selected current root observation after staggered cold start')
	  unless ($root->{system_identifier} // '') eq $sysid
	  && ($root->{root_digest} // '') =~ /^[0-9a-f]{64}$/
	  && ($root->{generation} // 0) > 0;
	$cl->{system_identifier} = $sysid;
	$cl->{selected_root}     = $root;
	$cl->wait_open;
	return (1, '');
}

# ---------------------------------------------------------------------------
# Subcase B: Staggered 4-node cold start (node0/2/3 start first, node1 starts
#            10 s later) with cf_enqueue_timeout_ms=1000 and
#            cssd_heartbeat_interval_ms=2000. Proves the 30 s rendezvous floor
#            (node0's rendezvous peer is node1; 10 s exceeds 1 s and 6 s).
# ---------------------------------------------------------------------------
my $cl_b = PostgreSQL::Test::ClusterPRE2->new_cluster(
	'cf_p2_stagger_494b',
	nodes      => 4,
	extra_conf => [
		'log_error_verbosity = verbose',
		'cluster.cf_enqueue_timeout_ms = 1000',
		'cluster.cssd_heartbeat_interval_ms = 2000',
		'cluster.cssd_dead_deadband_factor = 10',
	]);
push @active_clusters, $cl_b;
my @nodes_b = @{ $cl_b->{nodes} };

my @start_log_offsets = map { log_size($_) } @nodes_b;
my $t0_b              = clock_gettime(CLOCK_MONOTONIC);
my ($wave1_res, $wave1_err) = run_pre2_pg_ctl(
	$cl_b, [0, 2, 3], 'start', ['-W'],
	timeout_s     => 15,
	check_stopped => 0);
$cl_b->{running} = 1;
ok(defined($wave1_res) && @$wave1_res == 3,
	'subcase B: launched wave 1 (node0, node2, node3) with pg_ctl start -W')
  or diag("wave1_err=$wave1_err");
for my $entry (@{ $wave1_res // [] })
{
	is($entry->{rc}, 0,
		"subcase B: wave 1 pg_ctl start -W succeeded on node$entry->{id}")
	  or diag("stderr=$entry->{stderr} err=$entry->{error}");
}

note("subcase B: sleeping ${STAGGER_S}s before launching node1 (peer of node0)");
sleep($STAGGER_S);

my ($wave2_res, $wave2_err) = run_pre2_pg_ctl(
	$cl_b, [1], 'start', ['-W'],
	timeout_s     => 15,
	check_stopped => 0);
ok(defined($wave2_res) && @$wave2_res == 1,
	'subcase B: launched wave 2 (node1) 10s later with pg_ctl start -W')
  or diag("wave2_err=$wave2_err");
for my $entry (@{ $wave2_res // [] })
{
	is($entry->{rc}, 0,
		"subcase B: wave 2 pg_ctl start -W succeeded on node$entry->{id}")
	  or diag("stderr=$entry->{stderr} err=$entry->{error}");
}

my ($open_ok, $open_err) = wait_staggered_cluster_open($cl_b, \@nodes_b, $START_BUDGET);
my $stagger_elapsed = clock_gettime(CLOCK_MONOTONIC) - $t0_b;
note(sprintf('subcase B: staggered 4-node cold start finished in %.2fs', $stagger_elapsed));
ok($open_ok,
	'subcase B: 4-node staggered cold start (node1 delayed 10s) reached OPEN within 30s rendezvous floor')
  or diag(
	"open_err=$open_err; node0 tail: "
	  . log_tail_excerpt(read_log_all($nodes_b[0]), 30)
	  . '; node1 tail: '
	  . log_tail_excerpt(read_log_all($nodes_b[1]), 30));

if ($open_ok)
{
	verify_gucs_logs_and_dml('subcase B', \@nodes_b, 'cf_p2_stagger_b');

	my ($stop_info, $stop_err) = clean_normal_stop_cluster($cl_b, $STOP_BUDGET);
	my $dispatch_ok = defined($stop_info) && $stop_info->{dispatch_ok} ? 1 : 0;
	my $all_stopped = defined($stop_info) && $stop_info->{all_stopped} ? 1 : 0;
	my @survivors   = (defined($stop_info) && ref($stop_info->{survivors}) eq 'ARRAY')
	  ? @{ $stop_info->{survivors} }
	  : (-1);

	ok($dispatch_ok,
		'subcase B: pg_ctl stop -m fast -W dispatched cleanly to all 4 nodes')
	  or diag("stop_err=$stop_err dispatch=" . encode_json($stop_info->{dispatch_results} // []));
	ok($all_stopped,
		'subcase B: all 4 nodes reached stopped state after fast shutdown')
	  or diag("stop_err=$stop_err");
	is(scalar(@survivors), 0,
		'subcase B: zero postmaster or descendant processes survived normal shutdown')
	  or diag('surviving PIDs: ' . join(',', @survivors) . " stop_err=$stop_err");

	if ($all_stopped && scalar(@survivors) == 0)
	{
		eval { $_->_update_pid(-1); } for @nodes_b;
		$cl_b->{running} = 0;
	}
	else
	{
		immediate_stop_cluster($cl_b, \@nodes_b);
	}

	for my $idx (0 .. 3)
	{
		ok(!-e ($nodes_b[$idx]->data_dir . '/postmaster.pid'),
			"subcase B: node$idx postmaster.pid removed after clean normal stop");
	}

	my $shutdown_err = '';
	my $shutdown_ok  = eval {
		my $receipt = $cl_b->_driver(
			'shutdown_observation',
			{ nodes => [0, 1, 2, 3], writers => $cl_b->{writers} });
		$receipt->{all_processes_exited} = JSON::PP::true;
		$cl_b->check_evidence('shutdown', $receipt, $cl_b->{system_identifier}, $cl_b->{writers});
		1;
	};
	$shutdown_err = $@ // '' unless $shutdown_ok;
	ok($shutdown_ok,
		'subcase B: shutdown_observation confirmed 4/4 CLOSED writers and durable final checkpoint')
	  or diag("shutdown_observation/check_evidence error: $shutdown_err");

	for my $idx (0 .. 3)
	{
		my $tail   = read_log_since($nodes_b[$idx], $start_log_offsets[$idx]);
		my @fatals = extract_matching_lines($tail, qr/FATAL:/, 20);

		like($tail, $NORMAL_SHUTDOWN_RE,
			"subcase B: node$idx log contains normal shutdown record ('database system is shut down')")
		  or diag("subcase B node$idx log tail: " . log_tail_excerpt($tail, 40));
		unlike($tail, $ABNORMAL_SHUTDOWN_RE,
			"subcase B: node$idx log contains no abnormal shutdown or crash markers")
		  or diag("subcase B node$idx log tail: " . log_tail_excerpt($tail, 40));
		is(scalar(@fatals), 0,
			"subcase B: node$idx log contains zero FATAL lines")
		  or diag("subcase B node$idx FATAL hits: " . join(' || ', @fatals));
	}
}
else
{
	immediate_stop_cluster($cl_b, \@nodes_b);
}

done_testing();
