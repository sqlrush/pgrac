#!/usr/bin/env perl
# Copyright (c) 2026, pgrac contributors
# Author: SqlRush <sqlrush@gmail.com>
#
# Four-node shared-config (ClusterPRE2) end-to-end verification that the
# startup cross-node storage rename-contract handshake timeout is decoupled
# from cluster.cf_enqueue_timeout_ms:
#
#   All four nodes start concurrently with cluster.cf_enqueue_timeout_ms=1000
#   and cluster.cssd_heartbeat_interval_ms=2000. All four nodes must verify
#   the cross-node storage contract, reach OPEN, report the configured GUC
#   values via SHOW/pg_settings, execute cross-node DML, and stop cleanly.

use strict;
use warnings;

use FindBin;
use lib "$FindBin::RealBin/../../perl";

use IPC::Run qw(run timeout);
use JSON::PP qw(decode_json encode_json);
use PostgreSQL::Test::ClusterPRE2;
use Test::More;
use Time::HiRes qw(clock_gettime CLOCK_MONOTONIC sleep);

my $PRE2_DIR      = "$FindBin::RealBin/../pre2";
my $SQL_TIMEOUT_S = 30;

my $VERIFIED_RE =
  qr/cluster cf phase-2:\s+cross-node storage rename contract verified with node \d+/;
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

# ---------------------------------------------------------------------------
# Subcase A: Concurrent 4-node cold formation with cf_enqueue_timeout_ms=1000
#            and cssd_heartbeat_interval_ms=2000.
# ---------------------------------------------------------------------------
my $cl_a = PostgreSQL::Test::ClusterPRE2->new_cluster(
	'cf_p2_decouple_494a',
	nodes      => 4,
	extra_conf => [
		'log_error_verbosity = verbose',
		'cluster.cf_enqueue_timeout_ms = 1000',
		'cluster.cssd_heartbeat_interval_ms = 2000',
		'cluster.cssd_dead_deadband_factor = 10',
	]);
push @active_clusters, $cl_a;
my @nodes_a = @{ $cl_a->{nodes} };

$cl_a->start_cluster;
pass('subcase A: 4-node concurrent cold formation reached OPEN with cf_enqueue_timeout_ms=1000');
verify_gucs_logs_and_dml('subcase A', \@nodes_a, 'cf_p2_decouple_a');

$cl_a->stop_cluster;
for my $idx (0 .. 3)
{
	ok(!-e ($nodes_a[$idx]->data_dir . '/postmaster.pid'),
		"subcase A: node$idx postmaster.pid removed after clean normal stop");
}

done_testing();
