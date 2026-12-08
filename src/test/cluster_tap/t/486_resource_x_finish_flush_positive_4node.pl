#!/usr/bin/env perl
#-------------------------------------------------------------------------
#
# 486_resource_x_finish_flush_positive_4node.pl
#    Four-node exact-target Resource-X retained-source FlushBuffer positive
#    path (requires --enable-injection).  Split from t/400 so production
#    non-injection PRE2 liveness and injection-build finish-Flush verification
#    both run cleanly.  Exact destructive containment belongs to
#    t/406_resource_x_finish_flush_failclosed_4node.pl.
#
# Author: SqlRush <sqlrush@gmail.com>
# Portions Copyright (c) 2026, pgrac contributors
#
#-------------------------------------------------------------------------

use strict;
use warnings FATAL => 'all';

use Cwd qw(abs_path);
use FindBin;
use lib "$FindBin::RealBin/../../perl";
use IPC::Run ();
use JSON::PP qw(decode_json encode_json);
use PostgreSQL::Test::ClusterPRE2;
use PostgreSQL::Test::Utils;
use Test::More;
use Time::HiRes qw(time usleep);

my $quad;
my $normal_stop_attempted = 0;
my $cluster_stopped = 0;

sub immediate_stop_cluster
{
	my ($cluster) = @_;
	my @members = $cluster->nodes;
	my %stopped_by_id;
	my $pre2_dir = abs_path("$FindBin::RealBin/../pre2");

	my $py_helper = <<'PY';
import json
import os
from pathlib import Path
import shutil
import sys

pre2_dir = sys.argv[1]
sys.path.insert(0, pre2_dir)
from blackbox import BlackBox

layout = json.load(sys.stdin)
bindir = os.environ.get('PGRAC_PRE2_BINDIR')
if not bindir:
    pg_ctl = shutil.which('pg_ctl')
    if not pg_ctl:
        raise RuntimeError('pg_ctl is unavailable for immediate stop')
    bindir = str(Path(pg_ctl).parent)

profile_path = os.environ.get('PGRAC_PRE2_ENTRY_FILE')
profile = json.loads(Path(profile_path).read_text()) if profile_path else None
driver_class = BlackBox
if profile and profile.get('fixture', {}).get('kind') == 'local-cohort-v1':
    from cohort_entry import CohortEntry
    driver_class = CohortEntry

driver = driver_class(layout, bindir, profile)
driver.phase_budget(45.0)
results = []
for node in layout.get('nodes', []):
    entry = {'id': node['id'], 'stopped': False, 'rc': -1, 'error': ''}
    try:
        res = driver.command(
            'pg_ctl',
            ['stop', '-D', node['data_dir'], '-m', 'immediate', '-w', '-t', '10'],
            check=False,
            seconds=15,
        )
        entry['rc'] = res.returncode
        entry['stopped'] = (res.returncode == 0) or driver.is_stopped(node)
        if not entry['stopped']:
            entry['error'] = (res.stderr or res.stdout or '').strip()
    except Exception as exc:
        entry['error'] = str(exc)
    results.append(entry)

print(json.dumps({'results': results}))
PY

	my $layout_json = encode_json($cluster->{layout});
	my ($py_out, $py_err) = ('', '');
	my $py_ok = eval {
		IPC::Run::run(
			[ $ENV{PYTHON} // 'python3', '-c', $py_helper, $pre2_dir ],
			'<',  \$layout_json,
			'>',  \$py_out,
			'2>', \$py_err,
			IPC::Run::timeout(50));
	};
	my $py_eval_err = $@ // '';
	if ($py_ok && length($py_out))
	{
		my $decoded = eval { decode_json($py_out) };
		if (ref($decoded) eq 'HASH' && ref($decoded->{results}) eq 'ARRAY')
		{
			for my $entry (@{$decoded->{results}})
			{
				my $id = $entry->{id};
				next unless defined($id) && $id >= 0 && $id < @members;
				if ($entry->{stopped})
				{
					$stopped_by_id{$id} = 1;
					$members[$id]->_update_pid(0);
				}
				else
				{
					diag(sprintf(
						'PRE2 adapter immediate stop for node%d returned rc=%d err=%s',
						$id, $entry->{rc} // -1, $entry->{error} // ''));
				}
			}
		}
		else
		{
			diag("PRE2 adapter immediate stop returned invalid JSON: $py_out (err=$py_err)");
		}
	}
	else
	{
		diag("PRE2 adapter immediate stop helper failed (err=$py_eval_err stderr=$py_err)");
	}

	for my $idx (0 .. $#members)
	{
		next if $stopped_by_id{$idx};
		my $fallback_ok = eval {
			local $ENV{PATH} = (defined($ENV{PGRAC_PRE2_BINDIR}) && -d $ENV{PGRAC_PRE2_BINDIR})
			  ? "$ENV{PGRAC_PRE2_BINDIR}:$ENV{PATH}"
			  : $ENV{PATH};
			$members[$idx]->stop('immediate', fail_ok => 1);
		};
		my $fb_err = $@ // '';
		diag("fallback immediate stop for node$idx failed: $fb_err")
		  unless $fallback_ok;
	}
	$cluster->{running} = 0;
}

sub stop_cluster_clean
{
	$normal_stop_attempted = 1;
	$quad->stop_cluster;
	$normal_stop_attempted = 0;
}

END
{
	if (defined($quad) && $quad->{running} && !$cluster_stopped)
	{
		my $status = $?;
		my $stopped = 0;
		{
			local $?;
			if (!$normal_stop_attempted)
			{
				$stopped = eval { $quad->stop_cluster; 1 };
				diag("failure-path normal stop failed: $@") unless $stopped;
			}
			if (!$stopped)
			{
				diag('falling back to immediate stop for remaining PRE2 members');
				immediate_stop_cluster($quad);
			}
		}
		$? = $status || ($stopped ? 0 : 1);
	}
}

sub state_int
{
	my ($node, $category, $key) = @_;
	my $value = $node->safe_psql('postgres',
		qq{SELECT value FROM pg_cluster_state
		   WHERE category='$category' AND key='$key'});
	die "missing or non-integer pg_cluster_state key $category.$key: ["
		. (defined($value) ? $value : '<undef>') . "]\n"
		unless defined($value) && $value =~ /\A\d+\z/;
	return $value + 0;
}

sub write_retry
{
	my ($node, $sql, $attempts) = @_;
	$attempts //= 20;
	my ($last_rc, $last_out, $last_err);

	for (1 .. $attempts)
	{
		my ($rc, $out, $err) =
			$node->psql('postgres', $sql, timeout => 30);
		($last_rc, $last_out, $last_err) = ($rc, $out, $err);
		return 1 if defined($rc) && $rc == 0;
		usleep(300_000);
	}
	diag('setup retry exhausted: rc='
		. (defined($last_rc) ? $last_rc : '<undef>')
		. ' stdout=[' . ($last_out // '') . '] stderr=['
		. ($last_err // '') . ']');
	return 0;
}

sub wait_for_lms_finish_flush_reload
{
	my ($node, $log_offset, $expected_workers, $expected_armed,
		$expected_value, $expected_target, $timeout_seconds) = @_;
	my $deadline = time() + $timeout_seconds;
	my $last_log = '';

	do
	{
		$last_log = substr(slurp_file($node->logfile), $log_offset);
		my %ready_workers;
		while ($last_log =~ /cluster_lms: DATA worker=(\d+) applied PCM-X finish Flush injection config: pid=\d+ armed=(true|false) value="([^"]*)" target="([^"]*)"/g)
		{
			my ($worker_id, $armed, $value, $target) = ($1, $2, $3, $4);
			next unless $armed eq $expected_armed && $value eq $expected_value
				&& $target eq $expected_target;
			$ready_workers{$worker_id} = 1;
		}
		return (1, $last_log) if scalar(keys %ready_workers) == $expected_workers;
		usleep(100_000);
	} while (time() < $deadline);

	return (0, $last_log);
}

sub pcm_xq_dirty_retain_block0_tag
{
	my ($node, $shared_root) = @_;
	die "L2F shared data root is unavailable\n"
		unless defined($shared_root) && $shared_root ne '';
	my $row = $node->safe_psql('postgres', q{
		SELECT c.relname || '|' ||
			COALESCE(NULLIF(c.reltablespace, 0), d.dattablespace)::text || '|' ||
			d.oid::text || '|' || pg_relation_filenode(c.oid)::text || '|' ||
			0::text || '|' || 0::text || '|' ||
			pg_relation_filepath(c.oid)
		FROM pg_class AS c
		JOIN pg_database AS d ON d.datname = current_database()
		WHERE c.oid = 'pcm_xq_dirty_retain'::regclass
	});
	my @fields = split(/\|/, $row, -1);

	die "L2F catalog tag projection returned [$row]\n"
		unless @fields == 7;
	my ($relname, $spc_oid, $db_oid, $rel_number, $fork_number,
		$block_number, $relation_path) = @fields;
	die "L2F catalog tag relation mismatch: [$relname]\n"
		unless $relname eq 'pcm_xq_dirty_retain';
	die "L2F catalog tag contains a non-decimal identity: [$row]\n"
		unless $spc_oid =~ /\A\d+\z/
			&& $db_oid =~ /\A\d+\z/
			&& $rel_number =~ /\A\d+\z/
			&& $fork_number =~ /\A\d+\z/
			&& $block_number =~ /\A\d+\z/;
	die "L2F catalog tag contains an out-of-range identity: [$row]\n"
		unless $spc_oid > 0 && $spc_oid <= 4_294_967_295
			&& $db_oid > 0 && $db_oid <= 4_294_967_295
			&& $rel_number > 0 && $rel_number <= 4_294_967_295
			&& $fork_number == 0 && $block_number == 0;
	die "L2F catalog path is not a safe main-fork path: [$relation_path]\n"
		unless defined($relation_path) && $relation_path ne ''
			&& $relation_path !~ m{(?:\A|/)\.\.(?:/|\z)}
			&& $relation_path =~ m{(?:\A|/)\Q$rel_number\E\z};
	my $physical_path = "$shared_root/$relation_path";
	my $physical_bytes = -s $physical_path;
	die "L2F shared main fork has no physical block 0: [$physical_path]\n"
		unless defined($physical_bytes) && $physical_bytes > 0;
	return join('/', $spc_oid, $db_oid, $rel_number, $fork_number,
		$block_number);
}

$quad = PostgreSQL::Test::ClusterPRE2->new_cluster(
	'rx_finish_flush_pos',
	nodes               => 4,
	blackbox            => 1,
	required_operations => [],
	extra_conf          => [
		'autovacuum = off',
		'cluster.lms_workers = 2',
		'cluster.read_scache = on',
		'cluster.quorum_poll_interval_ms = 500',
		'cluster.join_convergence_timeout_ms = 30000',
		'cluster.crossnode_runtime_visibility = on',
		'cluster.page_scn_shortcut = on',
		'cluster.past_image = on',
		'cluster.crossnode_write_write = on',
		'cluster.undo_gcs_coherence = on',
		'cluster.crossnode_cr_data_plane = on',
		'cluster.gcs_reply_timeout_ms = 3000',
		'cluster.gcs_block_retransmit_max_retries = 8',
		'cluster.cssd_heartbeat_interval_ms = 2000',
		'cluster.cssd_dead_deadband_factor = 10',
	]);

$quad->start_cluster;

for my $from (0 .. 3)
{
	is($quad->node($from)->safe_psql('postgres', 'SELECT 1'), '1',
		"L2F node$from is alive");
	for my $to (0 .. 3)
	{
		next if $from == $to;
		ok($quad->wait_for_peer_state($from, $to, 'connected', 45),
			"L2F node$from sees node$to connected");
	}
	ok($quad->node($from)->poll_query_until('postgres',
			q{SELECT in_quorum FROM pg_cluster_quorum_state}, 't'),
		"L2F node$from observes current quorum");
}

# PRE2 native startup uses Linux block-device voting disks and drives both
# R4 and Resource-X through OPEN_APPLIED before serving SQL.
my $pgrd_mirror = $quad->shared_root . '/pg_undo/pgrac_undo_root.control';
ok(-f $pgrd_mirror, 'L2F PRE2 native startup published the shared PGRD mirror')
	or BAIL_OUT('PRE2 PGRD mirror was not published');

for my $node_id (0 .. 3)
{
	is($quad->node($node_id)->safe_psql('postgres', q{
		SELECT value FROM pg_cluster_state
		WHERE category='pcm' AND key='resource_x_gate_phase'
	}), 'open', "L2F node$node_id Resource-X gate is OPEN_APPLIED");
}

# Under PRE2 shared catalog, create the target table once on node0.
$quad->node0->safe_psql('postgres', q{
	CREATE TABLE pcm_xq_dirty_retain (
		id integer,
		v bigint NOT NULL
	) WITH (fillfactor = 100)
});

# Seed and vacuum one target page so node1's later INSERT obtains that exact
# heap page from the FSM and asks for X directly.  An UPDATE would first read
# the row into a requester-local S mirror, making the authority selector take
# the intentional self-source path instead of the remote finish path tested
# here.  The node0 UPDATE after this checkpoint is the sole dirty source.
ok(write_retry($quad->node0,
	q{INSERT INTO pcm_xq_dirty_retain(id, v) VALUES (1, 0)}),
	'L2F seeded the direct-X target page');
ok(write_retry($quad->node0, 'VACUUM pcm_xq_dirty_retain'),
	'L2F published target-page free space before the direct-X request');
ok(write_retry($quad->node0, 'CHECKPOINT'),
	'L2F baseline checkpointed before the dirty retain leg');
my @dirty_retain_tags = map {
	pcm_xq_dirty_retain_block0_tag(
		$quad->node($_), $quad->shared_root)
} (0 .. 3);
is(scalar(grep { $_ eq $dirty_retain_tags[0] } @dirty_retain_tags), 4,
	'L2F all nodes resolve the same catalog-authoritative block-0 target');
my $dirty_retain_target = $dirty_retain_tags[0];
# Compute the exact 4-node GRD master for block 0 via PostgreSQL's own
# hashoidvector(), which calls the identical hash_bytes(&tag, 20) used by
# cluster_gcs_lookup_master().
my $dirty_retain_oidvec = join(' ', split('/', $dirty_retain_target));
my $dirty_retain_master = $quad->node0->safe_psql('postgres',
	qq{SELECT (hashoidvector('$dirty_retain_oidvec'::oidvector)::bigint & 4294967295) % 4});
like($dirty_retain_master, qr/\A[0-3]\z/,
	'L2F target block-0 resolves to a unique declared 4-node GRD master');

# Under PRE2 shared_config=on, local injection GUCs are refused by shared
# runtime reconfiguration and SIGHUP reloads only the selected shared-config
# root.  Apply both local injection GUCs in each target member's postgresql.conf
# (plus unsampled BLOCK_TO_N_ARRIVAL tracing on holder node0) across a clean
# same-DATA stop/restart so postmaster loads them at PGC_POSTMASTER time,
# assert all active values via SHOW, then send SIGHUP so DATA workers emit
# their reload acknowledgement line.
stop_cluster_clean();
my $target_guc_line =
	"cluster.pcm_x_retain_flush_error_target = '$dirty_retain_target'\n";
my $arm_points = 'cluster-pcm-x-retain-flush-error';
for my $node_id (0, 1)
{
	$quad->node($node_id)->append_conf('postgresql.conf',
		$target_guc_line . "cluster.injection_points = '$arm_points'\n");
}
$quad->node0->append_conf('postgresql.conf', "cluster.trace_tx_identity = on\n");
my $dirty_flush_log_offset = (-s $quad->node0->logfile) // 0;
my $dirty_requester_log_offset = (-s $quad->node1->logfile) // 0;
$quad->restart_cluster;

for my $from (0 .. 3)
{
	is($quad->node($from)->safe_psql('postgres', 'SELECT 1'), '1',
		"L2F node$from is alive after armed restart");
	for my $to (0 .. 3)
	{
		next if $from == $to;
		ok($quad->wait_for_peer_state($from, $to, 'connected', 45),
			"L2F node$from sees node$to connected after armed restart");
	}
	ok($quad->node($from)->poll_query_until('postgres',
			q{SELECT in_quorum FROM pg_cluster_quorum_state}, 't'),
		"L2F node$from observes current quorum after armed restart");
	is($quad->node($from)->safe_psql('postgres', q{
		SELECT value FROM pg_cluster_state
		WHERE category='pcm' AND key='resource_x_gate_phase'
	}), 'open',
		"L2F node$from Resource-X gate is OPEN_APPLIED after armed restart");
}

for my $node_id (0, 1)
{
	is($quad->node($node_id)->safe_psql('postgres',
		'SHOW cluster.pcm_x_retain_flush_error_target'),
		$dirty_retain_target,
		"L2F node$node_id active target GUC matches block-0 tag after armed restart");
	is($quad->node($node_id)->safe_psql('postgres',
		'SHOW cluster.injection_points'),
		$arm_points,
		"L2F node$node_id active injection_points GUC is armed after restart");
}
is($quad->node0->safe_psql('postgres', 'SHOW cluster.trace_tx_identity'),
	'on', 'L2F node0 unsampled BLOCK_TO_N_ARRIVAL trace is active after armed restart');

my $dirty_formation = state_int($quad->node0, 'pcm', 'resource_x_gate_formation');
my $dirty_lms_workers = $quad->node0->safe_psql('postgres',
	'SHOW cluster.lms_workers') + 0;
my $dirty_requester_lms_workers = $quad->node1->safe_psql('postgres',
	'SHOW cluster.lms_workers') + 0;
$quad->node0->safe_psql('postgres', 'SELECT pg_reload_conf()');
$quad->node1->safe_psql('postgres', 'SELECT pg_reload_conf()');
my ($dirty_reload_ready, $dirty_reload_log) = wait_for_lms_finish_flush_reload(
	$quad->node0, $dirty_flush_log_offset, $dirty_lms_workers, 'true',
	$arm_points, $dirty_retain_target, 15);
ok($dirty_reload_ready,
	'L2F every node0 DATA worker applied the finish-Flush injection arm')
	or diag("L2F DATA-worker reload log=[$dirty_reload_log]");
my ($dirty_requester_reload_ready, $dirty_requester_reload_log)
	= wait_for_lms_finish_flush_reload(
		$quad->node1, $dirty_requester_log_offset, $dirty_requester_lms_workers, 'true',
		$arm_points, $dirty_retain_target, 15);
ok($dirty_requester_reload_ready,
	'L2F every node1 DATA worker applied the transfer-boundary diagnostic arm')
	or diag("L2F requester DATA-worker reload log=[$dirty_requester_reload_log]");

# The source UPDATE leaves an uncheckpointed dirty X image on node0.  A
# different node must install that exact Resource-X image only after the
# holder-side FlushBuffer contract is satisfied.  h_pi_write_note_count
# increments only after FlushBuffer's smgrwrite returned, proving the
# holder-side physical flush completed before ownership commit.
my $dirty_flush_before = state_int($quad->node0, 'xnode_lever',
	'h_pi_write_note_count');
my ($dirty_seed_rc, $dirty_seed_out, $dirty_seed_err) = $quad->node0->psql(
	'postgres', q{UPDATE pcm_xq_dirty_retain SET v = 1 WHERE id = 1}, timeout => 30);
is($dirty_seed_rc, 0, 'L2F node0 created an uncheckpointed dirty X source')
	or diag("L2F dirty seed stdout=[$dirty_seed_out] stderr=[$dirty_seed_err]");
my $dirty_insert_log_offset = (-s $quad->node0->logfile) // 0;
my ($dirty_retain_rc, $dirty_retain_out, $dirty_retain_err) = $quad->node1->psql(
	'postgres', q{INSERT INTO pcm_xq_dirty_retain(id, v) VALUES (2, 1)}, timeout => 30);
is($dirty_retain_rc, 0,
	'L2F remote writer completed the dirty retain/flush lifecycle')
	or diag("L2F dirty retain stdout=[$dirty_retain_out] stderr=[$dirty_retain_err]");
my $dirty_flush_log = substr(slurp_file($quad->node0->logfile),
	$dirty_insert_log_offset);
# Assert unsampled type-17 ingress on holder node0 for the exact target block,
# exact GRD master sender, exact requester=1, and current Resource-X formation
# via gcs_source_trace_arrival() (BLOCK_TO_N_ARRIVAL; never rate-limited).
like($dirty_flush_log,
	qr/BLOCK_TO_N_ARRIVAL node=0 tag=\Q$dirty_retain_target\E sender=\Q$dirty_retain_master\E requester=1 attempt=\d+ formation=\Q$dirty_formation\E session=\d+ stage=ingress result=0\b/,
	'L2F source DATA worker applied the exact unsampled native type-17 ingress');
cmp_ok(state_int($quad->node0, 'xnode_lever', 'h_pi_write_note_count')
		- $dirty_flush_before, '>', 0,
	'L2F source FlushBuffer completed smgrwrite before ownership commit');
like($dirty_flush_log,
	qr/cluster injection point "cluster-pcm-x-retain-flush-error" armed with WARNING/,
	'L2F DATA worker reached the finish-exclusive FlushBuffer injection seam');
like($dirty_flush_log,
	qr/cluster PCM-X retained-image finish FlushBuffer succeeded:/,
	'L2F finish-exclusive FlushBuffer returned after the physical write');
is($quad->node1->safe_psql('postgres',
	q{SELECT string_agg(id::text || ':' || v::text, ',' ORDER BY id)
		FROM pcm_xq_dirty_retain}), '1:1,2:1',
	'L2F dirty retain preserved the exact page contents');

# Disarm local injection and trace GUCs via local postgresql.conf + same-DATA
# restart, verify active values via SHOW, and confirm every DATA worker reports
# the disarmed state after SIGHUP.
stop_cluster_clean();
my $disarm_points = 'cluster-pcm-x-retain-flush-error:none:0';
for my $node_id (0, 1)
{
	$quad->node($node_id)->append_conf('postgresql.conf',
		"cluster.injection_points = '$disarm_points'\n"
		. "cluster.pcm_x_retain_flush_error_target = ''\n");
}
$quad->node0->append_conf('postgresql.conf', "cluster.trace_tx_identity = off\n");
my $dirty_reset_log_offset = (-s $quad->node0->logfile) // 0;
my $dirty_requester_reset_log_offset = (-s $quad->node1->logfile) // 0;
$quad->restart_cluster;

for my $node_id (0, 1)
{
	is($quad->node($node_id)->safe_psql('postgres',
		'SHOW cluster.injection_points'),
		$disarm_points,
		"L2F node$node_id active injection_points GUC is disarmed after restart");
	is($quad->node($node_id)->safe_psql('postgres',
		'SHOW cluster.pcm_x_retain_flush_error_target'),
		'',
		"L2F node$node_id active target GUC is cleared after restart");
}
is($quad->node0->safe_psql('postgres', 'SHOW cluster.trace_tx_identity'),
	'off', 'L2F node0 unsampled BLOCK_TO_N_ARRIVAL trace is cleared after disarm restart');

$quad->node0->safe_psql('postgres', 'SELECT pg_reload_conf()');
$quad->node1->safe_psql('postgres', 'SELECT pg_reload_conf()');
my ($dirty_reset_ready, $dirty_reset_log) = wait_for_lms_finish_flush_reload(
	$quad->node0, $dirty_reset_log_offset, $dirty_lms_workers, 'false',
	$disarm_points, '', 15);
ok($dirty_reset_ready,
	'L2F every node0 DATA worker applied the finish-Flush injection disarm')
	or diag("L2F DATA-worker reset log=[$dirty_reset_log]");
my ($dirty_requester_reset_ready, $dirty_requester_reset_log)
	= wait_for_lms_finish_flush_reload(
		$quad->node1, $dirty_requester_reset_log_offset, $dirty_requester_lms_workers,
		'false', $disarm_points, '', 15);
ok($dirty_requester_reset_ready,
	'L2F every node1 DATA worker applied the transfer-boundary diagnostic disarm')
	or diag("L2F requester DATA-worker reset log=[$dirty_requester_reset_log]");

for my $i (0 .. 3)
{
	my $node_log = slurp_file($quad->node($i)->logfile);
	unlike($node_log, qr/\b(?:FATAL|PANIC):/,
		"L2F node$i log contains no FATAL or PANIC");
	unlike($node_log, qr/cluster PCM-X runtime fail-closed/,
		"L2F node$i Resource-X gate remained open across the flush lifecycle");
}

$normal_stop_attempted = 1;
$quad->stop_cluster;
$cluster_stopped = 1;
done_testing();
