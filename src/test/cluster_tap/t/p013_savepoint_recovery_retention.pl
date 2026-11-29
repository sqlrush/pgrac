#!/usr/bin/env perl
# Copyright (c) 2026, pgrac contributors
# Author: SqlRush <sqlrush@gmail.com>
# Cold recovery at acknowledged SQL boundaries, with old readers before crash.
# Internal mark/cursor cuts and exact source-segment reuse need separate tests.
use strict;
use warnings;
use FindBin;
use lib "$FindBin::RealBin/../../perl";
use IPC::Run qw(run);
use JSON::PP;
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::ClusterPRE2;
use PostgreSQL::Test::Utils;
use Test::More;
use Time::HiRes qw(clock_gettime CLOCK_MONOTONIC sleep);

my $json = JSON::PP->new->canonical;
my $base = '0:base,1:base,2:base,3:base';
my $winners = $base . ',100:parent,102:parent,400:after,402:after,602:handler';
my $rows_sql = q{SELECT coalesce(string_agg(id::text || ':' || v, ',' ORDER BY id),'')
	FROM p013_recovery_data};
my $churn_sql = q{SELECT string_agg(id::text || ':' || v, ',' ORDER BY id)
	FROM p013_recovery_churn};
my $original_churn = '0:0,1:0,2:0,3:0';
my $committed_churn = '0:12,1:12,2:12,3:12';
my $recovered_rows = $winners . ',903:after-checkpoint';

sub session
{
	my ($node) = @_;
	my $s = $node->background_psql('postgres', timeout => 60);
	$s->set_query_timer_restart;
	return $s;
}

sub write_churn_batch
{
	my ($node, $id) = @_;
	for (1 .. 11)
	{
		$node->safe_psql('postgres',
			"UPDATE p013_recovery_churn SET v=v+1 WHERE id=$id", timeout => 30);
	}

	# The twelfth commit retains a child version of the same row. Verify that
	# rolling back its nested update restores both the value and its writer.
	my $s = session($node);
	my $version = q{v, xmin, xmin::text::numeric <>
		mod(pg_current_xact_id_if_assigned()::text::numeric, 4294967296)};
	my $trace = $s->query_safe(qq{
		BEGIN;
		SAVEPOINT keep_version;
		UPDATE p013_recovery_churn SET v=v+1 WHERE id=$id RETURNING $version;
		SAVEPOINT discard_version;
		UPDATE p013_recovery_churn SET v=v+1000 WHERE id=$id RETURNING $version;
		ROLLBACK TO discard_version;
		SELECT $version FROM p013_recovery_churn WHERE id=$id;
		RELEASE keep_version;
		COMMIT;
	});
	$s->quit;
	my @rows = split /\n/, $trace;
	is(scalar @rows, 3, "node$id observes both updates and the restored row")
		or die "incomplete churn trace: $trace";
	my ($kept) = $rows[0] =~ /^12\|(\d+)\|t$/;
	my ($discarded) = $rows[1] =~ /^1012\|(\d+)\|t$/;
	ok(defined($kept) && defined($discarded) && $kept ne $discarded,
		"node$id installed two distinct child writers") or die "wrong churn writers: $trace";
	is($rows[2], $rows[0], "node$id restores the outer child's value and writer before commit")
		or die "wrong restored churn version: $trace";
	return $kept;
}

sub check_churn_writers
{
	my ($node, $writers, $stage) = @_;
	my $expected = join(',', map { "$_:$writers->[$_]" } 0 .. 3);
	my $actual = $node->safe_psql('postgres', q{
		SELECT string_agg(id::text || ':' || xmin::text, ',' ORDER BY id)
		FROM p013_recovery_churn
	}, timeout => 30);
	is($actual, $expected, $node->name . " retains all four released child writers $stage")
		or die "churn writer mismatch $stage";
}

sub all_rows
{
	my ($cluster, $expected, $label) = @_;
	for my $node ($cluster->nodes)
	{
		is($node->safe_psql('postgres', $rows_sql, timeout => 30), $expected,
			$node->name . " $label") or die "$label row mismatch";
	}
}

sub process_table
{
	my $out = '';
	run(['ps', '-axo', 'pid=,ppid=,stat=,lstart=,comm='], '>', \$out)
		or die 'cannot inventory crash-owned processes';
	my %table;
	for my $line (split /\n/, $out)
	{
		next unless $line =~ /^\s*(\d+)\s+(\d+)\s+(\S+)\s+(.+)$/;
		my ($pid, $parent, $state, $start_and_command) = ($1, $2, $3, $4);
		my @start = split /\s+/, $start_and_command;
		die 'incomplete process birth timestamp' unless @start >= 6;
		$table{$pid} = {parent => $parent, state => $state,
			birth => join(' ', @start[0 .. 4])};
	}
	return \%table;
}

# Same owned-process crash shape as 462; never signal arbitrary server PIDs.
sub crash_all
{
	my ($cluster) = @_;
	my $table = process_table();
	my (%owned, @roots);
	for my $node ($cluster->nodes)
	{
		$node->_update_pid(-1);
		my $pid = $node->{_pid};
		die 'crash requires all four live postmasters'
			unless defined($pid) && exists($table->{$pid}) && $table->{$pid}{state} !~ /^Z/;
		push @roots, $pid;
		$owned{$pid} = $table->{$pid}{birth};
	}
	while (1)
	{
		my @children = grep { !exists($owned{$_}) && exists($owned{$table->{$_}{parent}}) }
			keys %$table;
		last unless @children;
		$owned{$_} = $table->{$_}{birth} for @children;
	}
	diag('P013_CRASH_OWNED ' . $json->encode(\%owned));
	my $current = process_table();
	for my $pid (@roots)
	{
		die "postmaster $pid changed before crash"
			unless exists($current->{$pid}) && $current->{$pid}{birth} eq $owned{$pid};
	}
	for my $pid (@roots)
	{
		kill(9, $pid) == 1 or die "SIGKILL postmaster $pid failed: $!";
	}
	$current = process_table();
	for my $pid (keys %owned)
	{
		next unless exists($current->{$pid}) && $current->{$pid}{birth} eq $owned{$pid};
		kill(9, $pid) unless $current->{$pid}{state} =~ /^Z/;
	}
	my $deadline = clock_gettime(CLOCK_MONOTONIC) + 30;
	while (1)
	{
		$current = process_table();
		my @live = grep { exists($current->{$_}) && $current->{$_}{birth} eq $owned{$_}
			&& $current->{$_}{state} !~ /^Z/ } keys %owned;
		last unless @live;
		die 'crash-owned processes survived: ' . join(',', @live)
			if clock_gettime(CLOCK_MONOTONIC) >= $deadline;
		sleep(0.05);
	}
	$_->_update_pid(-1) for $cluster->nodes;
	# Only bookkeeping after observed exit; this grants no clean-stop receipt.
	$cluster->{running} = 0;
	$cluster->{normal_stop_proven} = 0;
}

sub undo_observation
{
	my ($node, $stage) = @_;
	my $state = $node->safe_psql('postgres', q{
		SELECT key || '=' || value FROM cluster_dump_state()
		WHERE category='undo' AND key IN ('retention_horizon_scn',
			'tt_slot_retain_skip_count','retention_recycle_count',
			'tt_retention_rollover_count','segment_retain_skip_count') ORDER BY key
	}, timeout => 30);
	# Global counters are diagnostic, not a specific source-UBA release proof.
	diag($json->encode({node => $node->name, stage => $stage, undo => $state}));
}

my ($cluster, @readers, @parents);
my $completed = eval {
	$cluster = PostgreSQL::Test::ClusterPRE2->new_cluster('p013_recovery_retention',
		nodes => 4, blackbox => 1, extra_conf => [
			'autovacuum = off', 'restart_after_crash = off', 'fsync = on', 'synchronous_commit = on',
			'log_error_verbosity = verbose', 'shared_buffers = 16MB',
			'cluster.merged_recovery = on', 'cluster.undo_retention_horizon_enabled = on',
			'cluster.cf_enqueue_timeout_ms = 30000',
		]);
	$cluster->start_cluster;
	pass('four members reach native OPEN with actual ROOT and writer identities');
	my @nodes = $cluster->nodes;
	$nodes[0]->safe_psql('postgres', q{
		CREATE TABLE p013_recovery_data(id int PRIMARY KEY,v text NOT NULL);
		INSERT INTO p013_recovery_data SELECT g,'base' FROM generate_series(0,3) g;
		CREATE TABLE p013_recovery_churn(id int PRIMARY KEY,v int NOT NULL);
		INSERT INTO p013_recovery_churn SELECT g,0 FROM generate_series(0,3) g;
	}, timeout => 30);
	all_rows($cluster, $base, 'sees the committed seed before any child');
	for my $i (0 .. 3)
	{
		my $s = session($nodes[$i]);
		push @readers, $s;
		$s->query_safe('BEGIN ISOLATION LEVEL REPEATABLE READ');
		is($s->query_safe($rows_sql), $base, "node$i pins the original snapshot")
			or die 'old snapshot not materialized';
		is($s->query_safe($churn_sql), $original_churn, "node$i sees all four rows before churn")
			or die 'initial churn versions missing';
		is($s->query_safe(q{SELECT current_setting('fsync'), current_setting('synchronous_commit')}),
			'on|on', "node$i uses durable acknowledgements for the crash run")
			or die 'crash durability settings changed';
		is($nodes[$i]->safe_psql('postgres', 'SHOW cluster.undo_retention_horizon_enabled'),
			'on', "node$i keeps the real retention gate enabled") or die 'retention disabled';
		undo_observation($nodes[$i], 'before_writes');
	}

	my (@top_xids, @kept_xmins);
	for my $i (0 .. 3)
	{
		my $s = session($nodes[$i]);
		push @parents, $s;
		my ($parent, $child, $nested, $after) = (100 + $i, 200 + $i, 300 + $i, 400 + $i);
		$s->query_safe(qq{
			BEGIN ISOLATION LEVEL READ COMMITTED; INSERT INTO p013_recovery_data VALUES ($parent,'parent');
			SAVEPOINT mutate;
			UPDATE p013_recovery_data SET v='discard' WHERE id=$i;
			DELETE FROM p013_recovery_data WHERE id=$parent;
			INSERT INTO p013_recovery_data VALUES ($child,'discard');
		});
		my $identity = $s->query_safe(qq{
			SELECT pg_current_xact_id_if_assigned()::text || '|' || xmin::text || '|' ||
			(xmin::text::numeric <> pg_current_xact_id_if_assigned()::text::numeric % 4294967296)::text
			FROM p013_recovery_data WHERE id=$child
		});
		like($identity, qr/^\d+\|\d+\|true$/, "node$i really installed a distinct child")
			or die 'child identity witness missing';
		($top_xids[$i]) = split /\|/, $identity;
		diag("node$i top|child|distinct=$identity");
		$s->query_safe(qq{
			SAVEPOINT nested; INSERT INTO p013_recovery_data VALUES ($nested,'discard');
			RELEASE nested; ROLLBACK TO mutate; ROLLBACK TO mutate;
		});
		is($s->query_safe("SELECT v FROM p013_recovery_data WHERE id=$parent"),
			'parent', "node$i rollback restores the parent's deleted row") or die 'parent row lost';
		is($s->query_safe("SELECT v FROM p013_recovery_data WHERE id=$i"),
			'base', "node$i rollback restores the updated base row") or die 'base row lost';
		is($s->query_safe("SELECT count(*) FROM p013_recovery_data WHERE id IN ($child,$nested)"),
			'0', "node$i rollback removes child and RELEASEd grandchild") or die 'child leaked';
		$s->query_safe("INSERT INTO p013_recovery_data VALUES ($after,'after'); RELEASE mutate;");
		if ($i == 2)
		{
			$s->query_safe(q{
				DO $$ DECLARE progress int := 0; message text; BEGIN
					UPDATE p013_recovery_data SET v='exception' WHERE id=2;
					INSERT INTO p013_recovery_data VALUES (702,'exception');
					progress := 1; RAISE EXCEPTION 'p013 recovery child';
				EXCEPTION WHEN raise_exception THEN
					GET STACKED DIAGNOSTICS message=MESSAGE_TEXT;
					IF progress <> 1 OR message <> 'p013 recovery child' THEN
						RAISE EXCEPTION 'p013 unexpected earlier error';
					END IF;
					INSERT INTO p013_recovery_data VALUES (602,'handler');
				END $$;
			});
		}
		if ($i % 2 == 0)
		{
			$s->query_safe('COMMIT');
			$s->quit;
			$parents[$i] = undef;
			pass("node$i acknowledges surviving parent COMMIT after child rollback");
		}
	}
	# One loser has a newly installed child; the other has completed rollback
	# but still owns an uncommitted parent. Neither may become an independent top.
	$parents[1]->query_safe(q{
		SAVEPOINT live_child;
		UPDATE p013_recovery_data SET v='live-child' WHERE id=1;
		INSERT INTO p013_recovery_data VALUES (501,'live-child');
	});
	my $live = $parents[1]->query_safe(q{
		SELECT pg_current_xact_id_if_assigned()::text || '|' || xmin::text || '|' ||
		(xmin::text::numeric <> pg_current_xact_id_if_assigned()::text::numeric % 4294967296)::text
		FROM p013_recovery_data WHERE id=501
	});
	like($live, qr/^\Q$top_xids[1]\E\|\d+\|true$/,
		'node1 holds a real live child of the original loser before crash') or die 'live child missing';
	diag("node1 live top|child|distinct=$live");
	all_rows($cluster, $winners, 'sees acknowledged winners and no active loser');

	# Bounded functional history churn, not a performance measurement. Each
	# update is a separate top transaction; no configured retention bypass.
	for my $i (0 .. 3)
	{
		$kept_xmins[$i] = write_churn_batch($nodes[$i], $i);
		my $current = join(',', map { $_ . ':' . ($_ <= $i ? 12 : 0) } 0 .. 3);
		is($nodes[$i]->safe_psql('postgres', $churn_sql, timeout => 30), $current,
			"node$i sees the committed versions after its twelve transactions") or die 'churn incomplete';
		undo_observation($nodes[$i], 'readers_still_held');
		for my $j (0 .. 3)
		{
			is($readers[$j]->query_safe($rows_sql), $base,
				"node$j old snapshot survives node$i history churn") or die 'protected history lost';
			is($readers[$j]->query_safe($churn_sql), $original_churn,
				"node$j old snapshot still sees pre-update rows after node$i commits")
				or die 'old snapshot lost a churn version';
		}
	}
	# A live child from node1 overwrites a released node2 version before checkpoint.
	my (undef, $live_xmin) = split /\|/, $live;
	isnt($live_xmin, $kept_xmins[2], 'the live child differs from the released node2 writer')
		or die 'pre-checkpoint writers are indistinguishable';
	is($parents[1]->query_safe('SELECT v,xmin FROM p013_recovery_churn WHERE id=2'),
		"12|$kept_xmins[2]", 'node1 sees the acknowledged node2 child before updating it')
		or die 'wrong pre-checkpoint predecessor';
	is($parents[1]->query_safe(
		'UPDATE p013_recovery_churn SET v=v+1000 WHERE id=2 RETURNING v,xmin'),
		"1012|$live_xmin", 'the same unfinished child installed the pre-checkpoint update')
		or die 'pre-checkpoint loser update missing';
	$_->safe_psql('postgres', 'CHECKPOINT', timeout => 60) for @nodes;
	for my $i (0 .. 3)
	{
		is($readers[$i]->query_safe($rows_sql), $base,
			"node$i old snapshot still reads protected versions after checkpoint")
			or die 'checkpoint lost protected history';
		is($readers[$i]->query_safe($churn_sql), $original_churn,
			"node$i old snapshot reads all four overwritten rows after checkpoint")
			or die 'checkpoint lost a churn version';
	}
	for my $i (1, 3)
	{
		my $id = 100 + $i;
		is($parents[$i]->query_safe(qq{
			SELECT pg_current_xact_id_if_assigned()::text || '|' || v
			FROM p013_recovery_data WHERE id=$id
		}), "$top_xids[$i]|parent", "node$i original loser and parent row survive checkpoint")
			or die 'loser not held at crash';
	}
	is($parents[1]->query_safe('SELECT v FROM p013_recovery_data WHERE id=501'),
		'live-child', 'node1 live child remains installed after checkpoint') or die 'live child not held';
	is($parents[1]->query_safe('SELECT v,xmin FROM p013_recovery_churn WHERE id=2'),
		"1012|$live_xmin", 'the child still owns its overwritten row after checkpoint')
		or die 'checkpoint lost the open child update';

	# This loser writes the same value after checkpoint. Values alone cannot
	# distinguish its tuple from the released node0 version during recovery.
	is($parents[3]->query_safe('SELECT v,xmin FROM p013_recovery_churn WHERE id=0'),
		"12|$kept_xmins[0]", 'node3 sees the acknowledged node0 child after checkpoint')
		or die 'wrong post-checkpoint predecessor';
	my $before = $parents[3]->query_safe('SELECT pg_current_wal_insert_lsn()');
	is($parents[3]->query_safe(qq{
		UPDATE p013_recovery_churn SET v=v WHERE id=0
		RETURNING v, pg_current_xact_id_if_assigned(),
			xmin::text::numeric = mod(pg_current_xact_id_if_assigned()::text::numeric, 4294967296)
			AND xmin::text <> '$kept_xmins[0]'
	}), "12|$top_xids[3]|t", 'the original unfinished top owns the same-value update')
		or die 'post-checkpoint loser update missing';
	my $after = $parents[3]->query_safe('SELECT pg_current_wal_insert_lsn()');
	for my $cut ($before, $after)
	{
		die "invalid origin WAL position $cut" unless $cut =~ m{\A[0-9A-F]+/[0-9A-F]+\z};
	}

	# A separate acknowledged commit on the same origin flushes the loser's
	# WAL as well. The observed positions bound the update, not a single record.
	$nodes[3]->safe_psql('postgres', q{
		INSERT INTO p013_recovery_data VALUES (903,'after-checkpoint')
	}, timeout => 30);
	is($nodes[3]->safe_psql('postgres', qq{
		SELECT '$before'::pg_lsn < '$after'::pg_lsn AND pg_current_wal_flush_lsn() >= '$after'::pg_lsn
	}, timeout => 30), 't', "node3 flushed through its unfinished update ($before to $after)")
		or die 'post-checkpoint loser WAL was not covered by the surviving commit';
	check_churn_writers($_, \@kept_xmins, 'with both losers still open') for @nodes;
	my $data_identity = $cluster->_data_identity;
	my @writers = map { +{%$_} } @{$cluster->{writers}};
	my $generation = $cluster->{selected_root}{generation};
	my @offsets = map { -s $_->logfile } @nodes;
	for my $i (0 .. 3)
	{
		my $lsn = $nodes[$i]->safe_psql('postgres',
			'SELECT pg_current_wal_insert_lsn(),pg_current_wal_flush_lsn()', timeout => 30);
		diag('P013_PRECRASH ' . $json->encode({node => $i, writer => $writers[$i],
			released_churn_xmin => $kept_xmins[$i], data_identity => $data_identity,
			root_generation => $generation, sql_wal_lsn => $lsn}));
	}
	crash_all($cluster);
	pass('all four captured postmasters and their owned descendants have exited');
	# Dead-client pipe errors are expected, never a recovery verdict.
	for my $s (@parents, @readers) { eval { $s->quit; } if defined($s); }
	@parents = @readers = ();
	is($cluster->_data_identity, $data_identity, 'cold recovery uses the original DATA and WAL objects')
		or die 'DATA was replaced';
	$cluster->start_cluster;
	cmp_ok($cluster->{selected_root}{generation}, '>', $generation, 'cold recovery advances ROOT')
		or die 'ROOT did not advance';
	for my $i (0 .. 3)
	{
		my $new = $cluster->{writers}[$i];
		isnt($new->{boot}, $writers[$i]{boot}, "node$i has a new writer boot");
		cmp_ok($new->{wal_generation}, '>', $writers[$i]{wal_generation},
			"node$i advances its WAL generation");
		for my $field ('thread', 'incarnation', 'wal_generation', 'boot')
		{
			is($new->{predecessor}{$field}, $writers[$i]{$field},
				"node$i recovery consumes the exact original $field");
		}
		unlike(slurp_file($nodes[$i]->logfile, $offsets[$i]), qr/PANIC:|TRAP:/,
			"node$i has no PANIC or assertion through cold recovery");
	}
	all_rows($cluster, $recovered_rows, 'cold recovery keeps winners, discards loser tops and never revives rolled-back children');
	for my $node (@nodes)
	{
		is($node->safe_psql('postgres', $churn_sql, timeout => 30), $committed_churn,
			$node->name . ' cold recovery retains every acknowledged churn write')
			or die 'cold recovery lost a churn version';
		check_churn_writers($node, \@kept_xmins, 'after cold recovery');
		$node->safe_psql('postgres', 'CHECKPOINT', timeout => 60);
	}
	$cluster->stop_cluster;
	$cluster->restart_cluster;
	is($cluster->_data_identity, $data_identity, 'normal restart still uses the same recovered disks');
	all_rows($cluster, $recovered_rows, 'checkpoint and normal restart preserve recovered operation dispositions');
	for my $node (@nodes)
	{
		is($node->safe_psql('postgres', $churn_sql, timeout => 30), $committed_churn,
			$node->name . ' normal restart retains the released child versions')
			or die 'normal restart lost a churn version';
		check_churn_writers($node, \@kept_xmins, 'after normal restart');
	}
	$cluster->stop_cluster;
	for my $i (0 .. 3)
	{
		unlike(slurp_file($nodes[$i]->logfile, $offsets[$i]), qr/PANIC:|TRAP:/,
			"node$i has no PANIC or assertion through recovered normal stop and restart");
	}
	pass('recovered cohort finishes through proven native shared_stop');
	1;
};
if (!$completed)
{
	my $error = $@ || 'recovery fixture did not complete';
	# The standard node END cleanup stops only owned nodes and keeps failed
	# DATA. Never start a fresh cohort or report an earlier refusal as success.
	fail('real savepoint crash/retention path completes');
	diag($error);
	diag('Preserve tmp_check and PRE2 DATA/shared/WAL before another make check');
}
done_testing();
