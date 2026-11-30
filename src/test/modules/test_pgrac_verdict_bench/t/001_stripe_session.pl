# Exercise the optional latch and the production lazy latch in the same
# backend across calls.  The second configuration uses real voting files.
use strict;
use warnings;
use Cwd qw(abs_path);
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::ClusterVotingDisk qw(format_voting_file);
use PostgreSQL::Test::Utils;
use Test::More;

my $node = PostgreSQL::Test::Cluster->new('vb_stripe');
$node->init;
$node->append_conf('postgresql.conf', q{
cluster.enabled = on
cluster.node_id = 0
cluster.allow_single_node = on
cluster.interconnect_tier = stub
autovacuum = off
});
$node->start;
$node->safe_psql('postgres', 'CREATE EXTENSION test_pgrac_verdict_bench');

# Bin zero counts xids that the CLOG leg did not sample. With a committed
# local xid on a retained CLOG page this directly exercises xid_is_mine.
sub skipped
{
	my ($session, $xid, $temporary) = @_;
	return scalar $session->query(
		"SELECT test_pgrac_vb_run('clog_leg', '{$xid}', 1, $temporary)::json->'results'->>0");
}

sub cancel_in_scan
{
	my ($session, $xid, $temporary) = @_;
	my $pid = $session->query('SELECT pg_backend_pid()');
	my $counter = q{SELECT value::bigint FROM pg_cluster_state
		WHERE category='undo' AND key='tt_durable_by_xid_scan_count'};
	my $before = $node->safe_psql('postgres', $counter);
	$session->query_until(qr/starting scan/, "\\echo starting scan\n"
		. "SELECT test_pgrac_vb_run('scan', '{$xid}', 5000000, $temporary);\n");
	$node->poll_query_until('postgres', "SELECT ($counter) > $before")
	  or die 'benchmark did not reach the durable scan';
	is($node->safe_psql('postgres', "SELECT pg_cancel_backend($pid)"), 't',
		"cancel running scan (temporary=$temporary)");
	is(scalar $session->query(q{\echo :SQLSTATE}), '57014',
		"scan raised query_canceled (temporary=$temporary)");
}

my $session = $node->background_psql('postgres', on_error_stop => 0);
my $old;
for (1 .. 16)
{
	$old = $session->query_safe('SELECT pg_current_xact_id()');
	last if $old % 16 == 0;
}
is($old % 16, 0, 'committed node-zero-class xid before activation');
is(skipped($session, $old, 'false'), '1', 'unstriped session has no local slot');
is(skipped($session, $old, 'true'), '0', 'temporary latch identifies local xid');
is(skipped($session, $old, 'false'), '1', 'temporary latch removed after success');
cancel_in_scan($session, $old, 'true');
is(skipped($session, $old, 'false'), '1', 'temporary latch removed after ERROR');
$session->quit;
$node->stop;

my $votedir = abs_path($node->basedir);
my @disks = map { "$votedir/vote$_" } 0 .. 2;
format_voting_file($disks[$_], $_) for 0 .. $#disks;
$node->append_conf('postgresql.conf', "cluster.voting_disks = '" . join(',', @disks) . "'\n"
	. "cluster.online_join = on\ncluster.xid_striping = on\ncluster.xid_herding_slack = 65536\n");
$node->start;
$node->poll_query_until('postgres', "SELECT pg_current_xact_id()::text::bigint >= value::bigint
	AND value::bigint > $old FROM pg_cluster_state
	WHERE category='xid_stripe' AND key='xid_stripe_activated_floor'")
  or die 'striped allocator did not open above the old xid';
$session = $node->background_psql('postgres', on_error_stop => 0);
my $own = $session->query_safe('SELECT pg_current_xact_id()');
is($own % 16, 0, 'allocated real striped xid on node zero');
my $foreign = $own + 1;
sub check_identity
{
	my ($label) = @_;
	is_deeply([map { skipped($session, $_, 'false') } ($old, $own, $foreign)],
		[qw(1 0 1)], $label);
}

check_identity('real floor and slot survive a successful unlatched call');
cancel_in_scan($session, $own, 'false');
check_identity('real floor and slot survive ERROR');
my $attempt = "SELECT test_pgrac_vb_run('scan', '{$old,$own}', 1, true)";
is(scalar $session->query("$attempt;\n\\echo :SQLSTATE"), '55000',
	'temporary latch refused even with a below-floor xid first');
check_identity('same session retains original floor and slot after refusal');
$session->quit;
$node->stop;
done_testing();
