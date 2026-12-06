#-------------------------------------------------------------------------
#
# test_bgwriter_stats_stop.pl
#	  Build and run the background writer shutdown cases.
#
# Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
# Portions Copyright (c) 1994, Regents of the University of California
# Portions Copyright (c) 2026, pgrac contributors
#
# Author: SqlRush <sqlrush@gmail.com>
#
# IDENTIFICATION
#	  src/test/cluster_unit/test_bgwriter_stats_stop.pl
#
# NOTES
#	  Run the native bgwriter pass and the checkpointer's final cut with
#	  cassert.
#
#-------------------------------------------------------------------------
use strict;
use warnings;
use File::Temp qw(tempdir);
use Test::More;

my ($src, $cc, @flags) = @ARGV;
my $tmp = tempdir(CLEANUP => 1);
sub source {
    my ($name) = @_;
    open my $fh, '<', "$src/src/backend/$name" or die "$name: $!";
    return do { local $/; <$fh> };
}
sub snippet {
    my ($name, $text) = @_;
    open my $fh, '>', "$tmp/$name.inc" or die $!;
    print {$fh} $text;
    close $fh or die $!;
}
my $bg = source('postmaster/bgwriter.c');
my ($parked) = $bg =~ /^(bool BgWriterStatsRetired;)$/m;
snippet('bg-state', $parked // '');
my ($pass) = $bg =~ m{(/\* Clear any already-pending wakeups \*/.*?)\s*if \(FirstCallSinceLastCheckpoint\(\)\)}s;
die "missing native bgwriter report" unless $pass && $pass =~ /pgstat_report_bgwriter\(\)/;
snippet('pass', $pass);
my ($wake) = $bg =~ m{(if \(cluster_wal_cut_consume_completion_v1\(\).*?SetLatch\(MyLatch\);)}s;
die "missing bgwriter pre-sleep recheck" unless $wake;
snippet('wake', $wake);
my $cp = source('postmaster/checkpointer.c');
die 'checkpointer no longer owns final stats' unless $cp =~ /before_shmem_exit\(pgstat_before_server_shutdown, 0\)/;
my ($closing) = $cp =~ m{if \(current_normal_stop\) \{\s*(if \(!wal_stopped_ok\).*?)\s*\} else if \(phase1_full_stop_prepare_result}s;
die "missing checkpoint completion" unless $closing && $closing =~ /protocol closed after shutdown/;
snippet('checkpoint', $closing);
my $wb = source('cluster/cluster_pi_writeback.c');
my @hooks = $wb =~ /^(?:bool|void|ClusterNormalStopPollResult)\ncluster_pi_writeback_(?:bgwriter_quiesced_v1|bgwriter_retire|bgwriter_retirement)\([^{}]*\)\n\{.*?^\}/msg;
snippet('writeback', join("\n", @hooks));
my ($wait) = $cp =~ /^(static bool\nWaitForRetainedBgWriter\([^{}]*\)\n\{.*?^\})/ms;
snippet('wait', $wait // '');
for my $pair (['report', 'utils/activity/pgstat_bgwriter.c', 'pgstat_report_bgwriter'],
              ['close', 'utils/activity/pgstat.c', 'pgstat_before_server_shutdown'],
              ['follower', 'utils/activity/pgstat.c', 'pgstat_prepare_for_server_shutdown_follower'],
              ['shutdown', 'postmaster/auxprocess.c', 'ShutdownAuxiliaryProcess']) {
    my ($out, $file, $fn) = @$pair;
    my $source = source($file);
    my ($body) = $source =~ /^((?:static )?void\n\Q$fn\E\([^{}]*\)\n\{.*?^\})/ms;
    die "missing $fn" unless $body;
    my $prefix = substr($source, 0, index($source, $body));
    my $line = 1 + ($prefix =~ tr/\n//);
    snippet($out, "#line $line \"$file\"\n$body");
}
my $exe = "$tmp/stop";
system($cc, @flags, '-DUSE_ASSERT_CHECKING', "-I$tmp",
       "$src/src/test/cluster_unit/test_bgwriter_stats_stop.c",
       "$src/src/backend/utils/error/assert.c", '-o', $exe) == 0 or BAIL_OUT("host build failed");
for my $case (qw(close_first drain_first early_stop park_first nested_wake ordinary lost_owner exit_after_close exit_unparked exit_early exit_nonshared)) {
    my $rc = system { $exe } $exe, $case;
    is($rc, 0, $case) or diag("signal=" . ($rc & 127) . ", exit=" . ($rc >> 8));
}
done_testing();
