#!/usr/bin/env perl
#-------------------------------------------------------------------------
#
# test_cluster_first_fill_hot_block_order.pl
#	  Verify the completion order for first-fill requests.
#
# Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
# Portions Copyright (c) 1994, Regents of the University of California
# Portions Copyright (c) 2026, pgrac contributors
#
# Author: SqlRush <sqlrush@gmail.com>
#
# IDENTIFICATION
#	  src/test/cluster_unit/test_cluster_first_fill_hot_block_order.pl
#
# NOTES
#	  Execute the real native TAP completion predicate without starting a
#	  cluster.
#
#-------------------------------------------------------------------------
use strict;
use warnings;
use FindBin;
use Test::More tests => 10;

my $source = "$FindBin::RealBin/../cluster_tap/t/481_first_fill_hot_block_contention.pl";
open(my $input, '<', $source) or die "open $source: $!";
my @lines = <$input>;
close($input) or die "close $source: $!";
my @starts = grep { $lines[$_] =~ /^sub writer_follows_shared_releases$/ } 0 .. $#lines;
die 'expected exactly one real completion predicate' unless @starts == 1;
my ($body, $complete) = ('', 0);
for my $line (@lines[$starts[0] .. $#lines])
{
	$body .= $line;
	if ($line =~ /^}$/)
	{
		$complete = 1;
		last;
	}
}
die 'incomplete real completion predicate' unless $complete;
eval $body;
die "real predicate failed to compile: $@" if $@;

my @releases = 200 .. 207;
ok(!writer_follows_shared_releases("20|60|150\nHOT_WRITE_DONE_MONO_US:999\nWRITE_DONE", \@releases, 208),
	'a late post-commit sample cannot hide an early update');
ok(writer_follows_shared_releases("20|60|208\nWRITE_DONE", \@releases, 208),
	'the earliest updated row follows all eight releases');
ok(!writer_follows_shared_releases("20|60\nHOT_WRITE_DONE_MONO_US:208", \@releases, 208),
	'a separate completion query cannot certify the update');
ok(!writer_follows_shared_releases("20|60|208\n20|60|209", \@releases, 208),
	'duplicate update results cannot replace the original');
ok(!writer_follows_shared_releases("20|60|208", [200 .. 206], 208),
	'a missing reader release cannot be certified');
ok(!writer_follows_shared_releases("20|60|208", [200 .. 206, 209], 208),
	'one still-held reader rejects the update after seven releases');
ok(!writer_follows_shared_releases("19|57|208", \@releases, 208),
	'an incomplete update cannot certify the target block');
ok(!writer_follows_shared_releases("20|60|208", \@releases, 206),
    'an early X installation is rejected even when RETURNING is delayed');
ok(writer_follows_shared_releases("20|60|208", \@releases, 207),
    'the writer may install X at the final held-SHARE sample on the same clock tick');
ok(!writer_follows_shared_releases("20|60|208", \@releases, undef),
    'RETURNING cannot substitute for a missing installation timestamp');
