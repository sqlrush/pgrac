#!/usr/bin/perl
# Run each TAP program as a separate process against this build.
use strict;
use warnings;
use TAP::Parser;

@ARGV or die "no M2 regression programs specified\n";
my $failed = 0;
my $total = 0;
for my $program (@ARGV)
{
	my @command = $program =~ /\.pl\z/ ? ($^X, $program) : ($program);
	my $tap = TAP::Parser->new({ exec => \@command });
	my $bailed_out = 0;
	while (my $result = $tap->next)
	{
		$bailed_out = 1 if $result->is_bailout;
		print $result->raw, "\n"
		  if $ENV{HARNESS_VERBOSE} || $result->is_bailout
		  || ($result->is_test && !$result->is_actual_ok);
	}
	my $ran = $tap->tests_run;
	$total += $ran;
	# A plan of 1..0 or a TAP directive cannot satisfy a required suite.
	if ($bailed_out || !$ran || $tap->has_problems || $tap->skipped || $tap->todo)
	{
		warn "$program failed (ran $ran, skipped ", scalar($tap->skipped),
		  ", TODO ", scalar($tap->todo), ", wait status ", $tap->wait, ")\n";
		warn "$_\n" for $tap->parse_errors;
		$failed++;
	}
	else
	{
		print "$program: $ran passed\n";
	}
}
printf "M2 regression: %d programs, %d tests, %d failed programs\n",
  scalar(@ARGV), $total, $failed;
exit($failed ? 1 : 0);
