#!/usr/bin/env perl
use strict;
use warnings;
use FindBin;
use lib "$FindBin::RealBin/../lib/pi_recovery", "$FindBin::RealBin/../../perl",
    "$FindBin::RealBin/../pre2";
use Scenario ();
use PIRecovery qw(run_cuts run_committed_restart);

# Commit on A, B and A on the same heap block, then request it on C.
# The SQL-only control commits C as well (value 15, four ledger entries).
# At each exact cut C has not committed: A must restart with value 7 and
# three entries, and every source needed by the superseded PI must retain WAL.
# Without the pending/published barriers the cut cases fail at preflight.
run_committed_restart('holder');
run_cuts('holder',
    ['pending'], ['published'], ['published', 'missing_middle_wal']);
