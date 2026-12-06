#!/usr/bin/env perl
#-------------------------------------------------------------------------
#
# 482_pi_superseded_holder_recovery.pl
#	  Test recovery of a superseded past image on the holder.
#
# Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
# Portions Copyright (c) 1994, Regents of the University of California
# Portions Copyright (c) 2026, pgrac contributors
#
# Author: SqlRush <sqlrush@gmail.com>
#
# IDENTIFICATION
#	  src/test/cluster_tap/t/482_pi_superseded_holder_recovery.pl
#
# NOTES
#	  The restarted holder must retain WAL for outstanding images.
#
#-------------------------------------------------------------------------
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
