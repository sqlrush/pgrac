#!/usr/bin/env perl
use strict;
use warnings;
use FindBin;
use lib "$FindBin::RealBin/../lib/pi_recovery", "$FindBin::RealBin/../../perl",
    "$FindBin::RealBin/../pre2";
use Scenario ();
use PIRecovery qw(run_cuts);

# A and B have old images and C commits the latest value. Issue CHECKPOINT
# asynchronously, hold each notification boundary, and restart its master.
# After retry, require one release per original holder, one directory clear,
# retained WAL for outstanding duties, value 15 and four committed ledger rows.
# Without target-specific barriers and exit receipts, preflight must fail.
run_cuts('retire',
    ['synced_unsent'], ['part_delivered'], ['release_lost_ack'],
    ['before_clear'], ['after_clear']);
