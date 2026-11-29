"""Exercise recovered SQL admission against the observations of the same Startup."""
import os
import subprocess

for phase in ("accepted", "release-error", "writer-drift", "debt-started", "released", "released-tt", "changed-tt"):
    env = dict(os.environ, PGRAC_TEST_STARTUP_SERVICE=phase)
    producer = subprocess.run(["./test_cluster_cold_tx_start"], env=env,
                              stdout=subprocess.PIPE, check=True)
    subprocess.run(["./test_cluster_r4_activation_fsm"], env=env,
                   input=producer.stdout, check=True)
    print(f"ok - recovered Startup through SQL admission ({phase})", flush=True)
