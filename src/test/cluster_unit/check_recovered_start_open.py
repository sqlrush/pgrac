"""Exercise recovered SQL admission against the observations of the same Startup."""
import os
import subprocess

cases = {
    "./test_cluster_cold_tx_start": ("accepted", "release-error", "writer-drift",
                                    "debt-started", "released", "released-tt", "changed-tt"),
    "./test_cluster_start_real_debt_readback": ("managed-replaced-at-release",
                                               "managed-replaced-before-observation", "managed-borrow"),
}
for binary, phases in cases.items():
    for phase in phases:
        env = dict(os.environ, PGRAC_TEST_STARTUP_SERVICE=phase)
        producer = subprocess.run([binary], env=env, stdout=subprocess.PIPE, check=True)
        subprocess.run(["./test_cluster_r4_activation_fsm"], env=env, input=producer.stdout, check=True)
        print(f"ok - recovered Startup through SQL admission ({phase})", flush=True)
