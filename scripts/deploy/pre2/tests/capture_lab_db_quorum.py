"""Run as the installed pgrac account on one database guest; stdout is db-quorumN.json."""

import json
import os
import pwd
import subprocess
import sys


def collect():
    account = pwd.getpwnam("pgrac")
    uid, gid = account.pw_uid, account.pw_gid
    if (uid == 0 or gid == 0 or (os.getuid(), os.geteuid()) != (uid, uid)
            or (os.getgid(), os.getegid()) != (gid, gid)):
        raise ValueError("run the capture as the pgrac database account and its primary group")
    if not set(os.getgroups()).issubset(os.getgrouplist("pgrac", gid)):
        raise ValueError("database quorum capture inherited a group outside the pgrac account")

    def read(*argv):
        return subprocess.run(list(argv), check=True, text=True, stdout=subprocess.PIPE,
                              env={"LC_ALL": "C", "PATH": "/usr/sbin:/usr/bin:/sbin:/bin"}).stdout

    return {"uid": uid, "gid": gid,
            "quorum": read("/usr/sbin/corosync-quorumtool", "-s"),
            "cluster": read("/usr/sbin/corosync-cmapctl", "totem.cluster_name"),
            "local": read("/usr/sbin/corosync-cmapctl", "runtime.votequorum.this_node_id")}


if __name__ == "__main__":
    try:
        print(json.dumps(collect()))
    except (KeyError, OSError, ValueError, subprocess.CalledProcessError) as error:
        sys.exit(f"database quorum capture failed: {error}")
