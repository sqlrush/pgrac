"""One read-only Mac power sample for the authenticated storage worker."""

from contextlib import ExitStack, contextmanager
import json
import os
import re
import select
import subprocess
import time

from target_credentials import _credential_info
from target_journal import TargetJournalError, _hex, _pairs
from target_mapping import PGRAC_LIMA_DEPLOYMENT_PROFILE_V1, ProtectedMap
from target_registry import _open_registry
from target_transport import _remaining

SSH_DIRECTORY = "/etc/pgrac/lima-observer"
MAX_REPLY = 160


def _exchange(argv, deadline):
    with subprocess.Popen(argv, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                          stderr=subprocess.DEVNULL, close_fds=True,
                          env={"LC_ALL": "C", "PATH": "/usr/bin:/bin"}) as child:
        try:
            data = bytearray()
            while len(data) <= MAX_REPLY:
                if not select.select([child.stdout], [], [], _remaining(deadline))[0]:
                    break
                part = os.read(child.stdout.fileno(), MAX_REPLY + 1 - len(data))
                if not part:
                    if child.wait(timeout=_remaining(deadline)) == 0:
                        return bytes(data)
                    break
                data.extend(part)
            raise TargetJournalError("TARGET_LIMA_CHANNEL")
        finally:
            if child.poll() is None:
                child.kill()  # Remains in the original worker's supervised group.


def _process(reply, fields):
    prefix = f"pgrac-lima-v1 {fields} ".encode("ascii")
    if reply == prefix + b"STOPPED\n":
        return None
    match = re.fullmatch(prefix + rb"RUNNING ([1-9][0-9]*) ([1-9][0-9]*) (0|[1-9][0-9]*)\n", reply)
    if match:
        pid, sec, usec = map(int, match.groups())
        if 1 < pid < 1 << 31 and sec < 1 << 64 and usec < 1_000_000:
            return pid, sec, usec
    raise TargetJournalError("TARGET_LIMA_REPLY")


@contextmanager
def observe_lima_state(mapping, challenge, deadline):
    """Borrow the sample under pinned SSH configuration until local prepare returns."""
    try:
        if (type(mapping) is not ProtectedMap or mapping.profile != PGRAC_LIMA_DEPLOYMENT_PROFILE_V1
                or type(mapping.node_id) is not int or not 0 <= mapping.node_id <= 3
                or not all(_hex(field, 32) for field in
                           (mapping.hypervisor_uuid, mapping.guest_uuid, challenge))):
            raise TargetJournalError("TARGET_LIMA_BINDING")
        _remaining(deadline)
        owner = os.geteuid()
        alias = "pgrac-lima-" + mapping.hypervisor_uuid
        with ExitStack() as files:
            pinned = {}
            for name in ("login.json", "id_ed25519", "known_hosts"):
                path = os.path.join(SSH_DIRECTORY, name)
                fd = _open_registry(path, owner)
                files.callback(os.close, fd)
                pinned[name] = fd, _credential_info(fd, owner)

            def check_pins():
                for name, (fd, original) in pinned.items():
                    current = _open_registry(os.path.join(SSH_DIRECTORY, name), owner)
                    try:
                        if (original != _credential_info(fd, owner)
                                or original != _credential_info(current, owner)):
                            raise TargetJournalError("TARGET_LIMA_CHANGED")
                    finally:
                        os.close(current)
                _remaining(deadline)

            login_fd = pinned["login.json"][0]
            login_bytes = os.pread(login_fd, 257, 0)
            if len(login_bytes) > 256:
                raise TargetJournalError("TARGET_LIMA_LOGIN")
            login = json.loads(login_bytes.decode("ascii"), object_pairs_hook=_pairs)
            if (type(login) is not dict or login.keys() != {"user"} or type(login["user"]) is not str
                    or not re.fullmatch(r"[a-z_][a-z0-9_-]{0,30}", login["user"])):
                raise TargetJournalError("TARGET_LIMA_LOGIN")
            known_fd = pinned["known_hosts"][0]
            pin = os.pread(known_fd, 65537, 0)
            if not re.fullmatch(alias.encode() + rb" ssh-ed25519 [A-Za-z0-9+/]+={0,2}\n", pin):
                raise TargetJournalError("TARGET_LIMA_HOST_KEY")
            check_pins()
            # OpenSSH closes extra inherited fds. Refer to the supervising
            # Linux worker's pinned inodes; never reopen a deployment pathname.
            descriptors = f"/proc/{os.getpid()}/fd"
            known = f"{descriptors}/{known_fd}"
            key = f"{descriptors}/{pinned['id_ed25519'][0]}"
            millis = min(120_000, (deadline - time.monotonic_ns()) // 1_000_000)
            if millis < 1:
                raise TargetJournalError("TARGET_LIMA_DEADLINE")
            fields = f"{mapping.node_id} {mapping.guest_uuid} {challenge}"
            argv = ["/usr/bin/ssh", "-F", "/dev/null", "-T", "-a", "-x",
                    "-o", "BatchMode=yes", "-o", "IdentitiesOnly=yes", "-o", "IdentityAgent=none",
                    "-o", "PreferredAuthentications=publickey", "-o", "ClearAllForwardings=yes",
                    "-o", "StrictHostKeyChecking=yes", "-o", "UpdateHostKeys=no",
                    "-o", "GlobalKnownHostsFile=/dev/null", "-o", f"UserKnownHostsFile={known}",
                    "-o", f"HostKeyAlias={alias}", "-o", "HostKeyAlgorithms=ssh-ed25519",
                    # -i discards inaccessible paths, allowing default account keys back in.
                    "-o", f"IdentityFile={key}", "-l", login["user"], "host.lima.internal",
                    f"pgrac-lima-v1 state {fields} {millis}"]
            sample = _process(_exchange(argv, deadline), fields)
            check_pins()
            yield sample
            check_pins()  # Withhold the ACK if local preparation outlived its SSH binding.
    except Exception:
        # Never expose a local filename, subprocess diagnostic or packet contents.
        raise TargetJournalError("TARGET_LIMA_OBSERVATION_UNPROVEN") from None
