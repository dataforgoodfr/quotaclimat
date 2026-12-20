import os
import socket

import wmill


def _cgroup_limit():
    """Memory limit of the container, in GiB (cgroup v2, then v1), or None."""
    for path in ("/sys/fs/cgroup/memory.max", "/sys/fs/cgroup/memory/memory.limit_in_bytes"):
        try:
            value = open(path).read().strip()
        except OSError:
            continue
        return None if value == "max" else round(int(value) / 2**30, 1)
    return None


def main(allocate_gib: int, secret_variable: str):
    info = {
        "host": socket.gethostname(),
        "worker_group": os.environ.get("WORKER_GROUP"),
        "cpus": os.cpu_count(),
        "memory_limit_gib": _cgroup_limit(),
        # Injected by Scaleway Serverless Jobs (absent on the orchestrator's workers)
        "scaleway_cpu": os.environ.get("SCW_SLS_CPU"),
        "scaleway_ram": os.environ.get("SCW_SLS_RAM"),
    }
    print(info)

    # A Windmill secret, read as in any other step: only its length is printed
    if secret_variable:
        info["secret_length"] = len(wmill.get_variable(secret_variable) or "")
        print(f"{secret_variable} read: {info['secret_length']} characters")

    # Holds allocate_gib GiB for a moment, to check the memory the step can use
    if allocate_gib > 0:
        block = bytearray(allocate_gib * 2**30)
        block[:: 2**12] = b"\x01" * len(block[:: 2**12])  # touch every page
        print(f"{allocate_gib} GiB allocated")
        del block
    return info
