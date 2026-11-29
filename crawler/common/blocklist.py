"""IP addresses and networks that no crawler component contacts.

The list is blocklist.txt in the repository root, a file outside git, mounted read-only at /blocklist.txt into the
containers (one address or CIDR network per line, # starts a comment). The mempool observer reads the same file at
start (mempool-consistency/observer/blocklist.go). The file is read again at most every RELOAD_S seconds when it has
changed; a missing file blocks nothing, and an invalid line is skipped with a warning.
"""
import ipaddress
import logging
import os
import time

PATH = os.environ.get("BLOCKLIST_FILE", "/blocklist.txt")
RELOAD_S = 30

log = logging.getLogger("blocklist")
_state = {"checked": 0.0, "mtime": None, "nets": ()}


def _load() -> None:
    now = time.monotonic()
    if now - _state["checked"] < RELOAD_S and _state["checked"]:
        return
    _state["checked"] = now
    try:
        mtime = os.stat(PATH).st_mtime
        if mtime == _state["mtime"]:
            return
        with open(PATH) as f:
            lines = f.read().splitlines()
    except OSError:
        if _state["nets"]:
            log.warning("blocklist %s not readable, blocking nothing", PATH)
        _state.update(mtime=None, nets=())
        return
    nets = []
    for i, line in enumerate(lines, 1):
        s = line.split("#", 1)[0].strip()
        if not s:
            continue
        try:
            net = ipaddress.ip_network(s, strict=False)
        except ValueError:
            log.warning("blocklist %s line %d is not an address or network, skipped", PATH, i)
            continue
        if net.version == 6 and net.prefixlen >= 96 and net.network_address.ipv4_mapped:
            net = ipaddress.ip_network(f"{net.network_address.ipv4_mapped}/{net.prefixlen - 96}", strict=False)
        nets.append(net)
    _state.update(mtime=mtime, nets=tuple(nets))
    log.info("blocklist: %d networks", len(nets))


def blocked(ip) -> bool:
    """True if ip (a string or an ipaddress object) lies in a blocked network."""
    _load()
    if not _state["nets"]:
        return False
    try:
        addr = ipaddress.ip_address(ip.split("%", 1)[0] if isinstance(ip, str) else ip)
    except ValueError:
        return False
    if addr.version == 6 and addr.ipv4_mapped:
        addr = addr.ipv4_mapped
    return any(addr.version == n.version and addr in n for n in _state["nets"])
