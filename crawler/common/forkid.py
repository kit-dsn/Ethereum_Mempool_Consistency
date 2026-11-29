"""Mainnet check by EIP-2124 fork identifier.

Network ID 1 and mainnet's genesis hash do not identify Ethereum mainnet: Ethereum Classic and other chains that split
from it use both. The fork identifier does. It is a CRC32 over the genesis hash and every activated fork, together
with the next scheduled fork. mainnet_forks.json is generated from go-ethereum's implementation
(tools/mainnet-forkids) and must be regenerated before every mainnet fork; a node on a fork the table does not know
is classified as not mainnet.
"""
from __future__ import annotations

import json
from pathlib import Path

MAINNET_NETWORK_ID = 1
MAINNET_GENESIS = bytes.fromhex("d4e56740f876aef8c010b86a40d5f56745a118d0906a34e69aec8c0db1cb8fa3")

_FORKS = json.loads(Path(__file__).with_name("mainnet_forks.json").read_text())["forks"]
MAINNET_FORK_IDS: list[tuple[bytes, int]] = [(bytes.fromhex(f["hash"]), int(f["next"])) for f in _FORKS]
CURRENT_FORK_HASH: bytes = MAINNET_FORK_IDS[-1][0]
_INDEX = {h: i for i, (h, _) in enumerate(MAINNET_FORK_IDS)}


def fork_id_str(fork_hash: bytes, fork_next: int) -> str:
    return f"{bytes(fork_hash).hex()}/{fork_next}"


def mainnet_by_fork_id(fork_hash: bytes, fork_next: int) -> bool | None:
    """True if the fork ID belongs to Ethereum mainnet: the current fork, or a past fork announced together with
    the fork that follows it on mainnet (EIP-2124 rule for a peer that is behind). False otherwise. None for the
    genesis-era ID fc64ec04/1150000, which mainnet shares with Ethereum Classic until block 1,920,000."""
    i = _INDEX.get(bytes(fork_hash))
    if i is None:
        return False
    if i == len(MAINNET_FORK_IDS) - 1:
        return True  # current fork; a non-zero next is a fork scheduled after our table
    if int(fork_next) != MAINNET_FORK_IDS[i][1]:
        return False  # e.g. Ethereum Classic: 97c2c34c with next 2500000 instead of mainnet's 1920000
    return None if i == 0 else True


def mainnet_by_status(network_id: int | None, genesis: bytes | None, fork_hash: bytes | None,
                      fork_next: int | None) -> bool | None:
    """Mainnet decision from an eth Status message; None if the message did not carry enough to decide."""
    if network_id is None:
        return None
    if network_id != MAINNET_NETWORK_ID:
        return False
    if genesis is not None and bytes(genesis) != MAINNET_GENESIS:
        return False
    if fork_hash is None or fork_next is None:
        return None
    return mainnet_by_fork_id(fork_hash, fork_next)
