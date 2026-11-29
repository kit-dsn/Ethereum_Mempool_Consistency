#!/bin/bash
# mc-aggregator with bounded memory. On 2026-11-14 the daily compaction took about 50 GB without a limit and the kernel
# killed processes on the host. ulimit -v caps the address space and with it the resident memory; DuckDB itself is
# limited in mc_agg.main.connect (MC_AGG_DUCKDB_MEMORY, default 6 GB) and spills to disk.
ulimit -v "${MC_AGG_VLIMIT_KB:-20000000}"
export MALLOC_ARENA_MAX=2
exec "$(dirname "$(readlink -f "$0")")/../../.venv/bin/python" -m mc_agg.main "$@"
