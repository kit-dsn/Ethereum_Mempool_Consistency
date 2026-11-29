"""Snapshot of the client mix (Table I of the paper): reachable mainnet nodes that the crawler
recorded during the analysis period, their versions and continents, and how many of them the observer connected to.

Reads the crawler database (docker compose service `postgres`) and the observer's session files. Writes only
aggregate counts to data/crawler_mix.json; node IDs stay in memory and are never written.

    python analysis/crawler_mix.py --from 2026-10-25T00:00:00 --to 2026-11-24T00:00:00

A node counts if discovery first saw it before the period end and last saw it at or after the period start. The
crawler records a node's client version only after it reached the node, which can happen after the period, so the
result changes slightly when the script is run again later; data/crawler_mix.json keeps the time of the snapshot.
"""
import argparse
import csv
import datetime as dt
import io
import json
import os
import re
import subprocess
import sys
from pathlib import Path

import duckdb

HERE = Path(__file__).resolve().parent
REPO = HERE.parent
sys.path.insert(0, str(REPO / "monitor" / "aggregator"))
from mc_agg.config import load  # noqa: E402
from mc_agg.rawio import files  # noqa: E402

CLIENTS = ["geth", "reth", "nethermind", "besu", "erigon"]
# release line whose source code the paper analyses (docs/client-source-references.md)
ANALYSED = {"geth": "1.17.10", "reth": "2.8.1", "nethermind": "2.2.1", "besu": "26.10.1", "erigon": "3.8.0"}
NS = 1_000_000_000
# continent of the country names that the crawler's geolocation (ip-api.com) stores, following GeoNames, which ip-api
# uses: Russia counts to Europe, Turkey and Georgia to Asia, Cyprus to Europe
CONTINENT = {
    **dict.fromkeys(["Germany", "Finland", "France", "United Kingdom", "The Netherlands", "Netherlands", "Poland",
                     "Lithuania", "Switzerland", "Russia", "Austria", "Spain", "Belgium", "Ireland", "Sweden", "Czechia",
                     "Portugal", "Norway", "Denmark", "Luxembourg", "Bulgaria", "Slovenia", "Italy", "Ukraine",
                     "Hungary", "Moldova", "Romania", "Estonia", "Latvia", "Serbia", "Croatia", "Malta", "Cyprus",
                     "Greece", "Iceland", "Slovakia", "North Macedonia", "Liechtenstein", "Albania", "Jersey",
                     "Isle of Man", "Bosnia and Herzegovina", "Belarus", "Montenegro", "Kosovo", "Monaco", "Andorra",
                     "Guernsey", "Gibraltar", "San Marino", "Faroe Islands", "Åland"], "EU"),
    **dict.fromkeys(["United States", "Canada", "Mexico", "Guadeloupe", "Dominican Republic", "Costa Rica", "Belize",
                     "Puerto Rico", "Panama", "Guatemala", "Honduras", "El Salvador", "Nicaragua", "Jamaica",
                     "Bahamas", "Barbados", "Trinidad and Tobago", "Cayman Islands", "Bermuda", "Martinique",
                     "Greenland"], "NA"),
    **dict.fromkeys(["Japan", "Singapore", "South Korea", "Hong Kong", "Taiwan", "China", "India", "Malaysia", "Vietnam",
                     "Israel", "Thailand", "Turkey", "Türkiye", "United Arab Emirates", "Kazakhstan", "Indonesia",
                     "Kyrgyzstan", "Kuwait", "Iran", "Georgia", "Cambodia", "Philippines", "Pakistan", "Bangladesh",
                     "Saudi Arabia", "Qatar", "Bahrain", "Oman", "Jordan", "Lebanon", "Armenia", "Azerbaijan",
                     "Uzbekistan", "Mongolia", "Macao", "Sri Lanka", "Nepal", "Iraq"], "AS"),
    **dict.fromkeys(["Australia", "New Zealand"], "OC"),
    **dict.fromkeys(["Argentina", "Brazil", "Colombia", "Peru", "Ecuador", "Chile", "Uruguay", "Paraguay", "Venezuela",
                     "Bolivia"], "SA"),
    **dict.fromkeys(["South Africa", "Nigeria", "Kenya", "Egypt", "Morocco", "Tunisia", "Ghana", "Mauritius"], "AF"),
}


def client_of(version: str) -> str:
    name = version.split("/", 1)[0].lower()
    return name if name in CLIENTS else "other"


def version_of(version: str):
    """(major, minor, patch) from a Hello client version such as 'Geth/v1.17.5-stable-9621c6ad/linux-amd64/go1.25'."""
    parts = version.split("/")
    m = re.match(r"v?(\d+)\.(\d+)\.(\d+)", parts[1]) if len(parts) > 1 else None
    return tuple(int(x) for x in m.groups()) if m else None


def psql(sql: str, *flags: str) -> str:
    """Runs psql in the postgres service of docker-compose.yml with the user and database of the .env file.
    COMPOSE overrides the compose command (default: docker compose)."""
    env = dict(line.split("=", 1) for line in (REPO / ".env").read_text().splitlines()
               if "=" in line and not line.lstrip().startswith("#"))
    cmd = os.environ.get("COMPOSE", "docker compose").split() + [
        "exec", "-T", "postgres", "psql", "-U", env["POSTGRES_USER"].strip(), "-d", env["POSTGRES_DB"].strip(), *flags, "-c", sql]
    return subprocess.run(cmd, cwd=REPO, check=True, capture_output=True, text=True).stdout


def crawler_nodes(start: str, end: str) -> dict:
    """Verified mainnet discv4 nodes with a recorded client version that discovery first saw before `end` and last
    saw at or after `start`: node ID -> (client, version, country)."""
    sql = f"""COPY (SELECT node_id, client_version, coalesce(country, '') FROM nodes WHERE protocol = 'discv4'
                    AND is_mainnet AND client_version IS NOT NULL AND last_seen >= '{start}' AND first_seen < '{end}')
              TO STDOUT WITH CSV"""
    out = psql(sql)
    return {row[0]: (client_of(row[1]), version_of(row[1]), row[2]) for row in csv.reader(io.StringIO(out))}


def mainnet_nodes(start: str, end: str) -> int:
    """discv4 nodes with a verified mainnet fork ID in the period, whether or not a client version was recorded."""
    sql = f"""SELECT count(*) FROM nodes WHERE protocol = 'discv4' AND is_mainnet
              AND last_seen >= '{start}' AND first_seen < '{end}'"""
    return int(psql(sql, "-At").strip())


def unknown_nodes(start: str, end: str) -> list:
    """Countries of the nodes of mainnet_nodes without a recorded client version (Table I, "Unknown")."""
    sql = f"""COPY (SELECT coalesce(country, '') FROM nodes WHERE protocol = 'discv4' AND is_mainnet
              AND client_version IS NULL AND last_seen >= '{start}' AND first_seen < '{end}') TO STDOUT WITH CSV"""
    out = psql(sql)
    return [row[0] if row else "" for row in csv.reader(io.StringIO(out))]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--from", dest="frm", required=True)
    ap.add_argument("--to", required=True)
    a = ap.parse_args()
    t0 = dt.datetime.fromisoformat(a.frm).replace(tzinfo=dt.timezone.utc)
    t1 = dt.datetime.fromisoformat(a.to).replace(tzinfo=dt.timezone.utc)
    start, end = int(t0.timestamp() * NS), int(t1.timestamp() * NS)
    cfg = load(None)
    crawl = crawler_nodes(t0.isoformat(), t1.isoformat())
    sf = files(cfg.root, "session", start, end)
    con = duckdb.connect()
    obs = dict(con.sql(f"""SELECT peer, any_value(client_name) FROM read_parquet({[str(f) for f in sf]})
                            WHERE ns >= {start} AND ns < {end} AND NOT is_self
                            GROUP BY 1""").fetchall())
    out = {"from_utc": a.frm, "to_utc": a.to, "snapshot_utc": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d %H:%M"),
           "crawler_definition": "discv4, fork ID verified as mainnet, client version recorded, first seen in discovery "
                                 "before the period end and last seen at or after the period start",
           "clients": {}}
    unmapped = sorted({cty for _, _, cty in crawl.values() if cty and cty not in CONTINENT and cty != "n/a"})
    for c in CLIENTS + ["other"]:
        cn = {k for k, (v, _, _) in crawl.items() if v == c}
        on = {k for k, v in obs.items() if v == c}
        out["clients"][c] = {"crawler": len(cn), "observer": len(on), "observer_in_crawler": len(on & cn)}
        cont = [CONTINENT.get(crawl[k][2], "unknown") for k in cn]
        out["clients"][c]["continents"] = {x: cont.count(x) for x in ("EU", "NA", "AS", "OC", "SA", "AF", "unknown")}
        if c in ANALYSED:
            # versions of the crawler's nodes: the most common release and the share on the analysed release line
            vs = [ver for k, (v, ver, _) in crawl.items() if v == c and ver]
            line = tuple(int(x) for x in ANALYSED[c].split(".")[:2])
            common = max(set(vs), key=vs.count) if vs else None
            out["clients"][c].update({"analysed": ANALYSED[c], "with_version": len(vs),
                                      "on_analysed_line": sum(1 for v in vs if v[:2] == line),
                                      "most_common": ".".join(map(str, common)) if common else None,
                                      "most_common_n": vs.count(common) if common else 0})
    unk = unknown_nodes(t0.isoformat(), t1.isoformat())
    cont = [CONTINENT.get(c, "unknown") for c in unk]
    out["unknown"] = {"crawler": len(unk), "continents": {x: cont.count(x) for x in ("EU", "NA", "AS", "OC", "SA", "AF", "unknown")}}
    out["unmapped_countries"] = sorted(set(unmapped) | {c for c in unk if c and c not in CONTINENT and c != "n/a"})
    out["crawler_total"] = len(crawl)
    out["mainnet_total"] = mainnet_nodes(t0.isoformat(), t1.isoformat())
    out["observer_total"] = len(obs)
    out["observer_in_crawler_total"] = len(obs.keys() & crawl.keys())
    (HERE / "data").mkdir(exist_ok=True)
    (HERE / "data" / "crawler_mix.json").write_text(json.dumps(out, indent=1))
    print(json.dumps(out, indent=1))


if __name__ == "__main__":
    main()
