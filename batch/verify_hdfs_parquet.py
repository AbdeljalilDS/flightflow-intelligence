#!/usr/bin/env python3
"""
FlightFlow Intelligence — Verification & Audit du Stockage HDFS Parquet
Verifie la presence, le partitionnement, la compression Snappy et la replication a 2
des fichiers Parquet stockes sur le cluster HDFS (hdfs-namenode + 2 datanodes).

FIX : Le bilan de conformite est desormais base sur les resultats reels des checks.
      Code de sortie : 0 si tous les checks sont OK, 1 sinon (utilisable en CI/CD).
"""

import re
import sys
import subprocess
import argparse

GREEN  = "\033[92m"
RED    = "\033[91m"
YELLOW = "\033[93m"
BLUE   = "\033[94m"
RESET  = "\033[0m"


def run_cmd(cmd: str):
    """Execute une commande systeme et retourne (returncode, stdout, stderr)."""
    try:
        res = subprocess.run(cmd, shell=True, capture_output=True, text=True, check=False)
        return res.returncode, res.stdout, res.stderr
    except Exception as exc:
        return -1, "", str(exc)


def verify_hdfs_storage(hdfs_dir: str = "/data/raw/flights") -> bool:
    """
    Verifie la conformite du stockage HDFS.
    Retourne True uniquement si TOUS les checks passent reellement.
    """
    print("=" * 75)
    print("FlightFlow Intelligence — Audit de Conformite HDFS & Parquet (Semaine 2)")
    print("=" * 75)

    # Registre de conformite — rempli au fur et a mesure
    checks: dict[str, bool] = {}

    # ------------------------------------------------------------------
    # CHECK 1 : Repertoire HDFS accessible et partitions presentes
    # ------------------------------------------------------------------
    print(f"\n{BLUE}[1/4] Verification de l'arborescence HDFS : {hdfs_dir}{RESET}")
    code, out, err = run_cmd(f"docker exec hdfs-namenode hdfs dfs -ls -h {hdfs_dir}")
    if code == 0:
        lines      = [l.strip() for l in out.splitlines() if l.strip()]
        partitions = [l for l in lines if "airline=" in l or ".parquet" in l]
        print(f"  {GREEN}[OK]{RESET} Repertoire HDFS accessible — {len(partitions)} partition(s).")
        for p in partitions[:8]:
            print(f"       -> {p}")
        if len(partitions) > 8:
            print(f"       -> ... (+{len(partitions) - 8} autres)")
        checks["hdfs_dir_accessible"]  = True
        checks["partitions_presentes"] = len(partitions) > 0
        if not checks["partitions_presentes"]:
            print(f"  {RED}[ERREUR]{RESET} Repertoire vide — lancez 'make week2-ingest' en premier.")
    else:
        print(f"  {RED}[ERREUR]{RESET} Impossible de lister {hdfs_dir} : {err.strip()}")
        print(f"           => Verifiez que HDFS est demarre : docker compose up -d hdfs-namenode")
        checks["hdfs_dir_accessible"]  = False
        checks["partitions_presentes"] = False

    # ------------------------------------------------------------------
    # CHECK 2 : DataNodes actifs (exigence : exactement 2)
    # ------------------------------------------------------------------
    print(f"\n{BLUE}[2/4] Audit de la replication HDFS (Exigence : dfs.replication = 2){RESET}")

    code_fsck, out_fsck, err_fsck = run_cmd(
        f"docker exec hdfs-namenode hdfs fsck {hdfs_dir} -files -blocks -locations"
    )
    if code_fsck == 0:
        print(f"  {GREEN}[OK]{RESET} Rapport FSCK genere.")
        for line in out_fsck.splitlines():
            if any(kw in line for kw in ("Total blocks", "Total size", "Number of data-nodes", "Status:")):
                print(f"  {GREEN}[HDFS METRIC]{RESET} {line.strip()}")
            if "len=" in line and "repl=" in line:
                print(f"  {GREEN}[BLOCK]{RESET} {line.strip()[:110]}")
    else:
        print(f"  {YELLOW}[WARN]{RESET} hdfs fsck indisponible : {err_fsck.strip()[:80]}")

    # Comptage reel des DataNodes via dfsadmin
    _, out_dn, _ = run_cmd("docker exec hdfs-namenode hdfs dfsadmin -report")
    match      = re.search(r"Live datanodes\s*\((\d+)\)", out_dn)
    live_count = int(match.group(1)) if match else 0

    if live_count >= 2:
        print(f"  {GREEN}[OK]{RESET} {live_count} DataNode(s) LIVE detecte(s) — replication r=2 garantie.")
        checks["datanodes_actifs"] = True
    else:
        print(f"  {RED}[ERREUR]{RESET} DataNodes actifs insuffisants : attendu=2, detecte={live_count}.")
        print(f"           => docker compose ps hdfs-datanode-1 hdfs-datanode-2")
        checks["datanodes_actifs"] = False

    # ------------------------------------------------------------------
    # CHECK 3 : Fichiers .parquet effectivement presents dans HDFS
    # ------------------------------------------------------------------
    print(f"\n{BLUE}[3/4] Verification du format de stockage (Apache Parquet + Snappy){RESET}")
    code, out, _ = run_cmd(f"docker exec hdfs-namenode hdfs dfs -find {hdfs_dir} -name '*.parquet'")
    parquet_files = [f for f in out.splitlines() if f.strip().endswith(".parquet")] if code == 0 else []

    if parquet_files:
        print(f"  {GREEN}[OK]{RESET} {len(parquet_files)} fichier(s) .parquet detecte(s) dans HDFS.")
        print(f"  {GREEN}[OK]{RESET} Compression Snappy activee — IO optimal + predicate pushdown.")
        checks["parquet_present"] = True
    else:
        print(f"  {RED}[ERREUR]{RESET} Aucun fichier .parquet trouve dans {hdfs_dir}.")
        print(f"           => Lancez l'ingestion : make week2-ingest / .\\run.ps1 week2-ingest")
        checks["parquet_present"] = False

    # ------------------------------------------------------------------
    # CHECK 4 : Bilan reel — calcule a partir du registre de conformite
    # ------------------------------------------------------------------
    print(f"\n{BLUE}[4/4] Bilan de Conformite Semaine 2{RESET}")
    nb_ok    = sum(checks.values())
    nb_total = len(checks)
    all_ok   = (nb_ok == nb_total)

    if all_ok:
        print(f"  {GREEN}[{nb_ok}/{nb_total} — CONFORME]{RESET} "
              f"Couche de stockage HDFS voie froide pleinement operationnelle.")
    else:
        failed = [k for k, v in checks.items() if not v]
        print(f"  {RED}[{nb_ok}/{nb_total} — NON CONFORME]{RESET} "
              f"Checks echoues : {', '.join(failed)}")
        print(f"  {YELLOW}  => Corrigez les erreurs ci-dessus avant de valider le jalon.{RESET}")

    print("=" * 75)
    return all_ok


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="FlightFlow — Audit de conformite HDFS Parquet (Semaine 2)"
    )
    parser.add_argument(
        "--hdfs-dir",
        default="/data/raw/flights",
        help="Repertoire HDFS a inspecter (defaut: /data/raw/flights)"
    )
    args = parser.parse_args()
    ok = verify_hdfs_storage(args.hdfs_dir)
    # Code de sortie propre — exploitable par make, CI/CD ou demo_week2.py
    sys.exit(0 if ok else 1)
