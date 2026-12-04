#!/usr/bin/env python3
"""
streaming/verify_fault_tolerance.py
===================================
Verification REELLE de la reprise du job de streaming (fiche projet, section 8).

Le script lit l'etat reel du systeme (aucune valeur codee en dur) :
  1. Checkpoint Spark dans HDFS : nombre de micro-lots dans offsets/ et commits/,
     dernier lot, offset Kafka memorise.
  2. Offset de fin du topic Kafka (GetOffsetShell).
  3. Base source vs base de restitution : vols de la source absents du sink
     (perte), doublons de flight_id dans le sink.

Protocole de reprise (a derouler a la main, voir README / rapport) :
    a. python streaming/verify_fault_tolerance.py --save-state before.json
    b. arreter le job streaming (Ctrl+C ou pkill -f predict_streaming.py)
    c. inserer de nouveaux vols pendant l'arret (simulateur --limit N)
    d. relancer le job avec le MEME checkpoint (.\\run.ps1 week4-stream)
    e. python streaming/verify_fault_tolerance.py --compare before.json
       -> le job doit reprendre au lot suivant, sans perte ni doublon.

Necessite seulement Docker (les commandes passent par docker exec).
"""
from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
from datetime import datetime

CHECKPOINT = "/checkpoints/flightflow_streaming_v2"
TOPIC = "flight_cdc.public.flight_departures"


def sh(cmd: list[str]) -> str:
    r = subprocess.run(cmd, capture_output=True, text=True, encoding="utf-8", errors="replace")
    return r.stdout


def psql(container: str, user: str, db: str, sql: str) -> list[list[str]]:
    out = sh(["docker", "exec", container, "psql", "-U", user, "-d", db, "-At", "-F", "|", "-c", sql])
    return [line.split("|") for line in out.strip().splitlines() if line.strip()]


def checkpoint_state() -> dict:
    def batches(sub):
        out = sh(["docker", "exec", "hdfs-namenode", "hdfs", "dfs", "-ls", f"{CHECKPOINT}/{sub}"])
        ids = [int(m.group(1)) for m in re.finditer(r"/(\d+)\s*$", out, re.M)]
        return ids
    offs, comm = batches("offsets"), batches("commits")
    last = max(offs) if offs else -1
    kafka_offset = None
    if last >= 0:
        txt = sh(["docker", "exec", "hdfs-namenode", "hdfs", "dfs", "-cat", f"{CHECKPOINT}/offsets/{last}"])
        m = re.search(r'"' + re.escape(TOPIC) + r'":\{"0":(\d+)\}', txt)
        kafka_offset = int(m.group(1)) if m else None
    return {"offsets_files": len(offs), "commits_files": len(comm),
            "last_batch": last, "last_committed": max(comm) if comm else -1,
            "checkpoint_kafka_offset": kafka_offset}


def kafka_end_offset() -> int | None:
    out = sh(["docker", "exec", "kafka", "kafka-run-class", "kafka.tools.GetOffsetShell",
              "--broker-list", "localhost:9092", "--topic", TOPIC])
    m = re.search(r":0:(\d+)", out)
    return int(m.group(1)) if m else None


def db_state(min_day: int = 0) -> dict:
    where = f" WHERE day >= {int(min_day)}" if min_day else ""
    src = psql("postgres-source", "flight", "flightdb",
               "SELECT count(*) FROM public.flight_departures" + where)
    sink = psql("postgres-sink", "postgres", "flight_restitution",
                "SELECT count(*), count(*) - count(DISTINCT flight_id) FROM public.flight_predictions")
    ids_src = {r[0] for r in psql("postgres-source", "flight", "flightdb",
                                  "SELECT flight_id FROM public.flight_departures" + where)}
    ids_sink = {r[0] for r in psql("postgres-sink", "postgres", "flight_restitution",
                                   "SELECT flight_id FROM public.flight_predictions")}
    return {"source_rows": int(src[0][0]) if src else None,
            "sink_rows": int(sink[0][0]) if sink else None,
            "sink_duplicates": int(sink[0][1]) if sink else None,
            "source_not_in_sink": len(ids_src - ids_sink),
            "sink_not_in_source": len(ids_sink - ids_src), "min_day": min_day}


def main() -> None:
    ap = argparse.ArgumentParser(description="Audit reel de la reprise du streaming FlightFlow")
    ap.add_argument("--save-state", help="enregistre l'etat courant dans ce fichier JSON")
    ap.add_argument("--compare", help="compare l'etat courant a un etat enregistre")
    ap.add_argument("--min-day", type=int, default=0,
                    help="ne controle que les vols source dont day >= N (ex. 25 = periode rejouee)")
    ap.add_argument("--port", help="(ignore, compatibilite)")
    args = ap.parse_args()

    state = {"time": datetime.now().isoformat(timespec="seconds"),
             **checkpoint_state(), "kafka_end_offset": kafka_end_offset(), **db_state(args.min_day)}

    print("=" * 72)
    print("  FlightFlow - audit de reprise du streaming (etat reel)")
    print("=" * 72)
    for k, v in state.items():
        print(f"  {k:<26}: {v}")

    ok = (state["sink_duplicates"] == 0 and state["source_not_in_sink"] == 0
          and state["offsets_files"] - state["commits_files"] in (0, 1))
    print("-" * 72)
    print(f"  Doublons dans le sink      : {state['sink_duplicates']}")
    print(f"  Vols source sans prediction: {state['source_not_in_sink']}")
    print(f"  Checkpoint coherent        : offsets={state['offsets_files']} / commits={state['commits_files']}")

    if args.compare:
        before = json.load(open(args.compare, encoding="utf-8"))
        print("-" * 72)
        print(f"  Comparaison avec {args.compare} ({before['time']})")
        print(f"  Lots traites               : {before['last_committed']} -> {state['last_committed']}")
        print(f"  Offset Kafka checkpoint    : {before['checkpoint_kafka_offset']} -> {state['checkpoint_kafka_offset']}")
        print(f"  Vols source                : {before['source_rows']} -> {state['source_rows']} "
              f"(+{state['source_rows'] - before['source_rows']})")
        print(f"  Predictions sink           : {before['sink_rows']} -> {state['sink_rows']} "
              f"(+{state['sink_rows'] - before['sink_rows']})")
        print(f"  Vols en attente au depart  : {before['source_not_in_sink']} (inseres mais pas encore predits)")
        # Critere : apres la reprise, chaque vol de la source a exactement une prediction
        # (couverture complete, aucun doublon), et le job a avance au-dela du lot memorise.
        ok = ok and state["last_committed"] > before["last_committed"]

    print("=" * 72)
    print("  RESULTAT : " + ("REPRISE VALIDEE (aucune perte, aucun doublon)" if ok
                            else "ECART DETECTE - voir les lignes ci-dessus"))
    if args.save_state:
        json.dump(state, open(args.save_state, "w", encoding="utf-8"), indent=2)
        print(f"  Etat enregistre dans {args.save_state}")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
