#!/usr/bin/env python
"""FlightFlow Intelligence - Verificateur du flux Kafka CDC.

Consomme le topic flight_cdc.public.flight_departures depuis le debut
(auto_offset_reset = earliest) et affiche chaque evenement Debezium
sous une forme lisible.

Gere les deux formats possibles :
  1. Enveloppe Debezium brute : {"before":..., "after":..., "op":...}
  2. Message aplati par ExtractNewRecordState : {colonne1:..., colonne2:...,
     "__op":"c","__source_ts_ms":...}
"""
from __future__ import annotations

import argparse
import json
import os
import signal
import sys
from datetime import datetime
from typing import Any

try:
    from confluent_kafka import Consumer, KafkaError
except ImportError:
    print("ERREUR: confluent-kafka non installe. Lancer: pip install -r ingestion/requirements.txt",
          file=sys.stderr)
    sys.exit(1)


TOPIC_DEFAULT = "flight_cdc.public.flight_departures"
GROUP_DEFAULT = "flightflow-verification-group"

# Statuts visuels
DELAY_THRESHOLD = 15


def extract_payload(raw_value: bytes) -> dict[str, Any] | None:
    """Extrait le dict de colonnes d'un message Debezium (deux formats acceptes)."""
    try:
        doc = json.loads(raw_value.decode("utf-8"))
    except (json.JSONDecodeError, UnicodeDecodeError):
        return None

    # Format 1 : enveloppe Debezium brute (before/after/op)
    if isinstance(doc, dict) and "after" in doc:
        after = doc.get("after")
        if after is None:
            return None  # suppression logique, on ignore
        after = dict(after)
        after["__op"] = doc.get("op", "?")
        return after

    # Format 2 : deja aplati par ExtractNewRecordState
    if isinstance(doc, dict):
        return doc

    return None


def fmt_row(payload: dict[str, Any]) -> str:
    """Formate une ligne pour la console."""
    fid = payload.get("flight_id", "?")
    airline = payload.get("airline", "?")
    origin = payload.get("origin_airport", "?")
    dest = payload.get("destination_airport", "?")
    sched = payload.get("scheduled_departure", "?")
    delay = payload.get("arrival_delay")
    is_del = payload.get("is_delayed")
    op = payload.get("__op", "?")

    # Statut
    if is_del == 1:
        status = "RETARD"
        color = ""  # rouge
    elif is_del == 0:
        status = "A L HEURE"
        color = ""  # vert
    else:
        status = "?"
        color = ""  # gris
    reset = ""

    delay_txt = f"{delay:+7.1f} min" if isinstance(delay, (int, float)) else "    n/a"
    sched_txt = f"{sched:04d}" if isinstance(sched, int) else "????"

    return (
        f"[{op}] {fid:<40s} {airline:>3s} "
        f"{origin:>3s}->{dest:<3s} dep={sched_txt} "
        f"delay={delay_txt}  {color}{status:<10s}{reset}"
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="FlightFlow - verificateur du flux Kafka CDC")
    parser.add_argument("--topic", default=os.environ.get("KAFKA_TOPIC", TOPIC_DEFAULT))
    parser.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP_LOCALHOST", "localhost:9092"))
    parser.add_argument("--group", default=GROUP_DEFAULT)
    parser.add_argument("--max", type=int, default=0,
                        help="Nombre max d'evenements a afficher (0 = infini). Defaut: 0")
    parser.add_argument("--timeout", type=float, default=1.0,
                        help="Timeout poll (secondes). Defaut: 1.0")
    args = parser.parse_args()

    conf = {
        "bootstrap.servers": args.bootstrap,
        "group.id": args.group,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": True,
        "session.timeout.ms": 10000,
    }

    print("=" * 100)
    print("  FlightFlow Intelligence - Verification du flux Kafka CDC")
    print("=" * 100)
    print(f"  Bootstrap : {args.bootstrap}")
    print(f"  Topic     : {args.topic}")
    print(f"  Groupe    : {args.group}")
    print(f"  Mode      : {'illimite' if args.max == 0 else f'{args.max} evenements'}")
    print("=" * 100)
    print("  Ctrl+C pour arreter.")
    print("-" * 100)

    consumer = Consumer(conf)
    consumer.subscribe([args.topic])

    count = 0
    stop = False

    def _sigint(_signum, _frame):
        nonlocal stop
        stop = True

    signal.signal(signal.SIGINT, _sigint)

    try:
        while not stop:
            if args.max > 0 and count >= args.max:
                break
            msg = consumer.poll(timeout=args.timeout)
            if msg is None:
                continue

            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                print(f"[KAFKA] erreur: {msg.error()}", file=sys.stderr)
                continue

            payload = extract_payload(msg.value())
            if payload is None:
                continue

            count += 1
            header = (
                f"#{count:>5d} | p={msg.partition()} off={msg.offset():>8d} "
                f"ts={datetime.fromtimestamp(msg.timestamp()[1] / 1000):%H:%M:%S}"
            )
            print(f"{header}\n         {fmt_row(payload)}")
    finally:
        consumer.close()
        print("-" * 100)
        print(f"[KAFKA] Termine. {count} evenements affiches.")


if __name__ == "__main__":
    main()