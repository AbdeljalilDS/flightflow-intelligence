#!/usr/bin/env python
"""FlightFlow Intelligence - Audit automatise du cluster (healthcheck).

Verifie :
  - Les 12 conteneurs Docker attendus sont Up / healthy
  - HDFS : 2 DataNodes actifs (via NameNode UI)
  - Spark : 2 workers ALIVE (via Master UI)
  - Debezium : connecteur flight-cdc-connector RUNNING
  - Kafka : topic flight_cdc.public.flight_departures present (via API admin)
  - PostgreSQL sink : tables flight_predictions et batch_kpis presentes

Sortie : code 0 si tout OK, code 1 sinon.
"""
from __future__ import annotations

import argparse
import os
import re
import subprocess
import sys
import time
from typing import Any

try:
    import requests
except ImportError:
    print("ERREUR: requests non installe. Lancer: pip install requests", file=sys.stderr)
    sys.exit(1)

try:
    import psycopg
except ImportError:
    psycopg = None  # optionnel : on peut faire sans pour les tests Docker


GREEN = ""
RED = ""
YELLOW = ""
RESET = ""

EXPECTED_CONTAINERS = [
    "postgres-source", "zookeeper", "kafka", "debezium-connect",
    "hdfs-namenode", "hdfs-datanode-1", "hdfs-datanode-2",
    "spark-master", "spark-worker-1", "spark-worker-2",
    "mlflow-server", "postgres-sink",
]

CONNECTOR_NAME = "flight-cdc-connector"
TOPIC_NAME = "flight_cdc.public.flight_departures"


class Report:
    def __init__(self) -> None:
        self.items: list[tuple[str, bool, str]] = []

    def add(self, name: str, ok: bool, detail: str = "") -> None:
        self.items.append((name, ok, detail))
        mark = f"{GREEN}[OK]{RESET}" if ok else f"{RED}[KO]{RESET}"
        print(f"  {mark:>8s}  {name:<40s}  {detail}")

    def ok(self) -> bool:
        return all(ok for _, ok, _ in self.items)


def check_docker_containers(report: Report) -> None:
    print("\n== 1. Conteneurs Docker ==")
    try:
        res = subprocess.run(
            ["docker", "compose", "ps", "--format", "{{.Name}}\t{{.Status}}"],
            capture_output=True, text=True, timeout=20, check=False,
            cwd=os.path.dirname(os.path.abspath(__file__)) + os.sep + "..",
        )
    except (FileNotFoundError, subprocess.TimeoutExpired) as e:
        report.add("docker compose ps", False, f"erreur: {e}")
        return
    if res.returncode != 0:
        report.add("docker compose ps", False, res.stderr.strip()[:80])
        return

    running = {}
    for line in res.stdout.splitlines():
        if not line.strip():
            continue
        parts = line.split("\t", 1)
        if len(parts) == 2:
            name, status = parts
            running[name] = status

    for c in EXPECTED_CONTAINERS:
        present = c in running
        status = running.get(c, "absente")
        healthy = ("Up" in status) or ("healthy" in status)
        report.add(f"conteneur {c}", present and healthy, status)


def check_hdfs(report: Report) -> None:
    print("\n== 2. HDFS ==")
    url = "http://localhost:9870/jmx?qry=Hadoop:service=NameNode,name=NameNodeStatus"
    try:
        r = requests.get(url, timeout=5)
        data = r.json() if r.ok else {}
        state = "?"
        for bean in data.get("beans", []):
            if "State" in bean:
                state = bean.get("State", "?")
                break
        report.add("NameNode accessible", r.ok, f"state={state}")
        if state != "active":
            report.add("NameNode actif", False, f"state={state}")
    except requests.RequestException as e:
        report.add("NameNode accessible", False, str(e)[:80])

    # DataNodes via JMX
    url = "http://localhost:9870/jmx?qry=Hadoop:service=NameNode,name=FSNamesystemState"
    try:
        r = requests.get(url, timeout=5)
        live = -1
        for bean in (r.json().get("beans") or []) if r.ok else []:
            if "NumLiveDataNodes" in bean:
                live = int(bean["NumLiveDataNodes"])
                break
        report.add("DataNodes actifs", live == 2, f"attendu=2, trouve={live}")
    except requests.RequestException as e:
        report.add("DataNodes actifs", False, str(e)[:80])


def check_spark(report: Report) -> None:
    print("\n== 3. Spark ==")
    url = "http://localhost:8888/json/"
    try:
        r = requests.get(url, timeout=5)
        if not r.ok:
            report.add("Spark Master UI", False, f"HTTP {r.status_code}")
            return
        data = r.json()
        workers = data.get("workers", [])
        alive = [w for w in workers if w.get("state") == "ALIVE"]
        report.add("Spark Master accessible", True, f"{len(alive)}/{len(workers)} workers ALIVE")
        report.add("Workers ALIVE = 2", len(alive) == 2, f"trouve={len(alive)}")
    except requests.RequestException as e:
        report.add("Spark Master accessible", False, str(e)[:80])


def check_debezium(report: Report) -> None:
    print("\n== 4. Debezium ==")
    url = f"http://localhost:8083/connectors/{CONNECTOR_NAME}/status"
    try:
        r = requests.get(url, timeout=5)
        if r.status_code == 404:
            report.add(f"connecteur {CONNECTOR_NAME}", False, "absent")
            return
        r.raise_for_status()
        data = r.json()
        conn_state = data.get("connector", {}).get("state", "?")
        task_state = "?"
        tasks = data.get("tasks", [])
        if tasks:
            task_state = tasks[0].get("state", "?")
        ok = (conn_state == "RUNNING") and (task_state == "RUNNING")
        report.add(f"connecteur {CONNECTOR_NAME}", ok,
                   f"connector={conn_state}, task={task_state}")
    except requests.RequestException as e:
        report.add(f"connecteur {CONNECTOR_NAME}", False, str(e)[:80])


def check_kafka(report: Report) -> None:
    print("\n== 5. Kafka ==")
    # On utilise docker exec pour lister les topics (pas besoin de client Kafka)
    try:
        res = subprocess.run(
            ["docker", "exec", "kafka", "kafka-topics",
             "--bootstrap-server", "localhost:29092", "--list"],
            capture_output=True, text=True, timeout=15, check=False,
        )
        topics = [t.strip() for t in res.stdout.splitlines() if t.strip()]
        present = TOPIC_NAME in topics
        report.add(f"topic {TOPIC_NAME}", present,
                   f"{len(topics)} topics au total")
    except (FileNotFoundError, subprocess.TimeoutExpired) as e:
        report.add(f"topic {TOPIC_NAME}", False, str(e)[:80])

    # Nb de messages visibles dans le topic
    try:
        res = subprocess.run(
            ["docker", "exec", "kafka", "kafka-run-class",
             "kafka.tools.GetOffsetShell",
             "--broker-list", "localhost:29092", "--topic", TOPIC_NAME],
            capture_output=True, text=True, timeout=20, check=False,
        )
        total = 0
        for line in res.stdout.splitlines():
            parts = line.strip().split(":")
            if len(parts) == 3 and parts[2].isdigit():
                total += int(parts[2])
        report.add("messages dans le topic", total > 0, f"offset max cumule={total}")
    except (FileNotFoundError, subprocess.TimeoutExpired) as e:
        report.add("messages dans le topic", False, str(e)[:80])


def check_sink(report: Report) -> None:
    print("\n== 6. PostgreSQL Sink ==")
    try:
        res = subprocess.run(
            ["docker", "exec", "postgres-sink", "psql", "-U", "postgres",
             "-d", "flight_restitution", "-tA", "-c",
             "SELECT tablename FROM pg_tables WHERE schemaname='public' ORDER BY 1;"],
            capture_output=True, text=True, timeout=15, check=False,
        )
        tables = [t.strip() for t in res.stdout.splitlines() if t.strip()]
        for expected in ("flight_predictions", "batch_kpis"):
            report.add(f"table {expected}", expected in tables,
                       "presente" if expected in tables else "absente")
    except (FileNotFoundError, subprocess.TimeoutExpired) as e:
        report.add("PostgreSQL sink", False, str(e)[:80])


def main() -> None:
    parser = argparse.ArgumentParser(description="FlightFlow - healthcheck")
    parser.add_argument("--skip-docker", action="store_true",
                        help="Ne pas verifier docker compose ps")
    parser.add_argument("--wait", type=int, default=0,
                        help="Attendre N secondes avant de commencer (utile apres up).")
    args = parser.parse_args()

    if args.wait > 0:
        print(f"[HEALTH] Attente {args.wait} s avant audit...")
        time.sleep(args.wait)

    print("=" * 72)
    print("  FlightFlow Intelligence - Audit du cluster")
    print("=" * 72)

    report = Report()
    if not args.skip_docker:
        check_docker_containers(report)
    check_hdfs(report)
    check_spark(report)
    check_debezium(report)
    check_kafka(report)
    check_sink(report)

    print("\n" + "=" * 72)
    total = len(report.items)
    ok = sum(1 for _, o, _ in report.items if o)
    color = GREEN if report.ok() else (YELLOW if ok >= total - 2 else RED)
    print(f"  Resultat : {color}{ok}/{total} controles OK{RESET}")
    print("=" * 72)
    sys.exit(0 if report.ok() else 1)


if __name__ == "__main__":
    main()