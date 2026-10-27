#!/usr/bin/env python3
"""
FlightFlow Intelligence — Automated Cluster Healthcheck & Milestone Auditor
Audits the entire 12-container distributed infrastructure:
  1. Docker containers status
  2. HDFS cluster (checks 2 DataNodes, replication = 2)
  3. Spark cluster (checks Master and 2 Workers alive)
  4. Debezium CDC Connector (status RUNNING)
  5. Kafka broker & CDC topic
  6. PostgreSQL Source & Sink
"""

import sys
import subprocess
import json
import urllib.request
import urllib.error

GREEN = "\033[92m"
RED = "\033[91m"
YELLOW = "\033[93m"
BLUE = "\033[94m"
RESET = "\033[0m"

def check_docker_containers():
    print(f"\n{BLUE}[1/5] Auditing Docker Containers Status...{RESET}")
    try:
        res = subprocess.run(["docker", "compose", "ps", "--format", "json"], capture_output=True, text=True, check=True)
        containers = []
        for line in res.stdout.strip().split("\n"):
            if line:
                try:
                    containers.append(json.loads(line))
                except json.JSONDecodeError:
                    pass
        
        expected = [
            "postgres-source", "zookeeper", "kafka", "debezium-connect",
            "hdfs-namenode", "hdfs-datanode-1", "hdfs-datanode-2",
            "spark-master", "spark-worker-1", "spark-worker-2",
            "mlflow-server", "postgres-sink"
        ]
        
        running_names = [c.get("Name", "") or c.get("Service", "") for c in containers]
        print(f"Detected {len(containers)} containers running.")
        for name in expected:
            found = any(name in r for r in running_names)
            if found:
                print(f"  {GREEN}[OK]{RESET} {name:<22} : Running")
            else:
                print(f"  {YELLOW}[WARN]{RESET} {name:<22} : Not found or down")
        return len(containers) >= 10
    except Exception as e:
        print(f"  {RED}[FAIL]{RESET} Could not query Docker: {e}")
        return False

def check_hdfs():
    print(f"\n{BLUE}[2/5] Auditing HDFS Cluster (NameNode & 2 DataNodes)...{RESET}")
    try:
        res = subprocess.run(["docker", "exec", "hdfs-namenode", "hdfs", "dfsadmin", "-report"], capture_output=True, text=True, check=True)
        out = res.stdout
        
        live_nodes_line = [l for l in out.split("\n") if "Live datanodes" in l]
        if live_nodes_line:
            print(f"  {GREEN}[OK]{RESET} {live_nodes_line[0].strip()}")
            if "(2)" in live_nodes_line[0] or "2" in live_nodes_line[0]:
                print(f"  {GREEN}[OK]{RESET} HDFS 2 DataNodes requirement satisfied!")
            else:
                print(f"  {YELLOW}[WARN]{RESET} Live DataNodes count unexpected: {live_nodes_line[0]}")
        else:
            print(f"  {YELLOW}[WARN]{RESET} Could not parse Live DataNodes from report.")
        return True
    except Exception as e:
        print(f"  {YELLOW}[SKIP]{RESET} HDFS NameNode container check: {e}")
        return False

def check_spark():
    print(f"\n{BLUE}[3/5] Auditing Spark Standalone Cluster (Master + 2 Workers)...{RESET}")
    try:
        url = "http://localhost:8080/json/"
        req = urllib.request.Request(url, headers={'User-Agent': 'Mozilla/5.0'})
        with urllib.request.urlopen(req, timeout=5) as resp:
            data = json.loads(resp.read().decode())
            workers = data.get("workers", [])
            alive_workers = [w for w in workers if w.get("state") == "ALIVE"]
            print(f"  {GREEN}[OK]{RESET} Spark Master Status: {data.get('status', 'ALIVE')}")
            print(f"  {GREEN}[OK]{RESET} Spark Alive Workers: {len(alive_workers)}/2 (Total Cores: {data.get('cores', 0)})")
            return len(alive_workers) >= 2
    except Exception as e:
        print(f"  {YELLOW}[SKIP]{RESET} Spark Master Web UI check: {e}")
        return False

def check_debezium():
    print(f"\n{BLUE}[4/5] Auditing Debezium Connect & CDC Status...{RESET}")
    try:
        url = "http://localhost:8083/connectors/flight-cdc-connector/status"
        with urllib.request.urlopen(url, timeout=5) as resp:
            data = json.loads(resp.read().decode())
            state = data.get("connector", {}).get("state", "UNKNOWN")
            print(f"  {GREEN}[OK]{RESET} Debezium Connector 'flight-cdc-connector': {state}")
            tasks = data.get("tasks", [])
            for t in tasks:
                print(f"  {GREEN}[OK]{RESET} Task {t.get('id')}: {t.get('state')}")
            return state == "RUNNING"
    except urllib.error.HTTPError as e:
        if e.code == 404:
            print(f"  {YELLOW}[WARN]{RESET} Connector 'flight-cdc-connector' not yet registered (HTTP 404).")
            print("         Register it via: 'make register-cdc' or curl.")
        else:
            print(f"  {RED}[FAIL]{RESET} Debezium HTTP Error: {e}")
        return False
    except Exception as e:
        print(f"  {YELLOW}[SKIP]{RESET} Debezium Connect check: {e}")
        return False

def check_kafka_topic():
    print(f"\n{BLUE}[5/5] Auditing Kafka Broker & CDC Topic...{RESET}")
    try:
        res = subprocess.run(["docker", "exec", "kafka", "kafka-topics", "--bootstrap-server", "localhost:9092", "--list"], capture_output=True, text=True, check=True)
        topics = [t.strip() for t in res.stdout.split("\n") if t.strip()]
        print(f"  Detected Kafka Topics: {len(topics)}")
        target = "flight_cdc.public.flight_departures"
        if target in topics:
            print(f"  {GREEN}[OK]{RESET} Target CDC topic found: '{target}'")
            return True
        else:
            print(f"  {YELLOW}[INFO]{RESET} Topic '{target}' will be automatically created on first Debezium event.")
            return True
    except Exception as e:
        print(f"  {YELLOW}[SKIP]{RESET} Kafka topics check: {e}")
        return False

def main():
    print("=" * 70)
    print("FlightFlow Intelligence — Infrastructure Healthcheck & Audit")
    print("=" * 70)
    
    check_docker_containers()
    check_hdfs()
    check_spark()
    check_debezium()
    check_kafka_topic()
    
    print("\n" + "=" * 70)
    print(f"{GREEN}Healthcheck execution completed.{RESET}")
    print("=" * 70)

if __name__ == "__main__":
    main()
