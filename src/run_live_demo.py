import argparse
import json
import os
import shutil
import subprocess
import sys
import time
from pathlib import Path

from detection_common import (
    ALERTS_CHECKPOINT_DIR,
    ALERTS_DIR,
    BASE_DIR,
    PCA_METADATA_FILE,
    PCA_MODEL_FILE,
    SILVER_DIR,
    directory_has_files,
)
from streaming_gold_windows import BRONZE_DIR
from streaming_kafka import CHECKPOINT_DIR as BRONZE_CHECKPOINT_DIR
from streaming_temporal_features import (
    CHECKPOINT_DIR as FEATURES_CHECKPOINT_DIR,
    OUTPUT_DIR as FEATURES_DIR,
)

# ==================================================
# INDUSTRIALGUARD - DEMO TEMPS REEL DE BOUT EN BOUT
#
#   producer -> Kafka -> Bronze -> Gold (fenetres) -> alertes
#
# Ce lanceur :
#   1. verifie les prerequis (Docker/Kafka, modele entraine)
#   2. remet tout a zero (dossiers, checkpoints, topic Kafka)
#   3. demarre les 4 processus, chacun a son tour, logs dans data/logs/
#   4. affiche l'avancement toutes les 10 s
#   5. s'arrete quand le flux est entierement ecoule
#   6. lance l'evaluation du detecteur
#
# Exemples :
#   python src/run_live_demo.py
#   python src/run_live_demo.py --rate 1000
#   python src/run_live_demo.py --limit 6000 --no-evaluate   # test rapide
# ==================================================

SRC_DIR = Path(__file__).resolve().parent
LOG_DIR = BASE_DIR / "data" / "logs"

KAFKA_CONTAINER = "industrialguard-kafka"
KAFKA_TOPIC = "hai-events"
KAFKA_BOOTSTRAP = "localhost:9094"


def parse_args():
    parser = argparse.ArgumentParser(description="IndustrialGuard - demo temps reel")
    parser.add_argument("--rate", type=float, default=500,
                        help="messages par seconde envoyes a Kafka")
    parser.add_argument("--limit", type=int, default=None,
                        help="nombre max de messages (test rapide)")
    parser.add_argument("--idle", type=int, default=60,
                        help="secondes sans nouveau fichier avant de conclure")
    parser.add_argument("--no-evaluate", action="store_true",
                        help="ne pas lancer l'evaluation a la fin")
    return parser.parse_args()


# ---------------------------------------------------------------
# Outils
# ---------------------------------------------------------------
def run_quiet(command):
    return subprocess.run(command, capture_output=True, text=True)


def count_parquet(path: Path) -> int:
    return len(list(path.glob("part-*.parquet"))) if path.exists() else 0


def spawn(name, script, extra_args=()):
    """Lance un script Python en arriere-plan, sortie dans data/logs/<name>.log."""
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    log_path = LOG_DIR / f"{name}.log"
    log_file = open(log_path, "w", encoding="utf-8")

    process = subprocess.Popen(
        [sys.executable, str(script), *extra_args],
        cwd=BASE_DIR,
        stdout=log_file,
        stderr=subprocess.STDOUT,
        env={**os.environ, "PYTHONUNBUFFERED": "1"},
    )
    process.log_path = log_path
    process.log_file = log_file
    print(f"  demarre : {name:18s} (PID {process.pid})")
    return process


def stop(process):
    """Arrete un processus ET ses enfants (la JVM Spark sous Windows)."""
    if process.poll() is None:
        if os.name == "nt":
            subprocess.run(
                ["taskkill", "/PID", str(process.pid), "/T", "/F"],
                capture_output=True,
            )
        else:
            process.terminate()
        try:
            process.wait(timeout=30)
        except subprocess.TimeoutExpired:
            process.kill()

    log_file = getattr(process, "log_file", None)
    if log_file and not log_file.closed:
        log_file.close()


def log_tail(process, lines=15):
    try:
        text = process.log_path.read_text(encoding="utf-8", errors="replace")
    except OSError:
        return "(log illisible)"
    return "\n".join(text.splitlines()[-lines:])


def check_alive(processes):
    """Leve une erreur si un processus s'est arrete anormalement."""
    for name, process in processes.items():
        code = process.poll()
        finished_ok = name == "producer" and code == 0
        if code is not None and not finished_ok:
            raise RuntimeError(
                f"Le processus '{name}' s'est arrete (code {code}).\n"
                f"--- fin de {process.log_path} ---\n{log_tail(process)}"
            )


def wait_for(condition, timeout, description, processes):
    start = time.time()
    while not condition():
        check_alive(processes)
        if time.time() - start > timeout:
            raise TimeoutError(f"Delai depasse en attendant : {description}")
        time.sleep(2)
    print(f"  pret : {description}")


# ---------------------------------------------------------------
# Prerequis et remise a zero
# ---------------------------------------------------------------
def check_docker():
    result = run_quiet(
        ["docker", "ps", "--filter", f"name={KAFKA_CONTAINER}", "--format", "{{.Names}}"]
    )
    if KAFKA_CONTAINER not in result.stdout:
        raise SystemExit(
            f"Le conteneur Kafka '{KAFKA_CONTAINER}' ne tourne pas.\n"
            "Lancez : docker compose up -d"
        )


def check_prerequisites():
    if not PCA_MODEL_FILE.exists():
        raise SystemExit(
            "Modele PCA introuvable : lancez d'abord train_pca_residual_detector.py."
        )
    if not PCA_METADATA_FILE.exists():
        raise SystemExit(f"Metadonnees PCA introuvables : {PCA_METADATA_FILE}")

    if not SILVER_DIR.exists():
        raise SystemExit("Silver introuvable : l'evaluation en a besoin (prepare_silver.py).")

    check_docker()


def reset_state():
    folders = [
        BRONZE_DIR, FEATURES_DIR, ALERTS_DIR,
        BRONZE_CHECKPOINT_DIR, FEATURES_CHECKPOINT_DIR, ALERTS_CHECKPOINT_DIR,
    ]

    for folder in folders:
        shutil.rmtree(folder, ignore_errors=True)

    leftovers = [str(f) for f in folders if directory_has_files(f)]
    if leftovers:
        raise SystemExit(
            "Impossible de supprimer (processus Spark encore actif ?) :\n  "
            + "\n  ".join(leftovers)
        )

    LOG_DIR.mkdir(parents=True, exist_ok=True)


def reset_ingestion():
    """Recree le topic Kafka vide (un seul partition : ordre garanti)."""
    base = [
        "docker", "exec", KAFKA_CONTAINER, "/opt/kafka/bin/kafka-topics.sh",
        "--bootstrap-server", KAFKA_BOOTSTRAP,
    ]

    run_quiet(base + ["--delete", "--if-exists", "--topic", KAFKA_TOPIC])

    result = None
    for _ in range(10):
        result = run_quiet(
            base + ["--create", "--topic", KAFKA_TOPIC,
                    "--partitions", "1", "--replication-factor", "1"]
        )
        if result.returncode == 0:
            print(f"  topic Kafka recree : {KAFKA_TOPIC}")
            return
        time.sleep(3)  # la suppression de topic est asynchrone

    raise SystemExit("Impossible de recreer le topic : " + result.stderr.strip())


def start_ingestion(args):
    """Demarre Kafka -> Bronze, puis le producer."""
    processes = {}
    processes["streaming_kafka"] = spawn("streaming_kafka", SRC_DIR / "streaming_kafka.py")

    producer_args = ["--rate", str(args.rate)]
    if args.limit:
        producer_args += ["--limit", str(args.limit)]
    processes["producer"] = spawn("producer", SRC_DIR / "producer_hai.py", producer_args)

    return processes


# ---------------------------------------------------------------
# Suivi
# ---------------------------------------------------------------
def monitor(processes, idle_seconds):
    print("\n   temps | producer  | fichiers Bronze | fichiers alertes")
    print("  " + "-" * 52)

    start = time.time()
    last_counts = None
    last_change = time.time()

    while True:
        time.sleep(10)
        check_alive(processes)

        counts = (
            count_parquet(BRONZE_DIR),
            count_parquet(ALERTS_DIR),
        )
        producer_done = processes["producer"].poll() is not None

        if counts != last_counts:
            last_counts = counts
            last_change = time.time()

        print(
            f"  {int(time.time() - start):5d}s | "
            f"{'termine ' if producer_done else 'en cours'}  | "
            f"{counts[0]:15d} | {counts[1]:16d}"
        )

        if producer_done and time.time() - last_change >= idle_seconds:
            print(f"\n  Plus aucun nouveau fichier depuis {idle_seconds} s : flux ecoule.")
            return


def main():
    args = parse_args()

    print("=" * 60)
    print("INDUSTRIALGUARD - DEMO TEMPS REEL DE BOUT EN BOUT")
    print("=" * 60)

    check_prerequisites()

    print("\n1. Remise a zero")
    reset_state()
    reset_ingestion()

    processes = {}
    try:
        print("\n2. Demarrage des processus")
        processes.update(start_ingestion(args))

        wait_for(lambda: count_parquet(BRONZE_DIR) > 0, 300,
                 "premier fichier Bronze", processes)
        processes["streaming_features"] = spawn(
            "streaming_features",
            SRC_DIR / "streaming_temporal_features.py",
        )
        wait_for(lambda: count_parquet(FEATURES_DIR) > 0, 300,
                 "premier fichier de features PCA", processes)
        processes["streaming_detect"] = spawn(
            "streaming_detect", SRC_DIR / "streaming_detect.py"
        )

        print("\n3. Suivi (Ctrl+C pour arreter)")
        monitor(processes, args.idle)

    except KeyboardInterrupt:
        print("\nArret demande.")
    finally:
        print("\n4. Arret des processus")
        for process in reversed(list(processes.values())):
            stop(process)

    if not args.no_evaluate and count_parquet(ALERTS_DIR) > 0:
        print("\n5. Evaluation du detecteur\n")
        subprocess.run(
            [sys.executable, str(SRC_DIR / "evaluate_detection.py")], cwd=BASE_DIR
        )

    print("\nLogs :", LOG_DIR)


if __name__ == "__main__":
    main()
