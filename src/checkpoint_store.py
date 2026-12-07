"""IndustrialGuard - stockage DURABLE des checkpoints + ecritures atomiques.

Pourquoi ce module
------------------
Un checkpoint Spark ne vaut que s'il survit a ce qui fait tomber le job : crash du process,
redemarrage de la machine, nettoyage du depot, vidage du dossier temporaire. Ce module :

  1. choisit l'emplacement des checkpoints (option --checkpoint-root, variable
     IG_CHECKPOINT_ROOT, sinon l'ancien dossier du depot par compatibilite) ;
  2. VERIFIE qu'il est durable : refuse un dossier temporaire (/tmp, %TEMP%), previent s'il est
     dans le depot ou dans un dossier synchronise (OneDrive, Dropbox...), teste reellement
     ecriture + fsync + renommage + relecture + espace libre ;
  3. fournit les ecritures ATOMIQUES et DURABLES (fichier temporaire -> fsync -> os.replace ->
     fsync du dossier) utilisees pour l'etat du pipeline, le ledger du sink et les fichiers Parquet ;
  4. sait DEPLACER un checkpoint vers un nouvel emplacement sans le corrompre (commande `migrate`)
     ou en faire une copie verifiee (commande `backup`).

Emplacements acceptes pour la racine :
  - chemin local ou monte (D:\\IndustrialGuard\\ckpt, /var/lib/industrialguard/ckpt, lecteur reseau),
  - file:///...,
  - stockage distant (hdfs://, s3a://, abfss://, gs://...) : reserve au checkpoint SPARK de
    streaming_pipeline_live.py ; l'etat du pipeline (--state-dir) reste alors sur un disque local durable.

Utilisation en ligne de commande (pipeline ARRETE) :
  python src/checkpoint_store.py check   [--root D:\\ig\\ckpt]
  python src/checkpoint_store.py migrate --dest D:\\ig\\ckpt [--source <ancienne racine>] [--delete-source]
  python src/checkpoint_store.py backup  --dest D:\\ig\\backups
"""
from __future__ import annotations

import argparse
import fnmatch
import hashlib
import json
import os
import re
import shutil
import sys
import tempfile
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Iterable
from urllib.parse import unquote, urlparse
from urllib.request import url2pathname

SRC_DIR = Path(__file__).resolve().parent
BASE_DIR = SRC_DIR.parent
LEGACY_ROOT = BASE_DIR / "data" / "stream_checkpoint"

ENV_ROOT = "IG_CHECKPOINT_ROOT"
ENV_STATE_DIR = "IG_STATE_DIR"
ENV_REQUIRE_DURABLE = "IG_REQUIRE_DURABLE_CHECKPOINT"

REMOTE_SCHEMES = frozenset({"hdfs", "viewfs", "s3", "s3a", "s3n", "abfs", "abfss", "wasb", "wasbs", "gs", "adl"})
LIVE_PREFIX = "industrialguard_live"

_WINDOWS_DRIVE = re.compile(r"^[A-Za-z]:[\\/]")
_SCHEME = re.compile(r"^([A-Za-z][A-Za-z0-9+.-]*)://")
_SYNC_FOLDERS = ("onedrive", "dropbox", "google drive", "googledrive", "icloud", "nextcloud", "owncloud")


class CheckpointStorageError(RuntimeError):
    """Emplacement de checkpoint inutilisable ou deplacement refuse."""


# ---------------------------------------------------------------
# Emplacement
# ---------------------------------------------------------------
@dataclass(frozen=True)
class CheckpointRoot:
    location: str          # texte donne a Spark : chemin local absolu ou URI distante
    local: Path | None     # None si le stockage est distant
    source: str = "defaut"  # option | environnement | defaut

    @property
    def remote(self) -> bool:
        return self.local is None

    def child(self, name: str) -> Path | str:
        if self.local is not None:
            return self.local / name
        return f"{self.location.rstrip('/')}/{name}"


def resolve_root(value: str | os.PathLike | None = None, environ=None) -> CheckpointRoot:
    """option > variable d'environnement > ancien dossier du depot."""
    environ = os.environ if environ is None else environ
    raw = str(value).strip() if value else ""
    source = "option"
    if not raw:
        raw, source = environ.get(ENV_ROOT, "").strip(), "environnement"
    if not raw:
        return CheckpointRoot(str(LEGACY_ROOT), LEGACY_ROOT, "defaut")

    scheme = _SCHEME.match(raw)
    if scheme and not _WINDOWS_DRIVE.match(raw):
        name = scheme.group(1).lower()
        if name == "file":
            path = Path(url2pathname(unquote(urlparse(raw).path))).resolve()
            return CheckpointRoot(str(path), path, source)
        if name in REMOTE_SCHEMES:
            return CheckpointRoot(raw.rstrip("/"), None, source)
        raise CheckpointStorageError(
            f"Schema de stockage non pris en charge : {name}:// (acceptes : file, "
            f"{', '.join(sorted(REMOTE_SCHEMES))}).")

    path = Path(os.path.expandvars(os.path.expanduser(raw))).resolve()
    return CheckpointRoot(str(path), path, source)


def stream_checkpoint_dir(name: str) -> Path:
    """Dossier de checkpoint d'un script Spark qui travaille sur disque local (chaine live par etapes)."""
    root = resolve_root()
    if root.remote:
        raise CheckpointStorageError(
            f"{ENV_ROOT}={root.location} est un stockage distant : seul streaming_pipeline_live.py "
            "le gere. Pointez cette variable vers un dossier local ou monte pour ce script.")
    return root.local / name


# ---------------------------------------------------------------
# Durabilite
# ---------------------------------------------------------------
@dataclass
class DurabilityReport:
    level: str = "persistent"  # replicated | persistent | volatile
    problems: list[str] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return not self.problems


def _is_under(path: Path, parent: Path) -> bool:
    return path == parent or parent in path.parents


def volatile_roots() -> list[Path]:
    roots = {Path(tempfile.gettempdir())}
    for name in ("TMP", "TEMP", "TMPDIR"):
        if os.environ.get(name):
            roots.add(Path(os.environ[name]))
    if os.name != "nt":
        roots |= {Path("/tmp"), Path("/dev/shm"), Path("/run")}
    return [r.resolve() for r in roots]


def assess_local_path(path: Path, project_dir: Path = BASE_DIR, volatile: Iterable[Path] | None = None):
    """-> (niveau, problemes, avertissements) pour un dossier local."""
    path = path.resolve()
    problems: list[str] = []
    warnings: list[str] = []
    level = "persistent"

    for tmp in (volatile_roots() if volatile is None else [Path(v).resolve() for v in volatile]):
        if _is_under(path, tmp):
            level = "volatile"
            problems.append(f"{path} est dans un dossier temporaire ({tmp}) : efface au redemarrage ou par le nettoyage.")
            break

    if _is_under(path, project_dir.resolve()):
        warnings.append(f"{path} est dans le depot : reset_live.ps1, git clean ou la suppression du projet l'effacent.")
    if any(part.lower().startswith(_SYNC_FOLDERS) for part in path.parts):
        warnings.append(f"{path} est dans un dossier synchronise (OneDrive/Dropbox...) : le client de synchro "
                        "peut verrouiller ou renommer les fichiers du checkpoint. Choisissez un dossier non synchronise.")
    if level == "persistent":
        warnings.append("Disque local sans replication : prevoyez une sauvegarde reguliere "
                        "(python src/checkpoint_store.py backup) ou un volume replique.")
    return level, problems, warnings


def assess_durability(root: CheckpointRoot, *local_dirs: Path, project_dir: Path = BASE_DIR,
                      volatile: Iterable[Path] | None = None) -> DurabilityReport:
    """Evalue la racine du checkpoint Spark et les dossiers locaux associes (etat, ledger)."""
    report = DurabilityReport(level="replicated" if root.remote else "persistent")
    rank = {"replicated": 0, "persistent": 1, "volatile": 2}

    if root.remote:
        report.warnings.append(f"Stockage distant {root.location} : durabilite et atomicite des renommages "
                               "assurees par le service (a verifier pour S3 : preferez un committer adapte).")
    candidates = list(local_dirs) if root.remote else [root.local, *local_dirs]
    for directory in candidates:
        level, problems, warnings = assess_local_path(Path(directory), project_dir, volatile)
        if rank[level] > rank[report.level]:
            report.level = level
        report.problems += problems
        report.warnings += [w for w in warnings if w not in report.warnings]
    return report


def require_durable_requested(cli_flag: bool = False, environ=None) -> bool:
    environ = os.environ if environ is None else environ
    return bool(cli_flag) or environ.get(ENV_REQUIRE_DURABLE, "").strip().lower() in ("1", "true", "yes", "oui")


# ---------------------------------------------------------------
# Ecritures atomiques et durables
# ---------------------------------------------------------------
def fsync_path(path: Path) -> None:
    with open(path, "rb+") as handle:
        os.fsync(handle.fileno())


def fsync_dir(path: Path) -> None:
    if os.name == "nt":  # Windows : pas de fsync de dossier ; NTFS journalise les renommages
        return
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def replace_durably(temp: Path, final: Path, retries: int = 5) -> None:
    """fsync(temp) -> os.replace -> fsync(dossier). Reessaie si Windows verrouille la cible (lecteur ouvert)."""
    fsync_path(temp)
    for attempt in range(retries):
        try:
            os.replace(temp, final)
            break
        except PermissionError:
            if attempt == retries - 1:
                raise
            time.sleep(0.2 * (attempt + 1))
    fsync_dir(final.parent)


def atomic_write_bytes(path: Path, data: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    with open(temp, "wb") as handle:
        handle.write(data)
        handle.flush()
        os.fsync(handle.fileno())
    replace_durably(temp, path)


def atomic_write_json(path: Path, payload) -> None:
    atomic_write_bytes(path, json.dumps(payload, indent=2, sort_keys=True, default=str).encode("utf-8"))


def remove_leftovers(directory: Path, pattern: str = ".*.tmp") -> int:
    """Supprime les fichiers temporaires laisses par un crash (ex. .part-000012.tmp). -> nombre supprime."""
    if not directory.exists():
        return 0
    removed = 0
    for path in directory.rglob("*"):
        if path.is_file() and fnmatch.fnmatch(path.name, pattern):
            try:
                path.unlink()
                removed += 1
            except OSError:
                pass
    return removed


def probe_directory(path: Path, min_free_mb: int = 500) -> list[str]:
    """Teste ecriture + fsync + renommage + relecture + espace libre. Leve CheckpointStorageError si inutilisable."""
    try:
        path.mkdir(parents=True, exist_ok=True)
        probe = path / f".probe-{os.getpid()}-{time.time_ns()}"
        atomic_write_bytes(probe, b"industrialguard")
        content = probe.read_bytes()
        probe.unlink()
        if content != b"industrialguard":
            raise OSError("la relecture differe de l'ecriture")
    except OSError as exc:
        raise CheckpointStorageError(f"Dossier inutilisable pour un checkpoint : {path} ({exc})") from exc
    free_mb = shutil.disk_usage(path).free // 1024**2
    return [f"Espace libre faible sur {path} : {free_mb} Mo."] if free_mb < min_free_mb else []


# ---------------------------------------------------------------
# Coherence checkpoint Spark <-> etat du pipeline
# ---------------------------------------------------------------
def local_listing(location: str) -> list[str]:
    path = Path(location)
    return sorted(p.name for p in path.iterdir()) if path.is_dir() else []


def checkpoint_status(listing, location: str) -> tuple[bool, bool]:
    """(le checkpoint existe, au moins un lot est valide) ; `listing(dossier) -> [noms]`."""
    entries = listing(location)
    base = str(location).rstrip("/").rstrip("\\")
    committed = "commits" in entries and bool(listing(base + "/commits"))
    return bool(entries), committed


def check_resume_consistency(checkpoint_exists: bool, checkpoint_committed: bool, state_exists: bool,
                             checkpoint: str, state: str) -> str | None:
    """Leve RuntimeError si checkpoint et etat divergent ; retourne une note s'il faut seulement informer.

    - lots valides mais pas d'etat  -> etat perdu : impossible de reprendre sans trou ;
    - etat mais pas de checkpoint   -> Spark repartirait du debut alors que l'etat dit 'lot N fait' ;
    - checkpoint sans lot valide    -> crash pendant le TOUT PREMIER lot : on peut le rejouer sans rien perdre.
    """
    if state_exists and not checkpoint_exists:
        raise RuntimeError(
            "Etat incoherent : l'etat du pipeline existe mais le checkpoint Spark est absent.\n"
            f"  Checkpoint : {checkpoint}\n  Etat       : {state}\n"
            "Restaurez le checkpoint (sauvegarde / migrate) ou lancez .\\reset_live.ps1 pour repartir de zero.")
    if checkpoint_committed and not state_exists:
        raise RuntimeError(
            "Etat incoherent : le checkpoint Spark contient des lots valides mais l'etat du pipeline est absent.\n"
            f"  Checkpoint : {checkpoint}\n  Etat       : {state}\n"
            "Restaurez l'etat (sauvegarde / migrate) ou lancez .\\reset_live.ps1 pour repartir de zero.")
    if checkpoint_exists and not checkpoint_committed and not state_exists:
        return "checkpoint sans lot valide : le premier lot sera rejoue"
    return None


# ---------------------------------------------------------------
# Deplacement / sauvegarde verifies
# ---------------------------------------------------------------
def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for block in iter(lambda: handle.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def tree_digest(root: Path) -> dict[str, tuple[int, str]]:
    return {p.relative_to(root).as_posix(): (p.stat().st_size, _sha256(p))
            for p in sorted(root.rglob("*")) if p.is_file()}


def copy_verified(source: Path, dest: Path, prefix: str = LIVE_PREFIX) -> dict:
    """Copie les dossiers `prefix*` de source vers dest, puis compare taille + SHA-256 de chaque fichier."""
    if not source.is_dir():
        raise CheckpointStorageError(f"Source introuvable : {source}")
    names = sorted(p.name for p in source.iterdir() if p.is_dir() and p.name.startswith(prefix))
    if not names:
        raise CheckpointStorageError(f"Aucun dossier '{prefix}*' dans {source} : rien a copier.")
    clash = [n for n in names if (dest / n).exists()]
    if clash:
        raise CheckpointStorageError(f"Destination non vide ({', '.join(clash)} existe deja dans {dest}) : "
                                     "refus de melanger deux checkpoints.")
    probe_directory(dest)
    files = total = 0
    for name in names:
        shutil.copytree(source / name, dest / name)
        before, after = tree_digest(source / name), tree_digest(dest / name)
        if before != after:
            shutil.rmtree(dest / name, ignore_errors=True)
            raise CheckpointStorageError(f"Copie de {name} non conforme a la source (fichiers differents) : abandon, "
                                         "la source est intacte.")
        files += len(after)
        total += sum(size for size, _ in after.values())
    return {"names": names, "files": files, "bytes": total}


def migrate(source: Path, dest: Path, delete_source: bool = False, prefix: str = LIVE_PREFIX) -> dict:
    """Deplace les checkpoints (Spark + etat + ledger). Le pipeline doit etre ARRETE."""
    summary = copy_verified(source, dest, prefix)
    marker = {"from": str(source), "at": time.strftime("%Y-%m-%dT%H:%M:%S%z"), **summary}
    atomic_write_json(dest / "MIGRATION.json", marker)
    if delete_source:
        for name in summary["names"]:
            shutil.rmtree(source / name)
    return marker


def backup(source: Path, dest: Path, prefix: str = LIVE_PREFIX) -> dict:
    target = dest / time.strftime("backup-%Y%m%d-%H%M%S")
    summary = copy_verified(source, target, prefix)
    atomic_write_json(target / "BACKUP.json", {"from": str(source), **summary})
    return {"path": str(target), **summary}


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="IndustrialGuard - stockage durable des checkpoints")
    sub = parser.add_subparsers(dest="command", required=True)

    check = sub.add_parser("check", help="evalue la durabilite de la racine courante")
    check.add_argument("--root")
    check.add_argument("--state-dir")

    move = sub.add_parser("migrate", help="deplace les checkpoints vers un nouvel emplacement (pipeline arrete)")
    move.add_argument("--source", default=str(LEGACY_ROOT))
    move.add_argument("--dest", required=True)
    move.add_argument("--delete-source", action="store_true")

    save = sub.add_parser("backup", help="copie verifiee des checkpoints (pipeline arrete)")
    save.add_argument("--source")
    save.add_argument("--dest", required=True)

    args = parser.parse_args(argv)
    try:
        if args.command == "check":
            root = resolve_root(args.root)
            extra = [Path(args.state_dir)] if args.state_dir else []
            report = assess_durability(root, *extra)
            print(f"Racine  : {root.location} (source : {root.source})")
            print(f"Niveau  : {report.level}")
            for text in report.problems:
                print(f"  PROBLEME     : {text}")
            for text in report.warnings:
                print(f"  avertissement: {text}")
            if root.local is not None:
                for text in probe_directory(root.local):
                    print(f"  avertissement: {text}")
                print("  ecriture/fsync/renommage : OK")
            return 0 if report.ok else 1
        if args.command == "migrate":
            result = migrate(Path(args.source), Path(args.dest), args.delete_source)
        else:
            source = Path(args.source) if args.source else (resolve_root().local or LEGACY_ROOT)
            result = backup(source, Path(args.dest))
        print(json.dumps(result, indent=2))
        if args.command == "migrate":
            print(f"\nProchaine etape : definir {ENV_ROOT}={args.dest} puis relancer le pipeline.")
        return 0
    except CheckpointStorageError as exc:
        print(f"ERREUR : {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
