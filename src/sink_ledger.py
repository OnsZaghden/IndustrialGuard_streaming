"""IndustrialGuard - ledger du sink pour eviter les doubles publications Kafka apres un crash.

Probleme
--------
`foreachBatch` donne une garantie AU MOINS UNE FOIS : si le process tombe apres l'envoi des
predictions mais avant la validation du lot, Spark rejoue le lot. Le sink Parquet n'en souffre pas
(un lot = un fichier au nom deterministe, le rejeu l'ecrase), mais Kafka est un journal en ajout :
sans protection, les predictions du lot rejoue seraient publiees en double.

Solution
--------
Un marqueur compactable dans Kafka est valide dans la MEME transaction que toutes les predictions.
Un fichier local `batch-<id>.json` est ensuite ecrit atomiquement et durablement comme index rapide :

    1. ecrire les fichiers Parquet du lot          (idempotent : meme nom, meme contenu)
    2. publier predictions + marqueur Kafka        (une transaction atomique)
    3. ecrire le ledger local du lot                <- ce module
    4. sauvegarder l'etat du pipeline              (point de validation du lot)

Au rejeu, le ledger local est consulte d'abord, puis le marqueur Kafka. Cela couvre aussi le crash
apres le commit Kafka et avant l'ecriture du ledger local. Un lot deja valide avec un contenu
different est refuse plutot que republie. Les `message_id` stables restent une protection cote lecteur.

Les deux ledgers memorisent une empreinte du contenu : si un lot rejoue produit autre chose
(ex. modele remplace entre le crash et le redemarrage), l'ecart est detecte et signale.
"""
from __future__ import annotations

import hashlib
import json
import time
from pathlib import Path

from checkpoint_store import atomic_write_json


def fingerprint(messages: list[dict]) -> str:
    """Empreinte du lot : identifiants + scores, dans l'ordre."""
    digest = hashlib.sha256()
    for message in messages:
        digest.update(f"{message['message_id']}|{message['score']}\n".encode("utf-8"))
    return digest.hexdigest()


class BatchLedger:
    def __init__(self, directory: Path, keep: int = 5000):
        self.directory = Path(directory)
        self.keep = keep

    def _path(self, batch_id: int) -> Path:
        return self.directory / f"batch-{batch_id:012d}.json"

    def get(self, batch_id: int) -> dict | None:
        path = self._path(batch_id)
        if not path.exists():
            return None
        try:
            return json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError):  # ecriture atomique : ne devrait jamais arriver ; on republie plutot que de perdre
            return None

    def is_published(self, batch_id: int) -> bool:
        return self.get(batch_id) is not None

    def mark_published(self, batch_id: int, messages: list[dict], run: int) -> dict:
        entry = {
            "batch_id": int(batch_id),
            "run": int(run),
            "count": len(messages),
            "first_message_id": messages[0]["message_id"] if messages else None,
            "last_message_id": messages[-1]["message_id"] if messages else None,
            "fingerprint": fingerprint(messages),
            "published_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
        }
        atomic_write_json(self._path(batch_id), entry)
        return entry

    def prune(self, current_batch_id: int) -> int:
        """Garde les `keep` derniers lots : un lot plus ancien ne sera jamais rejoue par Spark."""
        if not self.directory.exists():
            return 0
        limit = current_batch_id - self.keep
        removed = 0
        for path in self.directory.glob("batch-*.json"):
            try:
                if int(path.stem.split("-")[1]) <= limit:
                    path.unlink()
                    removed += 1
            except (ValueError, OSError):
                continue
        return removed
