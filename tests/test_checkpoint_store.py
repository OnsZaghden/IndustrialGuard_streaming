from __future__ import annotations

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

import checkpoint_store as cs  # noqa: E402


def test_default_root_keeps_the_legacy_location():
    root = cs.resolve_root(environ={})
    assert root.local == cs.LEGACY_ROOT and root.source == "defaut" and not root.remote


def test_option_beats_environment(tmp_path):
    root = cs.resolve_root(str(tmp_path / "a"), {cs.ENV_ROOT: str(tmp_path / "b")})
    assert root.local == (tmp_path / "a").resolve() and root.source == "option"
    assert cs.resolve_root(environ={cs.ENV_ROOT: str(tmp_path / "b")}).source == "environnement"


@pytest.mark.parametrize("uri", ["hdfs://nn:8020/ig", "s3a://bucket/ig/", "abfss://c@acc.dfs.core.windows.net/ig"])
def test_remote_roots_are_recognised(uri):
    root = cs.resolve_root(uri)
    assert root.remote and root.child("x") == uri.rstrip("/") + "/x"


def test_unknown_scheme_and_remote_for_local_scripts(monkeypatch):
    with pytest.raises(cs.CheckpointStorageError):
        cs.resolve_root("ftp://host/x")
    monkeypatch.setenv(cs.ENV_ROOT, "s3a://b/ig")
    with pytest.raises(cs.CheckpointStorageError):
        cs.stream_checkpoint_dir("industrialguard_live_bronze")


def test_windows_drive_is_not_taken_for_a_scheme():
    assert not cs.resolve_root("D:\\IndustrialGuard\\ckpt").remote


def test_temp_folder_is_volatile_and_project_folder_only_warns(tmp_path):
    root = cs.resolve_root(str(tmp_path))
    report = cs.assess_durability(root)  # pytest tmp_path est sous /tmp
    assert report.level == "volatile" and not report.ok

    durable = tmp_path / "durable"
    report = cs.assess_durability(cs.resolve_root(str(durable)), volatile=[tmp_path / "elsewhere"],
                                  project_dir=tmp_path / "other")
    assert report.ok and report.level == "persistent" and any("replication" in w for w in report.warnings)

    inside = cs.assess_durability(cs.resolve_root(str(durable)), volatile=[], project_dir=tmp_path)
    assert any("depot" in w for w in inside.warnings)


def test_synced_folder_is_flagged(tmp_path):
    folder = tmp_path / "OneDrive" / "ckpt"
    assert any("synchronise" in w for w in cs.assess_local_path(folder, tmp_path / "p", [])[2])


def test_remote_root_is_replicated_but_local_state_is_still_checked(tmp_path):
    report = cs.assess_durability(cs.resolve_root("hdfs://nn/ig"), tmp_path / "state")
    assert report.level == "volatile"  # l'etat local est sous /tmp
    ok = cs.assess_durability(cs.resolve_root("hdfs://nn/ig"), tmp_path / "state", volatile=[])
    assert ok.level == "persistent" and ok.ok  # maillon le plus faible : l'etat local
    assert cs.assess_durability(cs.resolve_root("hdfs://nn/ig")).level == "replicated"


def test_probe_writes_fsyncs_and_cleans_up(tmp_path):
    assert cs.probe_directory(tmp_path / "new" / "dir", min_free_mb=0) == []
    assert not list((tmp_path / "new" / "dir").iterdir())
    blocker = tmp_path / "file"
    blocker.write_text("x")
    with pytest.raises(cs.CheckpointStorageError):
        cs.probe_directory(blocker / "sub")


def test_atomic_write_never_exposes_a_partial_file(tmp_path):
    target = tmp_path / "state.bin"
    cs.atomic_write_bytes(target, b"old")
    cs.atomic_write_bytes(target, b"new")
    assert target.read_bytes() == b"new" and not list(tmp_path.glob(".*.tmp"))


def test_remove_leftovers(tmp_path):
    (tmp_path / "d").mkdir()
    (tmp_path / "d" / ".part-000001.tmp").write_text("x")
    (tmp_path / "d" / "part-000001.parquet").write_text("x")
    assert cs.remove_leftovers(tmp_path) == 1 and (tmp_path / "d" / "part-000001.parquet").exists()


def _make_checkpoint(root: Path):
    for name in ("industrialguard_live_pipeline", "industrialguard_live_pipeline_state"):
        (root / name / "commits").mkdir(parents=True)
        (root / name / "commits" / "0").write_text(name)
    (root / "hai_test1_other").mkdir()


def test_migrate_copies_verifies_and_keeps_the_old_chain_untouched(tmp_path):
    src, dst = tmp_path / "src", tmp_path / "dst"
    _make_checkpoint(src)
    result = cs.migrate(src, dst, delete_source=True)
    assert result["names"] == ["industrialguard_live_pipeline", "industrialguard_live_pipeline_state"]
    assert (dst / "industrialguard_live_pipeline" / "commits" / "0").read_text() == "industrialguard_live_pipeline"
    assert (dst / "MIGRATION.json").exists()
    assert not (src / "industrialguard_live_pipeline").exists() and (src / "hai_test1_other").exists()


def test_migrate_refuses_to_mix_and_backup_is_timestamped(tmp_path):
    src, dst = tmp_path / "src", tmp_path / "dst"
    _make_checkpoint(src)
    _make_checkpoint(dst)
    with pytest.raises(cs.CheckpointStorageError):
        cs.migrate(src, dst)
    saved = cs.backup(src, tmp_path / "bk")
    assert Path(saved["path"]).name.startswith("backup-") and saved["files"] == 2


def test_cli_check_reports_volatile(tmp_path, capsys):
    assert cs.main(["check", "--root", str(tmp_path)]) == 1
    assert "PROBLEME" in capsys.readouterr().out
