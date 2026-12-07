from __future__ import annotations

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

import kafka  # noqa: E402
import kafka.admin  # noqa: E402
import streaming_pipeline_live as sp  # noqa: E402

REAL_ENSURE_BATCH_LEDGER_TOPIC = sp.KafkaPublisher._ensure_batch_ledger_topic


class Future:
    def __init__(self, error=None):
        self.exception = error

    def failed(self):
        return self.exception is not None


class FakeProducer:
    DEFAULT_CONFIG = kafka.KafkaProducer.DEFAULT_CONFIG
    instances = []
    fail_send = False

    def __init__(self, **options):
        self.options = options
        self.calls = []
        type(self).instances.append(self)

    def init_transactions(self):
        self.calls.append("init")

    def begin_transaction(self):
        self.calls.append("begin")

    def send(self, *args, **kwargs):
        self.calls.append("send")
        return Future(RuntimeError("send failed") if type(self).fail_send else None)

    def flush(self):
        self.calls.append("flush")

    def commit_transaction(self):
        self.calls.append("commit")

    def abort_transaction(self):
        self.calls.append("abort")

    def close(self):
        self.calls.append("close")


@pytest.fixture(autouse=True)
def fake_kafka_producer(monkeypatch):
    FakeProducer.instances = []
    FakeProducer.fail_send = False
    monkeypatch.setattr(kafka, "KafkaProducer", FakeProducer)
    monkeypatch.setattr(sp.KafkaPublisher, "_ensure_batch_ledger_topic", lambda self, bootstrap, factor: None)
    monkeypatch.setattr(sp.KafkaPublisher, "_load_published_batches", lambda self, bootstrap: {})


def test_publisher_commits_a_batch_transaction(monkeypatch):
    monkeypatch.setenv("IG_KAFKA_TRANSACTIONAL_ID", "test-live-publisher")
    publisher = sp.KafkaPublisher("localhost:9094", "predictions")
    publisher([{"message_id": "0:window", "score": 0.1, "batch_id": 1, "run": 0}])

    producer = FakeProducer.instances[0]
    assert producer.options["enable_idempotence"] is True
    assert producer.options["transactional_id"] == "test-live-publisher"
    assert producer.calls == ["init", "begin", "send", "send", "flush", "commit"]


def test_publisher_aborts_a_batch_when_a_message_fails():
    FakeProducer.fail_send = True
    publisher = sp.KafkaPublisher("localhost:9094", "predictions")

    with pytest.raises(RuntimeError, match="non confirme"):
        publisher([{"message_id": "0:window", "score": 0.1, "batch_id": 1, "run": 0}])

    assert FakeProducer.instances[0].calls == ["init", "begin", "send", "send", "flush", "abort"]


def test_publisher_does_not_republish_a_batch_with_a_committed_marker():
    messages = [{"message_id": "0:window", "score": 0.1, "batch_id": 1, "run": 0}]
    publisher = sp.KafkaPublisher("localhost:9094", "predictions")
    publisher._published_batches[1] = (len(messages), sp.fingerprint(messages))

    assert publisher.publish_batch(1, messages) is False
    assert FakeProducer.instances[0].calls == ["init"]


def test_ledger_topic_creation_waits_for_metadata(monkeypatch):
    calls = []

    class FakeAdmin:
        def __init__(self, **options):
            calls.append(("init", options))

        def list_topics(self):
            return set()

        def create_topics(self, topics, wait_for_metadata=False):
            calls.append(("create", topics, wait_for_metadata))
            return {"topics": [{"name": "predictions.batch-ledger", "error_code": 0}]}

        def close(self):
            calls.append(("close",))

    monkeypatch.setattr(kafka.admin, "KafkaAdminClient", FakeAdmin)
    monkeypatch.setattr(sp.KafkaPublisher, "_ensure_batch_ledger_topic", REAL_ENSURE_BATCH_LEDGER_TOPIC)
    publisher = sp.KafkaPublisher.__new__(sp.KafkaPublisher)
    publisher.ledger_topic = "predictions.batch-ledger"
    publisher._ensure_batch_ledger_topic("localhost:9094", 1)

    assert calls[1][0] == "create"
    assert calls[1][2] is True
    assert calls[-1] == ("close",)
