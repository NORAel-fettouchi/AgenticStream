from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
EXPECTED = {
    "data.raw", "data.cleaned", "data.features", "events.detected",
    "agents.requests", "agents.results", "decisions",
}


def read_topics():
    lines = (ROOT / "kafka/config/topics.conf").read_text(encoding="utf-8").splitlines()
    return [line.split() for line in lines if line.strip() and not line.startswith("#")]


def test_seven_topics():
    topics = read_topics()
    assert len(topics) == 7
    assert {name for name, _, _ in topics} == EXPECTED


def test_partitions_and_replication():
    assert all((p, r) == ("3", "1") for _, p, r in read_topics())


def test_container_script_uses_lf():
    assert b"\r\n" not in (ROOT / "kafka/scripts/create-topics.sh").read_bytes()


def test_compose_is_kraft_only():
    compose = (ROOT / "docker-compose.yml").read_text(encoding="utf-8")
    assert "KAFKA_PROCESS_ROLES: broker,controller" in compose
    assert 'KAFKA_AUTO_CREATE_TOPICS_ENABLE: "false"' in compose
    assert "zookeeper" not in compose.lower()
