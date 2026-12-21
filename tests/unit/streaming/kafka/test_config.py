from __future__ import annotations

from pathlib import Path

import pytest

from loom.core.config import ConfigError
from loom.streaming.kafka import KafkaSettings, load_kafka_settings

pytestmark = pytest.mark.kafka


class TestLoadKafkaSettings:
    def test_load_kafka_settings_uses_core_config_section(self, tmp_path: Path) -> None:
        path = tmp_path / "loom.yaml"
        path.write_text(
            """
kafka:
  producer:
    brokers:
      - localhost:9092
    client_id: orders-producer
    extra:
      linger.ms: 5
  consumer:
    brokers:
      - localhost:9092
    group_id: orders
    delivery: at_most_once
    topics:
      - orders.in
    auto_offset_reset: latest
    """.lstrip(),
            encoding="utf-8",
        )

        settings = load_kafka_settings(str(path))

        assert isinstance(settings, KafkaSettings)
        assert settings.producer is not None
        assert settings.producer.brokers == ("localhost:9092",)
        assert settings.producer.client_id == "orders-producer"
        assert settings.producer.extra == {"linger.ms": 5}
        assert settings.consumer is not None
        assert settings.consumer.group_id == "orders"
        assert settings.consumer.topics == ("orders.in",)
        assert settings.consumer.auto_offset_reset == "latest"
        assert settings.producers == {}
        assert settings.consumers == {}

    def test_load_kafka_settings_allows_nested_section_name(self, tmp_path: Path) -> None:
        path = tmp_path / "loom.yaml"
        path.write_text(
            """
streaming:
  kafka:
    producer:
      brokers:
        - kafka:9092
    """.lstrip(),
            encoding="utf-8",
        )

        settings = load_kafka_settings(str(path), section_name="streaming.kafka")

        assert settings.producer is not None
        assert settings.producer.brokers == ("kafka:9092",)
        assert settings.consumer is None

    def test_a_given_config_directory_layers_its_environment_overlay(
        self, staging_config_dir: Path
    ) -> None:
        settings = load_kafka_settings(str(staging_config_dir))

        assert settings.producer is not None
        assert settings.producer.brokers == ("kafka:9092",)

    def test_with_no_file_the_default_config_directory_is_read(
        self, staging_config_dir: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("LOOM_CONFIG_DIR", str(staging_config_dir))

        settings = load_kafka_settings()

        assert settings.producer is not None
        assert settings.producer.brokers == ("kafka:9092",)

    def test_a_file_secret_in_the_extra_options_reaches_the_driver(self, tmp_path: Path) -> None:
        password_file = tmp_path / "password.txt"
        password_file.write_text("kafka-password", encoding="utf-8")
        path = tmp_path / "loom.yaml"
        path.write_text(
            f"secrets:\n  sasl: {{file: {password_file}}}\n"
            "kafka:\n  producer:\n    brokers: [kafka:9092]\n"
            '    extra:\n      sasl.password: "${secrets:sasl}"\n',
            encoding="utf-8",
        )

        settings = load_kafka_settings(str(path))

        assert settings.producer is not None
        assert settings.producer.extra.reveal() == {"sasl.password": "kafka-password"}

    def test_a_secret_read_into_the_brokers_is_refused(self, tmp_path: Path) -> None:
        path = tmp_path / "loom.yaml"
        path.write_text(
            "secrets:\n  broker: {value: kafka:9092}\n"
            'kafka:\n  producer:\n    brokers: ["${secrets:broker}"]\n',
            encoding="utf-8",
        )

        with pytest.raises(ConfigError, match=r"kafka\.producer\.brokers\.0 reads secret 'broker'"):
            load_kafka_settings(str(path))

    def test_load_kafka_settings_supports_named_overrides(self, tmp_path: Path) -> None:
        path = tmp_path / "loom.yaml"
        path.write_text(
            """
kafka:
  producer:
    brokers:
      - default:9092
  consumer:
    brokers:
      - default:9092
    group_id: default-group
    delivery: at_most_once
    topics:
      - default.topic

  producers:
    validated-orders:
      brokers:
        - writer:9092
      client_id: validated-writer
      topic: orders.validated.v1

  consumers:
    orders-input:
      brokers:
        - reader:9092
      group_id: orders-reader
      delivery: at_most_once
      topics:
        - orders.raw.v1
    """.lstrip(),
            encoding="utf-8",
        )

        settings = load_kafka_settings(str(path))

        assert settings.producer_for("missing").brokers == ("default:9092",)
        assert settings.consumer_for("missing").group_id == "default-group"
        assert settings.producer_for("validated-orders").brokers == ("writer:9092",)
        assert settings.producer_for("validated-orders").topic == "orders.validated.v1"
        assert settings.consumer_for("orders-input").brokers == ("reader:9092",)
        assert settings.consumer_for("orders-input").topics == ("orders.raw.v1",)
