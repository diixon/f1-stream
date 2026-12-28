"""Delete and recreate the pipeline topics, so a demo run starts from an empty log.

Topic names come from the config, not from this script.
"""

from __future__ import annotations

import os

from confluent_kafka.admin import AdminClient, NewTopic

from f1stream.config import load_config


def main() -> None:
    config = load_config(os.environ.get("F1STREAM_CONFIG"))
    bootstrap = config.broker.bootstrap_servers
    topics = [config.topic(name) for name in ("raw", "late", "dead_letter")]
    admin = AdminClient({"bootstrap.servers": bootstrap})
    existing = set(admin.list_topics(timeout=20).topics)
    to_delete = [topic for topic in topics if topic in existing]
    if to_delete:
        for topic, future in admin.delete_topics(to_delete, operation_timeout=20).items():
            try:
                future.result(timeout=20)
            except Exception as exc:  # an already-gone topic is not a failure
                if "does not exist" not in str(exc).lower():
                    raise
    for topic, future in admin.create_topics(
        [NewTopic(name, num_partitions=config.broker.partitions, replication_factor=1) for name in topics]
    ).items():
        try:
            future.result(timeout=20)
        except Exception as exc:
            if "already exists" not in str(exc).lower():
                raise
    print(f"kafka topics reset: {', '.join(topics)}")


if __name__ == "__main__":
    main()
