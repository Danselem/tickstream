"""Kafka consumer factory. Offsets are committed manually — only after Iceberg writes."""

from confluent_kafka import Consumer

from pipeline.common.config import Settings


def build_consumer(
    settings: Settings, *, topic: str | None = None, group: str | None = None
) -> Consumer:
    """At-least-once consumer: no auto-commit, earliest on first start.

    max.poll.interval.ms is 15 min (not the 5 min default): big backlog batches +
    S3 retry storms must fit inside the poll window or the group thrashes (Oct
    2026). The window length does not count — the loop keeps polling while it
    fills — but a 50k-row flush, its retries and the commit do.

    cooperative-sticky (ADR-015): with 3 replicas the group rebalances on deploys
    and scale changes. The cooperative protocol keeps a replica's non-revoked
    partitions during a reassignment, so a waking consumer replays fewer records.
    The consumer also flushes + commits on revoke (see consumer.run) so the old
    owner's in-flight window is committed before the new owner takes over.
    """
    return Consumer(
        {
            "bootstrap.servers": settings.kafka_bootstrap,
            "group.id": group or settings.consumer_group,
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
            "max.poll.interval.ms": 900_000,
            "partition.assignment.strategy": "cooperative-sticky",
            "client.id": f"tickstream-{(group or settings.consumer_group)}",
        }
    )
