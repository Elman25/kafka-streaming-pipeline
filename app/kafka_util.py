from confluent_kafka.admin import AdminClient, NewTopic


def ensure_topic(bootstrap, topic, partitions):
    admin = AdminClient({"bootstrap.servers": bootstrap})
    for fut in admin.create_topics(
            [NewTopic(topic, num_partitions=partitions, replication_factor=1)]).values():
        try:
            fut.result()
        except Exception as e:  # noqa: BLE001
            if "TOPIC_ALREADY_EXISTS" not in str(e):
                raise
