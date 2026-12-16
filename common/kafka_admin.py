import time
from kafka.admin import KafkaAdminClient, NewTopic
from common.config import KAFKA


def reset_topic(topic, partitions=3):
    """Delete and recreate a topic so a run starts from an empty log."""
    adm = KafkaAdminClient(bootstrap_servers=KAFKA)
    if topic in adm.list_topics():
        adm.delete_topics([topic])
        for _ in range(30):
            if topic not in adm.list_topics():
                break
            time.sleep(1)
        time.sleep(2)
    adm.create_topics([NewTopic(topic, num_partitions=partitions, replication_factor=1)])
    adm.close()
