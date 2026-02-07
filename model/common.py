#!/usr/bin/env python

import logging
from time import sleep
from confluent_kafka import Producer, KafkaException, OFFSET_BEGINNING, OFFSET_END
from confluent_kafka.admin import NewTopic, AdminClient


def setup_topic(topic, bootstrap_servers="localhost:29092", num_partitions=1, replication_factor=1, num_attempts=10,max_message_bytes=1048588):

    client = AdminClient({ "bootstrap.servers": bootstrap_servers })

    template = "topic '{topic}' with {np} partitions and replication factor {rf}"
    topic_desc_new = template.format(topic=topic, np=num_partitions, rf=replication_factor)
    topic_desc_old = "none"

    for i in range(num_attempts):
        try:
            # Try to create the topic with the desired configuration (# partitions)
            # if no max_message_bytes are defined used the default from kafka (https://kafka.apache.org/documentation/#brokerconfigs_message.max.bytes)
            topics = [NewTopic(topic=topic, 
                               num_partitions=num_partitions, 
                               replication_factor=replication_factor,
                               config={"max.message.bytes": max_message_bytes})]
            futures = client.create_topics(new_topics=topics) # async operation
            futures[topic].result() # wait for operation to complete
            logging.debug(f"Created {topic_desc_new}")
            return True # signal topic created

        except KafkaException as ex:
            # The topic may already exist: check if its configuration matches the desired one
            t = client.list_topics().topics.get(topic)
            if t is not None:
                np = len(t.partitions)
                rf = len(t.partitions[0].replicas) if np > 0 else 0
                topic_desc_old = template.format(topic=t, np=np, rf=rf)
                if num_partitions == np and replication_factor == rf:
                    logging.debug(f"Found {topic_desc_new}")
                    return False # signal topic already exists

        sleep(1.0) # wait between attempts

    raise Exception(f"Expected to find/create {topic_desc_new}, found {topic_desc_old}")


def on_assign_seek(before_end=None, after_start=None):

    def on_assign_callback(consumer, partitions):

        for p in partitions:

            # Want to read from end of partition - seek_before_end
            if before_end is not None:
                p.offset = OFFSET_END     # this resolves to last offset + 1 in partition
                if before_end != 0:       # if want something after, must compute offset ourselves
                    min_partition_offset, max_partition_offset = consumer.get_watermark_offsets(p)
                    p.offset = max(min_partition_offset, max_partition_offset - before_end)

            # Want to read from start of partition + seek_after_start
            elif after_start is not None:
                p.offset = OFFSET_BEGINNING  # this resolves to first offset in partition
                if after_start != 0:         # if want something after, must compute offset ourselves
                    bounds = consumer.get_watermark_offsets(p)
                    p.offset = min(bounds[1], bounds[0] + after_start)

            logging.debug(f"Assigned {p}")  # log partition ID and offset

        consumer.assign(partitions)  # update partition assignments

    return on_assign_callback


def produce_or_block(producer: Producer, **kwargs):
    while True:
        try:
            producer.produce(**kwargs)
            break
        except BufferError:
            producer.flush(1.0)

def wait_for_kafka_topics(bootstrap_servers, *topics):
    client = AdminClient({ "bootstrap.servers": bootstrap_servers })
    while True:
        existing_topics = client.list_topics().topics.keys()
        if all(topic in existing_topics for topic in topics):
            print(f"Topic(s) <{', '.join(topics)}> are present, continue", flush=True)
            return
        print(f"Topic(s) <{', '.join(topics)}> not present, waiting ...", flush=True)
        sleep(5)


