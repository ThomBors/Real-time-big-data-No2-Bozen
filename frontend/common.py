#!/usr/bin/env python

import logging
from time import sleep
from confluent_kafka import OFFSET_BEGINNING, OFFSET_END
from confluent_kafka.admin import AdminClient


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


def wait_for_kafka_topics(bootstrap_servers, *topics):
    client = AdminClient({ "bootstrap.servers": bootstrap_servers })
    while True:
        existing_topics = client.list_topics().topics.keys()
        if all(topic in existing_topics for topic in topics):
            print(f"Topic(s) <{', '.join(topics)}> are present, continue", flush=True)
            return
        print(f"Topic(s) <{', '.join(topics)}> not present, waiting ...", flush=True)
        sleep(5)


