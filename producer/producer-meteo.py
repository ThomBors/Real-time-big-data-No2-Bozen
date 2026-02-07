#!/usr/bin/env python

import sys
import logging
from json import loads, dumps
from argparse import ArgumentParser
from confluent_kafka import Producer
from common import setup_topic
import requests
from datetime import timedelta,datetime
from time import sleep

def main():

    # Parse command line options (call program with --help to see supported options)
    parser = ArgumentParser(description='Kafka producer for Wikipedia edits (via EventStream)')
    parser.add_argument('--bootstrap-servers', default='localhost:29092', help='bootstrap servers', type=str)
    parser.add_argument('--topic', default='Meteo', help='topic name', type=str)
    parser.add_argument('--num-partitions', default=1, help='# partitions', type=int)
    parser.add_argument('--fetch_days', default=30, help='# days to fetch', type=int)
    parser.add_argument('--replication-factor', default=1, help='replication factor', type=int)
    parser.add_argument('--dry-run', help='send to stdout instead of Kafka (try feeding output to jq)', action='store_true')
    parser.add_argument("--log-level", dest="log_level", default="debug", type=str, help="log level (debug*|info|warn|error|fatal|critical, *=default")
    args = parser.parse_args()

    # Configure logging (log to stdout if it is a terminal, otherwise stderr so to allow feeding messages to downstream program with --dry-run)
    logging.basicConfig(
        level=logging.getLevelName(args.log_level.upper()),
        format="%(asctime)s [%(threadName)s] (%(levelname).1s) %(message)s",
        stream=sys.stdout if sys.stdout.isatty() else sys.stderr)

    # setup topic and create Kafka Producer
    producer = None
    if not args.dry_run:
        setup_topic(args.topic, 
                    bootstrap_servers=args.bootstrap_servers,
                    num_partitions=args.num_partitions, 
                    replication_factor=args.replication_factor,
                    retention_ms = args.fetch_days * 24 * 3600 * 1000 #retention of data 
                    )
        
        producer = Producer({
            "bootstrap.servers": args.bootstrap_servers,
            "compression.type": "gzip",
            "acks": "0",  # happily drop messages if cluster not available (reasonable here)
            "linger.ms": "250", # allow some batching
        })

    try:
        # load all envioromental data stations available in the Bozen city area, there is only one
        # load last availabe data
        EnvStation = requests.get("https://mobility.api.opendatahub.com/v2/flat%2Cnode/MeteoStation/atmospheric-pressure-reduced%2Cair-temperature%2Cair-humidity%2Cwind-speed/latest?limit=-1&offset=0&where=and%28scoordinate.bbi.%2811.298007%2C46.505227%2C11.399115%2C46.453806%2C4326%29%2Cmperiod.eq.600%29&shownull=false&distinct=true&timezone=UTC")
        EnvStation = EnvStation.json()
        laste_date = EnvStation['data'][0]['mvalidtime']
        laste_date = datetime.strptime(laste_date, '%Y-%m-%d %H:%M:%S.%f%z')
        logging.info("laste date retrived")

        # fetch data 
        fetched_observations = send_fetch_request(args,laste_date)
        logging.info("prepare fetch data")
        fetched_observations,retrived_date = fetch_to_minutes(fetched_observations)

        #prducer send message for fetch data
        for i in retrived_date: 
            m = msg_modification(fetched_observations[i])
            producer_MeteoStat(args,m,producer) 
        
        # stream of data from latests date available
        while True:
            msg_recived = requests.get("https://mobility.api.opendatahub.com/v2/flat%2Cnode/MeteoStation/atmospheric-pressure-reduced%2Cair-temperature%2Cair-humidity%2Cwind-speed/latest?limit=-1&offset=0&where=and%28scoordinate.bbi.%2811.298007%2C46.505227%2C11.399115%2C46.453806%2C4326%29%2Cmperiod.eq.600%29&shownull=false&distinct=true&timezone=UTC")
            msg_recived = msg_recived.json()
            msg_recived,date_recived=fetch_to_minutes(msg_recived)
            logging.info(date_recived)
            for i in date_recived: 
                msg_update = msg_modification(msg_recived[i])
                producer_MeteoStat(args,msg_update,producer)

            sleep(60)

    except KeyboardInterrupt:
        # Handle CTRL-C / SIGINT
        logging.info("Stopping")

    finally:
        # emit pending messages
        if not args.dry_run: producer.flush(3.0)



def send_fetch_request(args,date):
    """
    This function request one date as entry and from that date fetch data 
    of observation until one hours previuse the latest date.

    the paraeters for the request of the data are:

    - station type: MeteoStation
    - mtype: Atmospheric-pressure-reduced, air-temperature, air-humidity, wind-speed
    - from: date minus one hours
    - to: date minus number of days to fetch
    - where: square area((11.298007,46.505227)-(11.399115,46.453806), crs=4326)

    return one dictionarey, the argument 'data' is a list on which each 
    element is a dictionrary for date and station.
    """
    date0 = str(date).replace(" ",'T').replace(":",'%3A')
    date1 = date - timedelta(minutes=10*6*24*args.fetch_days)
    date1 = str(date1).replace(" ",'T').replace(":",'%3A')
    msg_long = requests.get("https://mobility.api.opendatahub.com/v2/flat%2Cnode/MeteoStation/atmospheric-pressure-reduced%2Cair-temperature%2Cair-humidity%2Cwind-speed/"+date1+"/"+date0+"?limit=-1&offset=0&where=and%28scoordinate.bbi.%2811.298007%2C46.505227%2C11.399115%2C46.453806%2C4326%29%2Cmperiod.eq.600%29&shownull=false&distinct=true&timezone=UTC")
    msg_long = msg_long.json()
    return msg_long

def fetch_to_minutes(fetched_observations):
    """
    This function reorder the data from the latest observation to the oldest one and raggrup the data for date.

    inputs: 
    - fetched_observations: dictionray result from Open Data Hub

    output:
    - minute_msgs: dictionary in which each element is index by the date time of 
        the observation and contains a list of dictionary, each of which refers to a station

    - retived_date: list of date for which there are observation, form the oldest to the newes (old, ... , new)

    """
    minute_msgs = {}
    retrived_date = []
    station_name =[]
    for o in fetched_observations['data']:
        date_next = datetime.strptime(o['mvalidtime'], '%Y-%m-%d %H:%M:%S.%f%z')
        station = o['scode']
        if date_next not in retrived_date:
            retrived_date.append(date_next)
        if station not in station_name:
            station_name.append(station)

    for d in retrived_date:
        for s in station_name:
            minute_msg = {s : []}
        minute_msgs[d] = minute_msg

    for o in fetched_observations['data']: # 17280 iterations
        dt = datetime.strptime(o['mvalidtime'], '%Y-%m-%d %H:%M:%S.%f%z')
        minute_msg = minute_msgs.get(dt)
        if minute_msg != None:
            minute_msg[o['scode']].append(o)

    # esure order of retrived date
    retrived_date.sort()
    
    return minute_msgs,retrived_date



def msg_modification(msg_recived):
    """
    This function is use to create the final message to send to kafka

    input:
    - msg_recived: data strcuture from which retrive data of the authorized envioromental station, value for hours.

    output:
    - msg: data structure for each hours of observation, dictionary for each station.

    """
    msg={}
    msg['MeteoStation'] = {}
    for i in msg_recived:
        msg['MeteoStation'] = {
            i+'_xcord' : msg_recived[i][0]['scoordinate']['x'],
            i+'_ycord' : msg_recived[i][0]['scoordinate']['y'],
            'timestamp' : msg_recived[i][0]['mvalidtime']
            }
        for v in msg_recived[i]:
            msg['MeteoStation'].update({i+"_"+v['tname'].replace('-','_') : v['mvalue']})
    return msg

def producer_MeteoStat(args,msg,producer):
    try:
        producer.produce(topic = args.topic, key=None, value=dumps(msg).encode("utf-8"))
        producer.poll(0)
        logging.info(f"Send message for {msg['MeteoStation']['timestamp']}")
    except Exception as ex:
        logging.error(ex)

if __name__ == "__main__":
    main()
