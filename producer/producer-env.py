#!/usr/bin/env python

import sys
import logging
from json import loads, dumps
from argparse import ArgumentParser
from confluent_kafka import Producer
from common import setup_topic
import requests
import random
from datetime import timedelta,datetime
from time import sleep
from copy import deepcopy

def main():

    # Parse command line options (call program with --help to see supported options)
    parser = ArgumentParser(description='Kafka producer for Enviromental data (via Open Data HUb)')
    parser.add_argument('--bootstrap-servers', default='localhost:29092', help='bootstrap servers', type=str)
    parser.add_argument('--topic', default='No2', help='topic name', type=str)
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
                    retention_ms = args.fetch_days * 24 * 3600 * 1000  #retention of hourly data 
                    )
        
        producer = Producer({
            "bootstrap.servers": args.bootstrap_servers,
            "compression.type": "gzip",
            "linger.ms": "250", # allow some batching
        })

    try:
        # load all envioromental stations location available in the Bozen city area
        EnvStation = requests.get('https://mobility.api.opendatahub.com/v2/flat%2Cnode/EnvironmentStation?limit=-1&offset=0&where=scoordinate.bbi.%2811.298007%2C46.505227%2C11.399115%2C46.453806%2C4326%29&shownull=false&distinct=true')
        EnvStation = EnvStation.json()
        msg={}
        msg['EnvStat'] = {}
        for i in EnvStation['data']:
            msg['EnvStat'].update({
            i['scode'].replace(':','_')+"_value" : 0,
            i['scode'].replace(':','_')+"_xcord" : i['scoordinate']['x'],
            i['scode'].replace(':','_')+"_ycord" : i['scoordinate']['y'],
            "srid" : i['scoordinate']['srid'],
            "timestamp" : 0,
            i['scode'].replace(':','_')+"_valueType" : "Fake"
            })

        logging.info(f"EnvStat message frame create: {msg}")

        # load last availabe air quality data to retrive the most recent date 
        # (Open Data Hub have a fix delay whene data ara avilable but some time the station fail and the data are not available.
        # using this system avoid dealling with possible unbounded request)
        laste_date = requests.get("https://mobility.api.opendatahub.com/v2/flat%2Cnode/EnvironmentStation/NO2%20-%20Ossidi%20di%20azoto/latest?limit=-1&offset=0&where=scoordinate.bbi.%2811.298007%2C46.505227%2C11.399115%2C46.453806%2C4326%29&shownull=false&distinct=true&timezone=UTC")
        laste_date = laste_date.json()
        laste_date = laste_date['data'][0]['mvalidtime']
        laste_date = datetime.strptime(laste_date, '%Y-%m-%d %H:%M:%S.%f%z')

        logging.info(f"laste date: {laste_date}")
        
        # fetch data of the numbers of days specified 
        fetched_observations = send_fetch_request(args,laste_date)
        logging.info("prepare fetch data")
        fetched_observations,retrived_date = fetch_to_hourly(fetched_observations)

        # list of all available station
        station_name =[]
        for i in msg['EnvStat']:
            if i.endswith("_value"):
                station_name.append(i)

        # prducer send message to kafka.
        ## not all date have data so use retrived date list
        ## retrive date list is sorted, so data are sened to kafka from the oldest to the latest
        for i in retrived_date: 
            m = msg_modification(msg, fetched_observations[i],station_name)
            producer_no2(args,m,producer)

        # after the fetched data are loaded to Kafka, stream of latest observation with alwasy one latest message.
        while True:
            msg_recived = requests.get("https://mobility.api.opendatahub.com/v2/flat%2Cnode/EnvironmentStation/NO2%20-%20Ossidi%20di%20azoto/latest?limit=-1&offset=0&where=scoordinate.bbi.%2811.298007%2C46.505227%2C11.399115%2C46.453806%2C4326%29&shownull=false&distinct=true&timezone=UTC")
            msg_recived = msg_recived.json()
            msg_recived,date_recived=fetch_to_hourly(msg_recived)
            logging.info(date_recived)
            for i in date_recived: 
                msg_update = msg_modification(msg,msg_recived[i],station_name)
                producer_no2(args,msg_update,producer)

            sleep(600)


    except KeyboardInterrupt:
        # Handle CTRL-C / SIGINT
        logging.info("Stopping")

    finally:
        # emit pending messages
        if not args.dry_run: producer.flush(3.0)

# send one request to Open Data Hub server for args.fetch_days days of observation for No2 concentration
def send_fetch_request(args,date):
    """
    This function request one date as entry and from that date fetch data 
    of observation until one hours previuse the latest date.

    the paraeters for the request of the data are:

    - station type: EnvironmentStation
    - mtype: NO2 - Ossidi di azoto
    - from: date - one hours
    - to: date - 28 days
    - where: square area((11.298007,46.505227)-(11.399115,46.453806), crs=4326)

    return one dictionarey, the argument 'data' is a list on which each 
    element is a dictionrary for date and station.
    """
    date0 = date - timedelta(hours=1)
    date0 = str(date).replace(" ",'T').replace(":",'%3A')
    date1 = date - timedelta(hours=1) - timedelta(hours=24*args.fetch_days)
    date1 = str(date1).replace(" ",'T').replace(":",'%3A')
    msg_long = requests.get("https://mobility.api.opendatahub.com/v2/flat%2Cnode/EnvironmentStation/NO2%20-%20Ossidi%20di%20azoto/"+date1+"/"+date0+"?limit=-1&offset=0&where=scoordinate.bbi.%2811.298007%2C46.505227%2C11.399115%2C46.453806%2C4326%29&shownull=false&distinct=true&timezone=UTC")
    msg_long = msg_long.json()
    return msg_long


# reorder the observation
def fetch_to_hourly(fetched_observations):
    """
    This function reorder the data from the latest observation to the oldest one and raggrup the data for date.

    inputs: 
    - laste_date: latest date available to retrive data
    - fetched_observations: dictionray result from Open Data Hub

    output:
    - hours_msgs: dictionary on whic each element is index by the date time of 
        the observation and contains a list of dictionary, each of which refers to a station

    - retived_date: list of date for which there are observation, form the oldest to the newes (old, ... , new)

    """
    # create alla possible date
    hours_msgs = {}
    retrived_date = []
    for o in fetched_observations['data']:
        date_next = datetime.strptime(o['mvalidtime'], '%Y-%m-%d %H:%M:%S.%f%z')
        hours_msg = {}
        hours_msgs[date_next] = hours_msg
        if date_next not in retrived_date:
            retrived_date.append(date_next)

    for o in fetched_observations['data']: # 17280 iterations
        dt = datetime.strptime(o['mvalidtime'], '%Y-%m-%d %H:%M:%S.%f%z')
        hours_msg = hours_msgs.get(dt)
        if hours_msg != None:
            hours_msg[o['scode'].replace(':','_')+"_value"] = o

    # ensure to ored the date in oreder to have message in kafka ordered by date
    retrived_date.sort()
    
    return hours_msgs,retrived_date


def msg_modification(msg,msg_recived,station_name):
    """
    This function is use to extract form a uniform distribution the observation 
    data for the envioromental station belonging to the province. No autorization to use those data.
    the argument value Type higlight if the data is original from Open Data Hub ('real') or is rendom generated ('fake')

    input:
    - msg: data scturcture containing the position and the name of each enviromental station
    - msg_recived: data strcuture from which retrive data of the authorized envioromental station, value for hours.

    output:
    - msg: data structure for each hours of observation, dictionary for each station.

    """
    msg_full= deepcopy(msg)
    for s in station_name:
        if msg_recived.get(s) != None:
            msg_full['EnvStat'][s] = msg_recived[s]['mvalue']
            msg_full['EnvStat']['timestamp'] = msg_recived[s]['mvalidtime']
            msg_full['EnvStat'][s+"Type"] = "Real"
        else:
            r_data = random.uniform(min([msg_recived[m]['mvalue'] for m in msg_recived]),max([msg_recived[m]['mvalue'] for m in msg_recived]))
            msg_full['EnvStat'][s] = r_data

    return msg_full

# send messages to kafka
def producer_no2(args,msg,producer):
    try:
        producer.produce(topic = args.topic, key=None, value=dumps(msg).encode("utf-8"))
        producer.poll(0)
        logging.info(f"Send message for {msg['EnvStat']['timestamp']}")
    except Exception as ex:
        logging.error(ex)

if __name__ == "__main__":
    main()
