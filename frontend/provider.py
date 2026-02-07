#!/usr/bin/env python

import atexit
import logging
import pandas as pd
from datetime import datetime
import geopandas
from json import loads
from uuid import uuid4
from threading import Thread, RLock, Event
from confluent_kafka import Consumer
from common import on_assign_seek,wait_for_kafka_topics

class DataProvider:

    #
    # Methods of this class runs in different threads so state access must be synchronized
    # (will get random errors due to concurrent dictionary/list modification, otherwise)
    #
    # Specifically, get_XYZ methods are called by streamlit thread, whereas _run is executed
    # by a separate thread started here, whose responsibility is to connect to Kafka and run
    # the read loop. For synchronization, we use a 'lock' member field and acquire this lock
    # everywhere in the code where read/write access to mutable state is required.
    #

    def __init__(self, bootstrap_servers):
        self.lock = RLock()
        self.bootstrap_servers = bootstrap_servers
        self.Latest_stat = {}
        self.maps = {}
        self.metrics = {}
        self.thread = None # the thread running the consumer loop of _run()
        self.thread_stop_requested = None # thread-safe boolen flag set to True to request thread termination


    def get_no2(self):
        with self.lock:
            df = pd.DataFrame()
            for input_data in self.Latest_stat.values():
                station_pollution = pd.json_normalize(input_data)

                id_var = station_pollution.columns[station_pollution.columns.str.endswith('_value')].values.tolist()
                valutype = station_pollution.columns[station_pollution.columns.str.endswith('_valueType')].values.tolist()
                env_sat = pd.melt(station_pollution, id_vars=['ts'], 
                value_vars=id_var,
                var_name='station', value_name='no2')
                env_type = pd.melt(station_pollution,id_vars=[], 
                                   value_vars=valutype,
                                   var_name='station', value_name='valutype')
                env_type.station = env_type.station.str.replace("_valuType","")
                #env_sat.station = env_sat.station.str.replace("EnvStat.","")
                env_sat = pd.merge(env_sat,env_type,how='left')
                env_sat.station = env_sat.station.str.replace("_value","")
                env_sat['ts'] = pd.to_datetime(env_sat['ts'],format='%Y-%m-%dT%H:%M:%S.%f%z')
                df = pd.concat([df, env_sat], ignore_index=True)
            return df
    
    def get_latest_no2(self,df:pd.DataFrame):
        with self.lock:
            df.loc[df.groupby(['station'])['ts'].idxmax()]
            return df

    def get_latest_meteo(self):
        with self.lock:
            df = pd.DataFrame()
            for input_data in self.Latest_stat.values():
                station_pollution = pd.json_normalize(input_data)
                env_sat = station_pollution[['ts',
                                             'average_air_humidity', 
                                             'average_temerature', 
                                             'average_pressure', 
                                             'average_wind_speed']]
                env_sat['average_air_humidity']=round(env_sat['average_air_humidity'],2)
                env_sat['average_temerature']=round(env_sat['average_temerature'],2)
                env_sat['average_wind_speed']=round(env_sat['average_wind_speed'],2)
                env_sat['average_pressure']=round(env_sat['average_pressure'],2)
                env_sat['ts'] = pd.to_datetime(env_sat['ts'],format='%Y-%m-%dT%H:%M:%S.%f%z')
                df = pd.concat([df, env_sat], ignore_index=True)

            df = df.loc[df['ts'].idxmax()]
            return df
    
    def get_map(self):
        with self.lock:
            df = self.maps
            df = df.replace("'", "\"")
            df = loads(df)
            logging.info(f"maps {df.keys()}")
            gdf = geopandas.GeoDataFrame.from_features(df['features'])
            logging.info(f"get maps: {gdf.head(5)}, and avaliable colum: {gdf.columns}")
            return gdf
        
        
    def get_model_performance_metrics(self):
        with self.lock:
            df = pd.DataFrame()
            for input_data in self.metrics.values():
                metrics = pd.json_normalize(input_data)
                metrics['timestamp'] = pd.to_datetime(metrics['timestamp'],format='%Y-%m-%dT%H:%M:%S.%f%z')
                df = pd.concat([df, metrics], ignore_index=True)
            return df

    def run(self):
        if not self.thread:
            self.thread_stop_requested = Event()
            self.thread = Thread(target=self._run, args=(), daemon=True)
            logging.info("Starting data provider thread")
            self.thread.start()
            atexit.register(lambda: self.stop())

    def stop(self):
        if self.thread:
            logging.info("Stopping data provider thread")
            self.thread_stop_requested.set()
            self.thread.join()
            self.thread = None
            self.thread_stop_requested = None
            pass

    def _run(self):
        consumer = Consumer({
            "bootstrap.servers": self.bootstrap_servers,
            "group.id": "frontend"
        })
        wait_for_kafka_topics(self.bootstrap_servers,"Maps_stat")
        try:
            consumer.subscribe(["Maps_stat"],on_assign_seek(before_end=1))
            logging.info("Consumer subscribed")
            #
            # Note: we use an 'Event' object set to true by method stop() that is automatically
            # called when the program is exiting, using atexit.register(). This way, we can
            # properly close the consumer, avoiding its abrupt termination that may result in
            # Kafka still thinking (for up to 30s) that the consumer is alive, blocking another
            # consumer with the same group.id to resume consumption (which happens if we restart
            # the frontend immediately after and reuse the same group.id).
            #
            while not self.thread_stop_requested.is_set():
                msg = consumer.poll(10.0)
                if msg is None: continue
                if msg.error():
                    logging.error(f"Error {str(msg.error())}")
                    continue
                data = loads(msg.value().decode('utf-8'))
                statistics = data["stat"]
                maps = data["maps"]
                metrics = data["metrics"]
                logging.debug(f"Received {statistics['ts']}")
                with self.lock:#keep 20 date
                    logging.info(statistics)

                    if statistics['ts'] not in self.Latest_stat:
                        self.Latest_stat[statistics['ts']] = []
                    inds = self.Latest_stat[statistics['ts']]
                    inds.append(statistics)

                    if statistics['ts'] not in self.metrics:
                        self.metrics[statistics['ts']] = []
                    indm = self.metrics[statistics['ts']]
                    indm.append(metrics)

                    # keep only latest maps
                    logging.info("#"*40)
                    self.maps = maps


        finally:
            consumer.close()
            logging.info("Consumer stopped")

