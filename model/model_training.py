#!/usr/bin/env python

import sys
import logging
import json 
import pickle # seriealize model, need to write about this in report
from argparse import ArgumentParser
from confluent_kafka import Producer, Consumer
from common import setup_topic, on_assign_seek,wait_for_kafka_topics
import rasterio
import pandas as pd
import geopandas
import numpy as np
from pykrige.rk import RegressionKriging
from sklearn.ensemble import HistGradientBoostingRegressor
import datetime
import time
import rioxarray as xr
from shapely.geometry import Point



def main():


    # Parse command line options (call program with --help to see supported options)
    parser = ArgumentParser(description='Kafka processor computing Wikipedia edit statistics')
    parser.add_argument('--bootstrap-servers', default='localhost:29092', help='bootstrap servers', type=str)
    parser.add_argument('--group-id', default='modelling', help='group.id when consuming edits', type=str)
    parser.add_argument('--inputtopic', default='No2_Meteo', help='input topic name', type=str)
    parser.add_argument('--outputtopic', default='Maps_stat', help='output topic name', type=str)
    parser.add_argument('--num-partitions', default=1, help='# partitions for output topic', type=str)
    parser.add_argument('--replication-factor', default=1, help='replication factor for output topic', type=str)
    parser.add_argument('--rewind', help='rewind to begin of edits stream', action='store_true')
    parser.add_argument("--log-level", dest="log_level", default="debug", type=str, help="log level (debug*|info|warn|error|fatal|critical, *=default")
    args = parser.parse_args()

    # Configure logging
    logging.basicConfig(level=logging.getLevelName(args.log_level.upper()), format="%(asctime)s [%(threadName)s] (%(levelname).1s) %(message)s", stream=sys.stdout)

    # Setup output topic (if needed)
    setup_topic(args.outputtopic, 
                bootstrap_servers=args.bootstrap_servers,
                num_partitions=args.num_partitions, 
                replication_factor=args.replication_factor,
                max_message_bytes=20000000) # increase the maximum sixe of message send to kafka (default 1 MB)
    
    # Define vars for producer and consumer 
    producer = None
    consumer = None

    # wait an extra minut to let all the other part starts 
    logging.info('Wait 90s to let all the other part starts')
    time.sleep(90.0)

    # wait untill spark produce results and write them on kafka
    wait_for_kafka_topics(args.bootstrap_servers,args.inputtopic)

    try:
        # Create Kafka Producer
        producer = Producer({
            "bootstrap.servers": args.bootstrap_servers,
            "compression.type": "gzip",
            "message.max.bytes" : 20000000 # increase the maximum sixe of message send to kafka (default 1 MB)
        })

        # Create Kafka Consumer
        consumer = Consumer({
            "bootstrap.servers": args.bootstrap_servers,
            "group.id": args.group_id,
        });
        logging.info('created kafka consumer')

        # load eleveation data
        bz_elev = rasterio.open("data/bz_elev_res.tif") # raster format
        bz_elev_table = xr.open_rasterio("data/bz_elev_res.tif") # table format
        bz_distance_df = pd.read_csv('data/bz_distance_df.csv')
        bz_distance_df['geometry'] = geopandas.GeoSeries.from_wkt(bz_distance_df['geometry'])
        bz_distance_df = geopandas.GeoDataFrame(bz_distance_df['Min_road_dist'].drop_duplicates(), geometry=bz_distance_df['geometry'], crs="EPSG:4326").reset_index(drop=True)

        


        # read data from kafka (offset of one message)
        consumer.subscribe([args.inputtopic], on_assign=on_assign_seek(before_end=1))
        logging.info('consumer subrcibe and wait for new data from spark')

        while True:
            msg = consumer.poll(20.0)
            if msg: 
                data = json.loads(msg.value().decode('utf-8'))
                last_available_date = data['ts']
                logging.info(f"latest data available: {last_available_date}")

                # when data from spark are updated compute training of the model on past data and 
                # produce prediction on latest date available. Give as resul the predicted value for each coordinate desired
                maps,model_performance_metrics = job(args,bz_elev,bz_elev_table,bz_distance_df,last_available_date)

                #create final message
                msg_result = {'stat':data,
                              'maps':maps,
                              'metrics': model_performance_metrics
                }
                logging.info(f"created message wit maps of size{sys.getsizeof(json.dumps(msg_result['maps']))},\
                             and station level measurment for the date {msg_result['stat']['ts']}")
                
                # send final message
                try:
                    producer.produce(topic = args.outputtopic, key=None, value=json.dumps(msg_result).encode("utf-8"))
                    producer.poll(0)
                    logging.info("Send update maps")
                except Exception as ex:
                    logging.error(ex)

            if msg is None:
                continue
            if msg.error():
                logging.info("Consumer error: {}".format(msg.error()))
                continue

    except KeyboardInterrupt:
        logging.info("Stopping")

    finally:
        # Close the consumer and flush the producer (if allocated)
        if consumer: consumer.close()
        if producer: producer.flush(3.0)


def job(args,bz_elev,bz_elev_table,bz_distance_df,last_available_date):
    """
    Main function to train the model, compute the prediction on the latest available data and prduce the resulting maps
    """
    input_data = []

    # create a consumer to fetch data from kafka
    consumer_fetch = Consumer({
            "bootstrap.servers": args.bootstrap_servers,
            "group.id": 'featch_data',
        });
    logging.info('Created kafka consumer to fetch all the joinde data')

    # consume all messagges up to last_available_date
    consumer_fetch.subscribe([args.inputtopic], on_assign=on_assign_seek(after_start=0))
    logging.info(f'consume all messagges up to {last_available_date}')
    input_data = consume_msg(consumer_fetch,last_available_date)
    consumer_fetch.unsubscribe()

    # add elevation information to retrived data
    input_data = add_elevation_data(bz_elev,input_data)
    logging.info(f"numedr of no2 messages: {len(input_data)}")

    # close consumer
    if consumer_fetch: consumer_fetch.close()
    logging.info('Close kafka consumer_fetch')
    
    # create a unnique data frame with all retrived data
    df = create_dataset(input_data,bz_distance_df)
    logging.info(f"Created unique data set' with shape: {df.shape}")

    # train the model for performance metrics
    logging.info("Start the model training and model testing to obtain a performance evaluation")
    last_available_date_format = datetime.datetime.strptime(last_available_date,'%Y-%m-%dT%H:%M:%S.%f%z')
    df_training = df[df['timestamp'] < last_available_date_format]
    model = model_training(df_training)

    # test the model and produce metrics
    df_test = df[df['timestamp'] == last_available_date_format]
    results_test = model_test(df_test,model)
    logging.info(f"Model preformance{results_test}")

    # train the model with full data
    logging.info("Strat model training with full data")
    model = model_training(df)

    # prepere the data to predict the model
    last_available_obs = df[df['timestamp'] == last_available_date_format]
    full_data,p_data,x_data= data_preprocessing(bz_distance_df,last_available_obs,bz_elev_table)
    logging.info("Data preprocessing completed")

    # model predictin on latest available data
    logging.info("Start model prediction")
    mapping = model_prediction(full_data,p_data,x_data,model)
    logging.info(f"Model prediction completed")
    logging.info(f"Model size:{sys.getsizeof(pickle.dumps(model))}")
    logging.info(f"Mapping size: {sys.getsizeof(mapping)}")

    return mapping,results_test

def consume_msg(consmer_name,latest_available_time):
    # consume all message present in kafka
    # when the message are finifhed stop request data

    now = datetime.datetime.strptime(latest_available_time[0:19],'%Y-%m-%dT%H:%M:%S')
    logging.info(f'Reading from Kafka meggasses up to: {now}')

    # set t otherwise while loop do not work
    t = datetime.datetime.strptime('2000-01-01T01:00:00','%Y-%m-%dT%H:%M:%S')
    msg_out = []
    while t < now:
        msg_f = consmer_name.poll(0.5)
        if msg_f: 
            if msg_f.value() is None:
                logging.info(msg_f)
                logging.info(msg_f.value())
            data = json.loads(msg_f.value().decode('utf-8'))
            msg_out.append(data)
            logging.info(len(msg_out))
            t = data['ts'][0:19]
            t = datetime.datetime.strptime(t,'%Y-%m-%dT%H:%M:%S')
            logging.info(f"reading messagges for date: {t}")
        if msg_f is None:
            logging.info(msg_f)
            continue
        if msg_f.error():
            logging.info("Consumer error: {}".format(msg_f.error()))
            continue
    return msg_out


def add_elevation_data(bz_elev, msg):
    # add eleveation information to all possible station available

    elevation_dict = {}

    # read elevation for env station
    station_name =[]
    for m in msg:
        for i in m:
            if i.endswith("_value"):
                station = i.replace("_value","")
                if station not in station_name:
                    station_name.append(station)

    # extract elevation from raster
    for s in station_name:
        x =  msg[0][s+"_xcord"]
        y =  msg[0][s+"_ycord"]
        row, col = bz_elev.index(x,y)
        elevation_dict[s+"_elevation"] = float(bz_elev.read(1)[row,col])
    
    # add elevation info to each message
    for m in msg:
        m.update(elevation_dict)

    return msg





def create_dataset(input_data,bz_distance_df): 
    # given the json format data retrive vige as resul a data frame rady for the moedl algorithm
    logging.info("Start processing data to have a unique dataset")

    try:
        station_pollution = pd.json_normalize(input_data)

        x = station_pollution.columns[station_pollution.columns.str.endswith('_xcord')].values.tolist()
        y = station_pollution.columns[station_pollution.columns.str.endswith('_ycord')].values.tolist()
        elev_var = station_pollution.columns[station_pollution.columns.str.endswith('_elevation')].values.tolist()
        id_var = station_pollution.columns[station_pollution.columns.str.endswith('_value')].values.tolist()

        env_sat = pd.melt(station_pollution, id_vars=['ts'], 
        value_vars=id_var,
        var_name='station', value_name='no2')
        #env_sat.station = env_sat.station.str.replace("EnvStat.","")
        env_sat.station = env_sat.station.str.replace("_value","")

        x_data = pd.melt(station_pollution, id_vars=[], 
        value_vars=x,
        var_name='station', value_name='x_cord').drop_duplicates().reset_index(drop=True)
        #x_data.station = x_data.station.str.replace("EnvStat.","")
        x_data.station = x_data.station.str.replace("_xcord","")

        y_data = pd.melt(station_pollution, id_vars=[], 
        value_vars=y,
        var_name='station', value_name='y_cord').drop_duplicates().reset_index(drop=True)
        #y_data.station = y_data.station.str.replace("EnvStat.","")
        y_data.station = y_data.station.str.replace("_ycord","")

        elv_data = pd.melt(station_pollution, id_vars=[], 
        value_vars=elev_var,
        var_name='station', value_name='elevation').drop_duplicates().reset_index(drop=True)
        #elv_data.station = elv_data.station.str.replace("EnvStat.","")
        elv_data.station = elv_data.station.str.replace("_elevation","")


        df = pd.merge(env_sat,x_data,how='left')
        df = pd.merge(df,y_data,how='left')
        df = pd.merge(df,elv_data,how='left')
        df = pd.merge(df,station_pollution[['ts','average_air_humidity', 'average_temerature', 'average_pressure', 'average_wind_speed','air_quality_avg']],
                      how = 'left',on='ts')
        #df = pd.merge(df,air_quality_df, how='left',on='ts')
        df['timestamp'] = pd.to_datetime(df['ts'],format='%Y-%m-%dT%H:%M:%S.%f%z')
        df['geometry']=geopandas.points_from_xy(df.x_cord, df.y_cord)
        df = geopandas.sjoin_nearest(geopandas.GeoDataFrame(df,geometry=df['geometry'],crs='4326'),bz_distance_df,how='left')

        df = df.drop('ts',axis=1)

        # add time variable
        df['weekday'] = df['timestamp'].dt.day_of_week
        df['hour'] = df['timestamp'].dt.hour

        df["weekday_sin"] = np.sin(df["weekday"] / 7 * 2 * np.pi)
        df["weekday_cos"] = np.cos(df["weekday"] / 7 * 2 * np.pi)
        df["hour_sin"] = np.sin(df["hour"] / 24 * 2 * np.pi)
        df["hour_cos"] = np.cos(df["hour"] / 24 * 2 * np.pi)

        # from model training and predicion using a log 
        # transformation of No2 improve the performance
        # result are transformde back 
        df['log_mvalue']=np.log(df['no2'])

        df = df.dropna()

        return df

    except Exception as e:
        # Other errors are instead logged and ignored
        logging.error(f"Error {e}")

def model_training(df):
    # train the model on all available data (df)
    p = df[['elevation','Min_road_dist', #geometry aspect
        'average_air_humidity','average_temerature','average_pressure','average_wind_speed','air_quality_avg', #meteorological aspect
        'weekday_sin','weekday_cos','hour_sin','hour_cos']] #temporal aspect
    x = df[["x_cord","y_cord"]].values
    target = df["log_mvalue"].values

    hgbr_model = HistGradientBoostingRegressor()

    # hyperparameter set after model tuning (model.ipynb)
    m_rk = RegressionKriging(regression_model=hgbr_model, n_closest_points=8,variogram_model='gaussian')
    m_rk.fit(p, x, target)
    logging.info('Model Trained')
    
    return m_rk

def model_test(df,model):
    p_test = df[['elevation','Min_road_dist', #geometry aspect
        'average_air_humidity','average_temerature','average_pressure','average_wind_speed','air_quality_avg', #meteorological aspect
        'weekday_sin','weekday_cos','hour_sin','hour_cos']] #temporal aspect
    x_test = df[["x_cord","y_cord"]].values
    target_test = df["log_mvalue"].values
    date = df['timestamp'].unique().strftime('%Y-%m-%d %H:%M:%S.%f%z')[0]

    results_test={
                "model" : model.__class__.__name__,
                "timestamp":date,
                "RegressionScore" : model.regression_model.score(p_test, target_test),
                "RKscore" : model.score(p_test, x_test, target_test)
                }
    return results_test


def data_preprocessing(bz_distance_df,last_available_obs,bz_elev_table):
    # preper data for prediction
    bz_distance_df['x'] = bz_distance_df.geometry.apply(lambda p: p.x)
    bz_distance_df['y'] = bz_distance_df.geometry.apply(lambda p: p.y)
    bz_distance_df=bz_distance_df.drop(columns=['geometry'])

    logging.info('start data preprocessing for prediction')
    bz_elev_table = bz_elev_table[0].to_pandas()
    bz_elev_df = bz_elev_table.reset_index().melt(id_vars='y')
    bz_elev_df["x"] = pd.to_numeric(bz_elev_df["x"])
    full_data = bz_elev_df.dropna()
    full_data = full_data.merge(bz_distance_df,how='left',left_on=['x','y'],right_on=['x','y'])

    # Use the reast of bozen area in table format and for each point assign variable value
    full_data['elevation'] = full_data['value']
    full_data['timestamp'] = last_available_obs["timestamp"]
    full_data['air_humidity'] = last_available_obs['average_air_humidity']
    full_data['air_temperature'] = last_available_obs['average_temerature']
    full_data['atmospheric_pressure'] = last_available_obs['average_pressure']
    full_data['wind_speed'] = last_available_obs['average_wind_speed']
    full_data['air_quality_avg'] = last_available_obs['air_quality_avg']

    full_data['weekday'] = last_available_obs['weekday']
    full_data['hour'] = last_available_obs['hour']

    full_data["weekday_sin"] = last_available_obs["weekday_sin"]
    full_data["weekday_cos"] = last_available_obs["weekday_cos"]
    full_data["hour_sin"] = last_available_obs["hour_sin"]
    full_data["hour_cos"] = last_available_obs["hour_cos"] 
    
    # use only obeservation with an elevation lower than 300 m
    full_data = full_data.query("elevation < 300")

    # predper data as algortihm requered
    p_predic = full_data[["elevation",'Min_road_dist',
               'weekday_sin','weekday_cos','hour_sin','hour_cos',
               'air_humidity','air_temperature','atmospheric_pressure','wind_speed',
               'air_quality_avg' ]].values
    x_predict = full_data[["x","y"]].values

    return full_data,p_predic,x_predict



def model_prediction(full_data,p_data,x_data,model):
    # compute model predicttion and realaborate final resul ready to send to kafka
    
    full_data["m_pk"] = np.exp(model.predict(p_data,x_data))

    geometry = [Point(xy) for xy in zip(full_data.loc[:, 'x'], full_data.loc[:, 'y'])]
    gdf = geopandas.GeoDataFrame(full_data.loc[:,'m_pk'], geometry=geometry, crs="EPSG:4326")
    gdf.loc[(gdf.m_pk < 0), 'm_pk'] = 0
    gdf = gdf.to_json()

    return gdf

if __name__ == "__main__":
    main()

