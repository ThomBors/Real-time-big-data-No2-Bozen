#!/usr/bin/env python

from argparse import ArgumentParser
from pyspark.sql import SparkSession, DataFrame
from kafka_utils import wait_for_kafka_topics
from pyspark.sql.functions import lit,asc
import time

# #### to run locally uncomment the followin line ####
# import numpy as np
# import xarray as xr

# os.environ['PYSPARK_PYTHON'] = sys.executable
# os.environ['PYSPARK_DRIVER_PYTHON'] = sys.executable
# ####################################################

def main():

    # Parse command line options (call program with --help to see supported options)
    parser = ArgumentParser(description="Spark processor processing Wikipedia server-sent events (SSE) read from / written to Kafka")
    parser.add_argument("--bootstrap-servers", default="localhost:29092", help="Kafka bootstrap servers", type=str)
    parser.add_argument("--topic_meteo", default="Meteo", help="Kafka input topic for meteorological data", type=str)
    parser.add_argument("--topic_no2", default="No2", help="Kafka input topic for air quality data", type=str)
    parser.add_argument("--join_strema", default="No2_Meteo", help="Kafka output topic on joinstrema",type=str )
    parser.add_argument("--meteo-aggregation", default="meteo_aggregation", help="Kafka output topic on meteo aggregation",type=str )
    parser.add_argument("--dry-run", help="print results to stdout instead of writing them back to Kafka", action="store_true")
    args = parser.parse_args()

    # Wait for input Kafka topic to be created externally. We may proceed also if they are absent, but in
    # that case they will be created with default settings (e.g., not cleanup of data older than 5 minutes)
    wait_for_kafka_topics(args.bootstrap_servers, args.topic_meteo)

    # Obtain the SparkSession, tuning shuffle partitions and adding the Kafka connector
    spark = SparkSession \
        .builder \
        .appName("processor") \
        .config("spark.driver.memory", "4G") \
        .config("spark.kryoserializer.buffer.max", "2000M") \
        .config("spark.driver.maxResultSize", "0") \
        .config("spark.sql.shuffle.partitions", 4) \
        .config("spark.sql.streaming.checkpointLocation", "/tmp/spark-checkpoint") \
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.2") \
        .getOrCreate()

    # Set log4j log level of Spark engine to WARN (useful when submitted to a cluster, to make logs less verbose)
    spark.sparkContext.setLogLevel("WARN")

    # Read the meteorological dataframe from Kafka and register corresponding 'meteo' table
    meteo = read_meteo(args, spark)
    meteo.createOrReplaceTempView("meteo")

    # Compute meteo aggregation
    meteo_aggregation = spark.sql("""
        SELECT   'meteo_aggregation' AS key,
                 to_json(named_struct(
                    'start', window.start,
                   'end', window.end,
                   'srid',4326,
                   'average_pressure',AVG(83200MS_atmospheric_pressure_reduced),
                   'average_temerature',AVG(83200MS_air_temperature),
                   'average_air_humidity',AVG(83200MS_air_humidity),
                   'average_wind_speed',AVG(83200MS_wind_speed)
                   )) AS value,
                window.end AS ts
        FROM     meteo
        GROUP BY topic, WINDOW(ts, '60 minute', '60 minute')
        """)
    
    # order the data of the meteo aggregation to have ordered output
    def foreach_batch_function(df: DataFrame,df_id):
        df = df.repartition(1).sort(asc("ts")).selectExpr("CAST(key AS STRING)", "CAST(value AS STRING)")
        df.write \
            .format("kafka") \
            .option("kafka.bootstrap.servers", args.bootstrap_servers) \
            .option("topic", args.meteo_aggregation) \
            .save()
        
    # start query meteo agregation
    query_meteo_aggregation = meteo_aggregation.writeStream \
        .foreachBatch(foreach_batch_function) \
            .trigger(processingTime='20 second') \
            .start()
    
    # wait untill meteo_aggregation data and air quality data are on kafka
    wait_for_kafka_topics(args.bootstrap_servers,args.meteo_aggregation,args.topic_no2)

    # Read the meteo_aggregation dataframe from Kafka and register corresponding 'meteo_agg' table
    meteo_agg = read_meteo_aggregation(args, spark)
    meteo_agg.createOrReplaceTempView("meteo_agg")
    
    # Read the air quality dataframe from Kafka and register corresponding 'no2' table
    no2 = read_no2(args, spark)
    no2.createOrReplaceTempView("no2")

    # compute the stream-stream join (no2,meteo_agg) on time
    stream_join = spark.sql("""
        SELECT   'stream_join' AS key,
                 to_json(named_struct(
                  'ts',no2.ts, 
                  'BZ4_value',no2.BZ4_value, 
                  'BZ4_xcord',no2.BZ4_xcord, 
                  'BZ4_ycord',no2.BZ4_ycord, 
                  'BZ4_valueType',no2.BZ4_valueType, 
                  'BZ5_value',no2.BZ5_value, 
                  'BZ5_xcord',no2.BZ5_xcord,
                  'BZ5_ycord',no2.BZ5_ycord,
                  'BZ5_valueType',no2.BZ5_valueType,
                  'BZ6_value',no2.BZ6_value,
                  'BZ6_xcord',no2.BZ6_xcord,
                  'BZ6_ycord',no2.BZ6_ycord,
                  'BZ6_valueType',no2.BZ6_valueType,
                  'ML6_value',no2.ML6_value,
                  'ML6_xcord',no2.ML6_xcord,
                  'ML6_ycord',no2.ML6_ycord,
                  'ML6_valueType',no2.ML6_valueType,
                  'municipalitybz_30_value',no2.municipalitybz_30_value,
                  'municipalitybz_30_xcord',no2.municipalitybz_30_xcord,
                  'municipalitybz_30_ycord',no2.municipalitybz_30_ycord,
                  'municipalitybz_30_valueType',no2.municipalitybz_30_valueType,
                  'municipalitybz_31_value',no2.municipalitybz_31_value,
                  'municipalitybz_31_xcord',no2.municipalitybz_31_xcord,
                  'municipalitybz_31_ycord',no2.municipalitybz_31_ycord,
                  'municipalitybz_31_valueType',no2.municipalitybz_31_valueType,
                  'municipalitybz_32_value',no2.municipalitybz_32_value,
                  'municipalitybz_32_xcord',no2.municipalitybz_32_xcord,
                  'municipalitybz_32_ycord',no2.municipalitybz_32_ycord,
                  'municipalitybz_32_valueType',no2.municipalitybz_32_valueType,
                  'municipalitybz_33_value',no2.municipalitybz_33_value,
                  'municipalitybz_33_xcord',no2.municipalitybz_33_xcord,
                  'municipalitybz_33_ycord',no2.municipalitybz_33_ycord,
                  'municipalitybz_33_valueType',no2.municipalitybz_33_valueType,
                  'municipalitybz_34_value',no2.municipalitybz_34_value,
                  'municipalitybz_34_xcord',no2.municipalitybz_34_xcord,
                  'municipalitybz_34_ycord',no2.municipalitybz_34_ycord,
                  'municipalitybz_34_valueType',no2.municipalitybz_34_valueType,
                  'municipalitybz_35_value',no2.municipalitybz_35_value,
                  'municipalitybz_35_xcord',no2.municipalitybz_35_xcord,
                  'municipalitybz_35_ycord',no2.municipalitybz_35_ycord,
                  'municipalitybz_35_valueType',no2.municipalitybz_35_valueType,
                  'average_pressure',meteo_agg.average_pressure,
                  'average_temerature',meteo_agg.average_temerature,
                  'average_wind_speed',meteo_agg.average_wind_speed,
                  'average_air_humidity',meteo_agg.average_air_humidity,
                  'air_quality_avg', (no2.BZ4_value+no2.BZ5_value+no2.BZ6_value+no2.ML6_value+no2.municipalitybz_30_value+no2.municipalitybz_31_value+no2.municipalitybz_32_value+no2.municipalitybz_33_value+no2.municipalitybz_34_value+no2.municipalitybz_35_value)/10
                )) AS value
        FROM     no2 JOIN meteo_agg
                    ON no2.srid = meteo_agg.srid AND
                    no2.ts BETWEEN meteo_agg.ts - INTERVAL 1 MINUTES AND meteo_agg.ts + INTERVAL 1 MINUTES                    
                          """)
    
    # start query and write on kafka
    query_stream_join = stream_join\
            .selectExpr("CAST(key AS STRING)", "CAST(value AS STRING)") \
            .writeStream \
            .outputMode('append') \
            .format("kafka") \
            .option("kafka.bootstrap.servers", args.bootstrap_servers) \
            .option("topic", args.join_strema) \
            .option("retention.ms", '2592000000' ) \
            .trigger(processingTime='20 second') \
            .start()
    

    # await for terminato of both query
    query_meteo_aggregation.awaitTermination()
    query_stream_join.awaitTermination()


def read_meteo(args, spark: SparkSession):

    # Read type=Meteo
    # regarding watermarks, we assume data may arrive 1 minute late at most 
    
    meteo = ( spark
        .readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", args.bootstrap_servers)
        .option("subscribe", args.topic_meteo)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", False)  # required to avoid Spark complaining old data is gone (we delete data older than 5')
        .load()
        .selectExpr("CAST(value AS STRING)")
        .selectExpr("""from_json(value, '
                `MeteoStation` STRUCT<
                `83200MS_xcord` DOUBLE,
                `83200MS_ycord` DOUBLE,
                `timestamp` STRING,
                `83200MS_atmospheric_pressure_reduced` DOUBLE,
                `83200MS_air_temperature` DOUBLE,
                `83200MS_air_humidity` DOUBLE,
                `83200MS_wind_speed` DOUBLE
                    >
        ') AS value""")
        .selectExpr("value.MeteoStation.*") # flattening
        .selectExpr("CAST(timestamp AS TIMESTAMP) AS ts",
                    "83200MS_xcord",
                "83200MS_ycord",
                "83200MS_atmospheric_pressure_reduced",
                "83200MS_air_temperature",
                "83200MS_air_humidity",
                "83200MS_wind_speed")
        .withColumn('topic', lit('MeteoStation'))
        .withWatermark("ts", "1 MINUTE") # ts = event time, 1 minut bound
        )

    print("'meteo' schema:")
    meteo.printSchema()

    return meteo

def read_no2(args, spark: SparkSession):

    # Read type=No2
    # regarding watermarks, we assume data may arrive 1 minute late at most 

    no2 = ( spark
        .readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", args.bootstrap_servers)
        .option("subscribe", args.topic_no2)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", False)  # required to avoid Spark complaining old data is gone (we delete data older than 5')
        .load()
        .selectExpr("CAST(value AS STRING)")
        .selectExpr("""from_json(value, '
            `EnvStat` STRUCT<
                `BZ4_value` DOUBLE,
                `BZ4_xcord` DOUBLE,
                `BZ4_ycord` DOUBLE,
                `srid` INTEGER,
                `timestamp` STRING,
                `BZ4_valueType` STRING,
                `BZ5_value` DOUBLE,
                `BZ5_xcord` DOUBLE,
                `BZ5_ycord` DOUBLE,
                `BZ5_valueType` STRING,
                `BZ6_value` DOUBLE,
                `BZ6_xcord` DOUBLE,
                `BZ6_ycord` DOUBLE,
                `BZ6_valueType` STRING,
                `ML6_value` DOUBLE,
                `ML6_xcord` DOUBLE,
                `ML6_ycord` DOUBLE,
                `ML6_valueType` STRING,
                `municipalitybz_30_value` DOUBLE,
                `municipalitybz_30_xcord` DOUBLE,
                `municipalitybz_30_ycord` DOUBLE,
                `municipalitybz_30_valueType` STRING,
                `municipalitybz_31_value` DOUBLE,
                `municipalitybz_31_xcord` DOUBLE,
                `municipalitybz_31_ycord` DOUBLE,
                `municipalitybz_31_valueType` STRING,
                `municipalitybz_32_value` DOUBLE,
                `municipalitybz_32_xcord` DOUBLE,
                `municipalitybz_32_ycord` DOUBLE,
                `municipalitybz_32_valueType` STRING,
                `municipalitybz_33_value` DOUBLE,
                `municipalitybz_33_xcord` DOUBLE,
                `municipalitybz_33_ycord` DOUBLE,
                `municipalitybz_33_valueType` STRING,
                `municipalitybz_34_value` DOUBLE,
                `municipalitybz_34_xcord` DOUBLE,
                `municipalitybz_34_ycord` DOUBLE,
                `municipalitybz_34_valueType` STRING,
                `municipalitybz_35_value` DOUBLE,
                `municipalitybz_35_xcord` DOUBLE,
                `municipalitybz_35_ycord` DOUBLE,
                `municipalitybz_35_valueType` STRING
            >
        ') AS value""")
        .selectExpr("value.EnvStat.*")
        .selectExpr("CAST(timestamp AS TIMESTAMP) AS ts",
                    "BZ4_value",
                "BZ4_xcord",
                "BZ4_ycord",
                "srid",
                "BZ4_valueType",
                "BZ5_value",
                "BZ5_xcord",
                "BZ5_ycord",
                "BZ5_valueType",
                "BZ6_value",
                "BZ6_xcord",
                "BZ6_ycord",
                "BZ6_valueType",
                "ML6_value",
                "ML6_xcord",
                "ML6_ycord",
                "ML6_valueType",
                "municipalitybz_30_value",
                "municipalitybz_30_xcord",
                "municipalitybz_30_ycord",
                "municipalitybz_30_valueType",
                "municipalitybz_31_value",
                "municipalitybz_31_xcord",
                "municipalitybz_31_ycord",
                "municipalitybz_31_valueType",
                "municipalitybz_32_value",
                "municipalitybz_32_xcord",
                "municipalitybz_32_ycord",
                "municipalitybz_32_valueType",
                "municipalitybz_33_value",
                "municipalitybz_33_xcord",
                "municipalitybz_33_ycord",
                "municipalitybz_33_valueType",
                "municipalitybz_34_value",
                "municipalitybz_34_xcord",
                "municipalitybz_34_ycord",
                "municipalitybz_34_valueType",
                "municipalitybz_35_value",
                "municipalitybz_35_xcord",
                "municipalitybz_35_ycord",
                "municipalitybz_35_valueType")
        .withColumn('topic', lit('EnvStat'))
        .withWatermark("ts", "1 MINUTE")  # ts = event time, 1 minut bound
        )

    print("'no2' schema:")
    no2.printSchema()

    return no2

def read_meteo_aggregation(args, spark: SparkSession):

    # Read type=meteo_aggregation
    # regarding watermarks, we assume data may arrive 1 minute late at most
    
    meteo_agg = ( spark
        .readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", args.bootstrap_servers)
        .option("subscribe", args.meteo_aggregation)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", False)  # required to avoid Spark complaining old data is gone (we delete data older than 5')
        .load()
        .selectExpr("CAST(value AS STRING)")
        .selectExpr("""from_json(value, '
                    `start` STRING,
                    `end` STRING,
                    `srid` INTEGER,
                    `average_pressure` DOUBLE,
                    `average_temerature` DOUBLE,
                    `average_air_humidity` DOUBLE,
                    `average_wind_speed` DOUBLE
        ') AS value""")
        .selectExpr("value.*") # flattening
        .selectExpr("CAST(end AS TIMESTAMP) AS ts",
                    "srid",
                    "average_pressure",
                    "average_temerature",
                    "average_wind_speed",
                    "average_air_humidity"
                )
        .withColumn('topic', lit('meteo_agg'))
        .withWatermark("ts", "1 MINUTE") # ts = event time, 1 minut bound
        )

    print("'meteo_agg' schema:")
    meteo_agg.printSchema()

    return meteo_agg


if __name__ == "__main__":
    main()
