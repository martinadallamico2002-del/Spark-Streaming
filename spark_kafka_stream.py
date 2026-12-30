## Spark Streaming — Kafka to Spark Pipeline (Introduction Lab)

from pyspark.sql import SparkSession 
from pyspark.sql.functions import split, col
#import time


def main():
    """
    Main entry point of the Spark Streaming application.
    """

    # TODO 2: Create a SparkSession
    spark = (
        SparkSession.builder
        .appName("SparkStreamingLab")
        .master("local[2]")
        #Quando configuriamo Spark, dobbiamo indicare dove vogliamo eseguire le elaborazioni
        #indica che Spark può utilizzare due thread di elaborazione sulla macchina locale
        .getOrCreate()
    )
    #struttura è comune sia al batch processing sia allo stream processing
    #ottieni un oggetto attraverso il quale puoi chiamare metodi e utilizzare le API di Spark
    spark.sparkContext.setLogLevel("WARN")
    #frinting less log for debug 


    # TODO 3: Define Kafka connection parameters
    bootstrap_servers = "localhost:9092"
    #Indirizzi iniziali per connettersi a Kafka
    topic = "transactions"
    #Flusso logico di eventi che vogliamo leggere
    #Il topic appartiene a Kafka, non a Spark. È un'entità logica attraverso cui Kafka organizza gli eventi, conservati fisicamente in log partizionati

    # TODO 4: Read data from Kafka as a streaming DataFrame
    raw_kafka = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("subscribe", topic)
        .load()#lazy evaluation 
    )

    # TODO 5: Inspect the schema of the streaming DataFrame
    #spark method 
    raw_kafka.printSchema()


    # TODO 6: Convert the Kafka message value from bytes to string
    message_parsed = raw_kafka.selectExpr("CAST(value AS STRING) AS value")

    #print("message_parsed")
    message_parsed.printSchema()


    #Projection: selezioni solamente la colonna value
    #Casting: converti il suo tipo da binary a string

    #DataFrame Spark sono immutable: le trasformazioni definiscono nuovi DataFrame

    # TODO 7: Apply a simple transformation
    # TODO 7: Apply a simple transformation

    filtered_messages = message_parsed.filter(
        split(col("value"), ",")[2].cast("double") > 100
    )
    

    # TODO 8: Write the streaming output

    query = (
        filtered_messages.writeStream
        .format("console")
        .outputMode("append")#append, update or complete
        .option("truncate", "false")
        .start()
    )


#different sink 
    """
    query = (
        filtered_messages.writeStream
        .format("memory")
        .queryName("filtered_transactions")
        .outputMode("append")
        .start()
    )
    #sservare i risultati, dobbiamo eseguire periodicamente una query SQL
"""

    # TODO 9: Keep the streaming query running

    query.awaitTermination()

    # TODO 10: Gracefully stop the Spark session
    query.stop()
    spark.stop()

    """
    #memory sink 
    while query.isActive:
        time.sleep(5)#repetetive 

        spark.sql(
            "SELECT * FROM filtered_transactions"
        ).show(truncate=False)
    finally:
    query.stop()
    spark.stop()
    """

    """
    #file sink 
    query = (
        filtered_messages.writeStream
        .format("json")
        .outputMode("append")
        .option("path", "./output")
        .option("checkpointLocation", "./checkpoint")
        .start()
    )
    
    """


if __name__ == "__main__":
    main()
