from pyspark.sql import SparkSession

class SparkManager:
   
    _spark: SparkSession = None

    @classmethod
    def get_spark_session(cls) -> SparkSession:
        
        if cls._spark is None:
            cls._spark = SparkSession.builder.appName("AppName").getOrCreate()
        return cls._spark

    @classmethod
    def stop_spark_session(cls) -> None:
     
        if cls._spark is not None:
            cls._spark.stop()
            cls._spark = None