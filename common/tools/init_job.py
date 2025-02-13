from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark import SparkConf

class InitGlueJob:
    def __init__(self, job_name, args,corrected=False):
        self.job_name = job_name
        self.args = args
        self.corrected = corrected
        if self.corrected:
            # Inicializar el SparkContext
            conf = SparkConf()
            # Configuración de Spark antes de inicializar GlueContext
            conf.set("spark.sql.parquet.int96RebaseModeInRead", "CORRECTED")
            conf.set("spark.sql.parquet.int96RebaseModeInWrite", "CORRECTED")
            conf.set("spark.sql.parquet.datetimeRebaseModeInRead", "CORRECTED")
            conf.set("spark.sql.parquet.datetimeRebaseModeInWrite", "CORRECTED")
            conf.set("spark.debug.maxToStringFields", 10000)
            self.sc = SparkContext(conf=conf)
        else:
            self.sc = SparkContext()
        self.glue_context = GlueContext(self.sc)
        self.spark_session = self.glue_context.spark_session
        self.job = Job(self.glue_context)
        self.job.init(job_name, args)