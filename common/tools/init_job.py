from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job

class InitGlueJob:
    def __init__(self, job_name, args):
        self.job_name = job_name
        self.args = args
        self.sc = SparkContext()
        self.glue_context = GlueContext(self.sc)
        self.spark_session = self.glue_context.spark_session
        self.job = Job(self.glue_context)
        self.job.init(job_name, args)