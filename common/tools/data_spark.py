

from awsglue import DynamicFrame


class SparkDataTransformation:
    def __init__(self, glue_ontext):
        self.glue_ontext = glue_ontext
        self.spark = glue_ontext.spark_session

    def sparkSqlQuery(self, query, mapping, transformation_ctx) -> DynamicFrame:
        for alias, frame in mapping.items():
            frame.toDF().createOrReplaceTempView(alias)
        result = self.spark.sql(query)
        return DynamicFrame.fromDF(result, self.glue_ontext, transformation_ctx)


    def sparkUnion(self,glueContext, unionType, mapping, transformation_ctx) -> DynamicFrame:
        for alias, frame in mapping.items():
            frame.toDF().createOrReplaceTempView(alias)
        result = self.spark.sql("(select * from source1) UNION " + unionType + " (select * from source2)")
        return DynamicFrame.fromDF(result, glueContext, transformation_ctx)