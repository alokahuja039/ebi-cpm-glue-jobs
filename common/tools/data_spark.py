

from awsglue import DynamicFrame


class SparkDataTransformation:
    def __init__(self, glue_context):
        self.glue_context = glue_context
        self.spark = glue_context.spark_session

    def sparkSqlQuery(self, query, mapping, transformation_ctx) -> DynamicFrame:
        for alias, frame in mapping.items():
            frame.toDF().createOrReplaceTempView(alias)
        result = self.spark.sql(query)
        return DynamicFrame.fromDF(result, self.glue_context, transformation_ctx)


    def sparkUnion(self,glueContext, unionType, mapping, transformation_ctx) -> DynamicFrame:
        for alias, frame in mapping.items():
            frame.toDF().createOrReplaceTempView(alias)
        result = self.spark.sql("(select * from source1) UNION " + unionType + " (select * from source2)")
        return DynamicFrame.fromDF(result, glueContext, transformation_ctx)