import uuid
from datetime import datetime
from typing import Dict, Optional, List
import boto3
from awsglue.transforms import ApplyMapping, ResolveChoice
import logging
from common.tools.data_spark import SparkDataTransformation
from common.tools.init_job import InitGlueJob



class GetAndUploadData:
    def __init__(self, glue_job: InitGlueJob, bucket_data: Optional[Dict]=None, from_source: Optional[Dict]=None):
        self.bucket_data = bucket_data
        self.from_source = from_source
        self.glue_job = glue_job
        self.log = logging
        self.spark_data_t = SparkDataTransformation(glue_job.glue_context)

    def execute_process(self):
        if self.from_source["extraction_type"] == "full":
            return self.process_bulk_data()

    def process_bulk_data(self):
        date_now = datetime.now()
        year = date_now.strftime("%Y")
        month = date_now.strftime("%m")
        day = date_now.strftime("%d")
        dataframe = self.get_data()
        sql_query = f'''
            select *,
            	'{year}' as year,
            	'{month}' as month,
            	'{day}' as day
            	from table_origen
            '''
        table_with_partitions = self.spark_data_t.sparkSqlQuery(query=sql_query,
                                                                mapping={"table_origen": dataframe},
                                                                transformation_ctx=f"full_process_{uuid.uuid4()}")
        return table_with_partitions

    def get_data(self):
        node_number = uuid.uuid4()
        if self.from_source.get('connection_type')=='athena':
            amazon_node = self.glue_job.glue_context.create_dynamic_frame.from_catalog(
                database=self.from_source['database'],
                table_name=self.from_source['table_name'],
                transformation_ctx=f"AWSGlueDataCatalog_node{node_number}",
                push_down_predicate=self.from_source['push_down_predicate'],
                additional_options={
                    "catalogPartitionPredicate": self.from_source['additional_options']})

        elif self.from_source.get('connection_type')=='s3':
            amazon_node = self.glue_job.glue_context.create_dynamic_frame.from_options(format_options={},
                                                                                       connection_type="s3",
                                                                                       format=self.from_source[
                                                                                           'format'],
                                                                                       connection_options={
                                                                                           "paths": self.from_source[
                                                                                               'paths'],
                                                                                           "recurse": self.from_source[
                                                                                               'recurse']},
                                                                                       transformation_ctx=f"AmazonS3_node{node_number}")
        elif self.from_source.get('connection_type')=='snowflake':
            amazon_node = self.glue_job.glue_context.create_dynamic_frame.from_options(
                connection_type=self.from_source['connection_type'], connection_options={"autopushdown": "on",
                                                                                         "query": self.from_source[
                                                                                             'query'],
                                                                                         "connectionName":
                                                                                             self.from_source[
                                                                                                 'connection_name'],
                                                                                         "sfDatabase": self.from_source[
                                                                                             'database']},
                transformation_ctx=f"Snowflake_node_{self.from_source['table_name']}")
        else:
            raise AttributeError("Not valid origin sources or required params missing: {database or paths} ")
            #            push_down_predicate = "day>=10 and customer_id like '10%'",
            #            additional_options = {
            #                "catalogPartitionPredicate": "year='2021' and month='06'"}

        return amazon_node

    def create_schema_map(self, schema: Dict[str, str] = None):
        mapping = []
        if schema is None:
            campos = self.glue_job.args['schema']['campos']
        else:
            campos = schema['campos']
        for campo in campos:
            mapping.append((
                campo['fieldName'],
                campo['fieldType'].lower(),
                campo['fieldRename'].lower() if campo.get('fieldRename') else campo['fieldName'],
                campo['updatedType'].lower() if campo.get('updatedType') else campo['fieldType'].lower()
            ))
        return mapping

    def mapping_process(self, frame, mapping=None, schema: Dict[str, str]=None):
        if mapping is None:
            mapping = self.create_schema_map()
        self.log.info(f"mapa: {mapping}")
        if schema is None:
            campos = self.glue_job.args['schema']['campos']
        else:
            campos = schema['campos']
        for campo in campos:
            if campo['fieldType'].lower() in ['bigint','int', 'integer']:
                self.log.info(f"Entre: {campo.get('fieldType')}  y {campo['fieldName']}")
                frame = ResolveChoice.apply(frame, specs=[(campo['fieldName'], "cast:double")])
                frame = ResolveChoice.apply(frame, specs=[(campo['fieldName'], "cast:int")])
            frame = ResolveChoice.apply(frame, specs=[(campo['fieldName'], f"cast:{campo['fieldType'].lower()}")])

        return ApplyMapping.apply(frame=frame
                                  ,

                                  mappings=mapping,
                                  transformation_ctx=f"ChangeSchema_node{uuid.uuid4()}")

    def upload_data(self, frame,path:str=None, partition_key:List=None):
        if path is None:
            path = f"s3://{self.bucket_data['bucket_name']}/{self.bucket_data['client_id']}/{self.bucket_data['database']}/{self.from_source['table_name']}"
        if partition_key is None:
            partition_key = self.glue_job.args['schema']['partition']
        self.glue_job.glue_context.write_dynamic_frame.from_options(frame=frame,
                                                                    connection_type="s3", format="glueparquet",
                                                                    connection_options={
                                                                        "path": path,
                                                                        "partitionKeys":partition_key },
                                                                    format_options={"compression": "snappy"},
                                                           transformation_ctx=f"AmazonS3_node{uuid.uuid4()}")

    def upload_data_one_file(self, frame,path,bucket_name,file_name_w_ext,coalesce=True):
        if coalesce:
            frame = frame.coalesce(1)
        path_full_data = f"{bucket_name}/{path}".replace('//', '/')
        path_full_data = f"s3://{path_full_data}"
        self.glue_job.glue_context.write_dynamic_frame.from_options(frame=frame, connection_type="s3",
                                                     format="glueparquet", connection_options={"path": path_full_data},
                                                     format_options={"compression": "snappy"},
                                                     transformation_ctx=f"AmazonS3_node{uuid.uuid4()}")

        self.log.info("Unique parquet file successfully created.")

        main_parquet_file_key = f'{path}/{file_name_w_ext}'.replace('//', '/')

        client = boto3.client('s3')
        paginator = client.get_paginator('list_objects_v2')
        pages = paginator.paginate(Bucket=bucket_name, Prefix=path)

        particulars = []
        for page in pages:
            if 'Contents' in page:
                names = page['Contents']
                particulars += [name['Key'] for name in names if 'part-block' in name['Key']]
            else:
                self.log.info("The folder doesn't contain a partition parquet file.")

        if len(particulars) == 1:
            client.delete_object(Bucket=bucket_name, Key=main_parquet_file_key)
            client.copy_object(Bucket=bucket_name, CopySource=bucket_name + "/" + particulars[0], Key=main_parquet_file_key)
            client.delete_object(Bucket=bucket_name, Key=particulars[0])
            self.log.info("Parquet file successfully renamed.")
        else:
            self.log.info("More than one partition parquet file.")


    @staticmethod
    def delete_info_s3(bucket, prefix):
        client = boto3.client('s3')
        paginator = client.get_paginator('list_objects_v2')
        pages = paginator.paginate(Bucket=bucket, Prefix=prefix)
        for page in pages:
            if 'Contents' in page:
                names = page['Contents']
                for name in names:
                    client.delete_object(Bucket=bucket, Key=name['Key'])