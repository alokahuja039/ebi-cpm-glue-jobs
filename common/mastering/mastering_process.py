import uuid
from typing import Dict

from common.tools.init_job import InitGlueJob
from awsglue.transforms import *


class GetAndUploadMaster:
    def __init__(self, glue_job:InitGlueJob, master_bucket: Dict, from_source: Dict):
        self.master_bucket = master_bucket
        self.from_source = from_source
        self.glue_job = glue_job


    def get_data(self):
        node_number = uuid.uuid4()
        if self.from_source.get('database'):
            amazon_node = self.glue_job.glue_context.create_dynamic_frame.from_catalog(
                database=self.from_source['database'],
                table_name=self.from_source['table_name'],
                transformation_ctx=f"AWSGlueDataCatalog_node{node_number}",
                push_down_predicate=self.from_source['push_down_predicate'],
                additional_options={
                    "catalogPartitionPredicate": self.from_source['additional_options']})

        elif self.from_source.get('paths'):
            amazon_node = self.glue_job.glue_context.create_dynamic_frame.from_options(format_options={},
                                                                                         connection_type="s3",
                                                                                         format=self.from_source['format'],
                                                                                         connection_options={
                                                                                             "paths": self.from_source['paths'],
                                                                                             "recurse":self.from_source['recurse']},
                                                                                         transformation_ctx=f"AmazonS3_node{node_number}")
        else:
            raise AttributeError("Not valid origin sources or required params missing: {database or paths} ")
            #            push_down_predicate = "day>=10 and customer_id like '10%'",
            #            additional_options = {
            #                "catalogPartitionPredicate": "year='2021' and month='06'"}

        return amazon_node
    def create_schema_map(self):
        mapping = []
        campos = self.glue_job.args['schema']['campos']
        for campo in campos:
            mapping.append((
                campo['fieldName'],
                campo['fieldType'],
                campo.get['fieldRename'] if campo.get('fieldRename') else campo['fieldName'],
                campo.get['updatedType'] if campo.get('updatedType') else campo['fieldType']
            ))
        return mapping

    def mapping_process(self, frame, mapping=None):
        if mapping is None:
            mapping = self.create_schema_map()
        return ApplyMapping.apply(frame=frame,
                           mappings=mapping,
                           transformation_ctx=f"ChangeSchema_node{uuid.uuid4()}")

    def upload_data(self, frame):
        self.glue_job.glue_context.write_dynamic_frame.from_options(frame=frame,
                                                     connection_type="s3", format="glueparquet",
                                                     connection_options={
                                                         "path": f"s3://ebi-pro-master-data/smp/{self.master_bucket['database']}/{self.from_source['table_name']}",
                                                         "partitionKeys": self.glue_job.args['schema']['particion_master']},
                                                     format_options={"compression": "snappy"},
                                                     transformation_ctx=f"AmazonS3_node{uuid.uuid4()}")


