import uuid
from typing import Dict

from awsglue import DynamicFrame
from awsglue.transforms import ResolveChoice, ApplyMapping

from common.tools.init_job import InitGlueJob
from datetime import datetime, timedelta


class GetAndUploadMaster:
    def __init__(self, glue_job: InitGlueJob, master_bucket: Dict, from_source: Dict):
        self.master_bucket = master_bucket
        self.from_source = from_source
        self.glue_job = glue_job
        self.log = self.glue_job.glue_context.get_logger()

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
                                                                                       format=self.from_source[
                                                                                           'format'],
                                                                                       connection_options={
                                                                                           "paths": self.from_source[
                                                                                               'paths'],
                                                                                           "recurse": self.from_source[
                                                                                               'recurse']},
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
                campo['fieldName'].lower(),
                campo['fieldType'].lower(),
                campo['fieldRename'].lower() if campo.get('fieldRename') else campo['fieldName'].lower(),
                campo['updatedType'].lower() if campo.get('updatedType') else campo['fieldType'].lower()
            ))
        return mapping

    def mapping_process(self, frame, mapping=None):
        if mapping is None:
            mapping = self.create_schema_map()
        campos = self.glue_job.args['schema']['campos']
        self.log.info("antes de campos: ")
        for campo in campos:
            if campo.get('updatedType') and campo['updatedType'].lower() in ['bigint','int']:
                self.log.info(f"Entre: {campo.get('updatedType')}  y {campo['fieldName'].lower()}")
                frame = ResolveChoice.apply(frame, specs=[(campo['fieldName'], "cast:double")])
                frame = ResolveChoice.apply(frame, specs=[(campo['fieldName'], "cast:int")])
                frame = ResolveChoice.apply(frame, specs=[(campo['fieldName'], f"cast:{campo['fieldType'].lower()}")])

        self.log.info(f"mapa: {mapping}")
        return ApplyMapping.apply(frame=frame,
                                  mappings=mapping,
                                  transformation_ctx=f"ChangeSchema_node{uuid.uuid4()}")

    def upload_data(self, frame):
        path_s3 = f"s3://{self.master_bucket['bucket_name']}/{self.master_bucket['client_id']}/{self.master_bucket['database']}/{self.from_source['table_name']}"
        partition = self.glue_job.args['schema']['particion_master']
        frame.toDF().write.partitionBy(partition).mode("append").parquet(path_s3)


    @staticmethod
    def generate_dates_partitions(start_date_str, end_date_str, prefix=''):
        start_date = datetime.strptime(start_date_str, "%Y-%m-%d")
        end_date = datetime.strptime(end_date_str, "%Y-%m-%d")

        result = []
        current_date = start_date

        while current_date <= end_date:
            year, month, day = current_date.year, current_date.month, current_date.day

            # Check for a complete year
            if current_date.month == 1 and current_date.day == 1:
                next_year_date = datetime(year + 1, 1, 1)
                last_day_of_year = datetime(year, 12, 31)
                if last_day_of_year <= end_date:
                    result.append(f"{prefix}year={year}")
                    current_date = next_year_date
                    continue

            # Full month check
            if day == 1:
                # Handle December to January transition
                if month == 12:
                    next_month_start = datetime(year + 1, 1, 1)
                else:
                    next_month_start = datetime(year, month + 1, 1)

                if next_month_start <= end_date + timedelta(days=1):
                    result.append(f"{prefix}year={year}/month={str(month).zfill(2)}")
                    current_date = next_month_start
                    continue

            # Individual day
            result.append(f"{prefix}year={year}/month={str(month).zfill(2)}/day={str(day).zfill(2)}")
            current_date += timedelta(days=1)
        return result



