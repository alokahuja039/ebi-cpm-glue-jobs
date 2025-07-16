import sys
from datetime import datetime
from awsglue.utils import getResolvedOptions
import json
from common.process_data.data_process import GetAndUploadData
from common.process_data.raw_process_sql import GetAndUploadRaw
from common.tools.init_job import InitGlueJob
import logging
from common.tools.data_spark import SparkDataTransformation

args = getResolvedOptions(sys.argv, ['JOB_NAME', 'configuration'])
logger2 = logging.getLogger()
logger2.setLevel(logging.INFO)
logger2.info("Logger pruebas de")
job_name = args['JOB_NAME']
# args = json.loads(args['configuration'])
args = {
    'schema': {
        "nombreTabla": "Production Time",
        "campos": [
            {
                "fieldName": "DW_Id",
                "fieldType": "INTEGER"
            },
            {
                "fieldName": "Company",
                "fieldType": "STRING"
            },
            {
                "fieldName": "Event Start",
                "fieldType": "TIMESTAMP"
            },
            {
                "fieldName": "Event End",
                "fieldType": "TIMESTAMP"
            },
            {
                "fieldName": "Notes",
                "fieldType": "STRING"
            },
            {
                "fieldName": "Started By",
                "fieldType": "STRING"
            },
            {
                "fieldName": "Stopped By",
                "fieldType": "STRING"
            },
            {
                "fieldName": "WO Number",
                "fieldType": "STRING"
            },
            {
                "fieldName": "ProductionLineID",
                "fieldType": "INTEGER"
            },
            {
                "fieldName": "Production Line",
                "fieldType": "STRING"
            },
            {
                "fieldName": "Production Date",
                "fieldType": "TIMESTAMP"
            },
            {
                "fieldName": "Shift",
                "fieldType": "STRING"
            },
            {
                "fieldName": "Run Time Minutes",
                "fieldType": "DOUBLE"
            },
            {
                "fieldName": "Labor Minutes",
                "fieldType": "DOUBLE"
            },
            {
                "fieldName": "Event Description",
                "fieldType": "STRING"
            },
            {
                "fieldName": "Line Event",
                "fieldType": "STRING"
            },
            {
                "fieldName": "Item No",
                "fieldType": "STRING"
            },
            {
                "fieldName": "ProductionLineDWID",
                "fieldType": "INTEGER"
            },
            {
                "fieldName": "ItemID",
                "fieldType": "INTEGER"
            },
            {
                "fieldName": "ProductionOrderID",
                "fieldType": "INTEGER"
            },
            {
                "fieldName": "DW_Batch",
                "fieldType": "INTEGER"
            },
            {
                "fieldName": "DW_SourceCode",
                "fieldType": "STRING"
            },
            {
                "fieldName": "DW_TimeStamp",
                "fieldType": "TIMESTAMP"
            }
        ],
        "particion": [
            {
                "fieldName": "year",
                "dataTypeAthena": "STRING"
            },
            {
                "fieldName": "month",
                "dataTypeAthena": "STRING"
            },
            {
                "fieldName": "day",
                "dataTypeAthena": "STRING"
            }
        ],
        "particion_master": [
            {
                "fieldName": "year",
                "dataTypeAthena": "STRING"
            },
            {
                "fieldName": "month",
                "dataTypeAthena": "STRING"
            },
            {
                "fieldName": "day",
                "dataTypeAthena": "STRING"
            }
        ],
        "version": "1",
        "fechaCreacion": "12/08/2024"
    },
    'table': {
                    "schema": "dbo",
                    "name": "\"Production Time\"",
                    "source_name": "DW-DATA",
                    "columns_to_extract": "*",
                    "extraction_type": "full",
                    "complexity": "standard",
                    "is_hash": False,
            "query":""
                },
    'connection': {
        "user": "bsLzpawILr76eXA/nacz2e5AeNZX1H25/NXxfDHI6VX3MMFuO4nywYtGqIIoWwCRXceA2wdovOsNvkb14BpYK/D5LWwwJ77Iwy0IBj5SQOoCfDpwJcn8Nx0eJ7qcD4wpzSuRPtHAbijFtqXju1Y3ED2Eyei52sXHCepSPOC8pABIKKW5L57LZgagycv+LRo73zSqkegks5LBpxoGRf7oKqnsZrk9oC3xQ5WSxB8nkrAyFUeSjyXHE+NVh6F/8oAkucLB2ZcBttcfQuey/3ZFZCnWtxkx8GciFvwHB+p0azlfltBzc6MgtnpuNYXcNkqWNLptsg+ZS2D7scZV+c7icw==",
        "database": "DW-DATA",
        "connection_type": "JDBC",
        "host": "10.70.0.12",
        "port": "1433",
        "use_lobs": "false",
        "connection_name": "SMP_DWH_MHF_SCS",
        "password": "NjU09f2+qSu0ktptDi+lP9rcQnvxGX35lsGcMPDmvkS80daErIj0EgZpxOol0aVxEGl5H/jo6kNBXxrJRh6inC53H/QIzSHebkg136UsXl/faQeLk7fvdjNz8CuarmAooO33jbQ+kJJfX54QnC2U272jr0zDfuJ4D637lUc9AB+Mln2QuiqpTlKrmhrnaQloEvqa4xzdGhD09UnMh5v/YxIp1BBshNQXvCts5U/8UgQouHaB9z1hlRkUt7REiRtdlI0GgHz7NL57nM3THcdhvNUdlALq7mWQfnCQFSaq7Yj+kpEKwTe03o80rGFn7C2BAFL2QHZoPdCXkkHJRbMKpQ==",
        "class_for_name": "com.microsoft.sqlserver.jdbc.SQLServerDriver"
    },
    'bucket': {
            "conn_id": "s3_services",
            "name": "ebi-pro-raw-data",
            "scope": "smp/data/",
            "client_id": "smp/data",
            "database": "DW_DATA",
            "metadata_path": "dags/select_milk_producer/SMP_EXT_MHF_ALL_TABLES/metadata/raw/"
        },
    'chunksize': 10000
}
args['JOB_NAME'] = job_name
glue_job = InitGlueJob(args['JOB_NAME'], args)
glue_context = glue_job.glue_context
logger = glue_job.glue_context.get_logger()

table = args['table']
connection = args['connection']
bucket = args['bucket']
schema = args['schema']
zipcode_dynamicframe=glue_job.glue_context.create_dynamic_frame.from_options(
            connection_type="jdbc",
            connection_options={
                "useConnectionProperties": "true",
                "connectionName": 'SMP_DWH_MHF_SCS',
                "query": 'SELECT * FROM dbo."Production Time"'
            },
            transformation_ctx="MicrosoftSQLServer_node"
        )
zipcode_dynamicframe.toDF().show(10)
data_controller = GetAndUploadRaw(glue_job=glue_job,table=table,conn_data=connection,bucket=bucket,schema_structure=schema)
prcoess = data_controller._get_extraction_type()
glue_job.job.commit()