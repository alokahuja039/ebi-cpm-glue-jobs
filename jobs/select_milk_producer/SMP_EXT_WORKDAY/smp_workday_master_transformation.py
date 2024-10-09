import sys
from pathlib import Path
import boto3
from awsglue.utils import getResolvedOptions
import json
from common.mastering.mastering_process import GetAndUploadMaster
from common.tools.init_job import InitGlueJob

args = getResolvedOptions(sys.argv, ['JOB_NAME', 'configuration'])
job_name = args['JOB_NAME']
args = json.loads(args['configuration'])
args['JOB_NAME'] = job_name
glue_job = InitGlueJob(args['JOB_NAME'], args)
logger = glue_job.glue_context.get_logger()
import logging

logger = logging.getLogger()
logger.setLevel(logging.DEBUG)
data = args['data']
logger.info('tipo')
logger.info(type(data))
logger.info('el dato')
logger.info(str(data))
i = 0
for args in data:
    logger = glue_job.glue_context.get_logger()
    args['JOB_NAME'] = job_name
    glue_job.args = args
    athena = args['from_source']
    master_bucket = args['master_bucket']

    logger.info("s3_key: aver si aparece")
    master_controller = GetAndUploadMaster(glue_job, master_bucket, athena)
    AWSGlueDataCatalog_node = master_controller.get_data()
    logger.info("Minim")
    # logger.info(AWSGlueDataCatalog_node)
    logger.info(f"contador {AWSGlueDataCatalog_node.count()}")
    if AWSGlueDataCatalog_node.count() > 0:
        logger.info("soy mayor a 0")
        mapping = master_controller.create_schema_map()
        logger.info("pase map")
        ChangeSchema_node = master_controller.mapping_process(AWSGlueDataCatalog_node, mapping)
        logger.info("pase mapping proces")
        # Add any logic to derive required prefix based on year/month/day
        # prefix = athena['additional_options'].replace(' and ','/').replace(' ','').replace("'",'')
        # prefix = f"s3://{master_bucket['client_id']}/data/{master_bucket['database']}/{athena['table_name']}/{prefix}/"
        # i = i+1
        # glue_job.glue_context.purge_s3_path(prefix,{"retentionPeriod":0},transformation_ctx=f"delete_file_{i}")
        # s3_res = boto3.resource('s3')
        # bucket = master_bucket['client_id']
        # Add any logic to derive required prefix based on year/month/day
        # prefix = f"data/{master_bucket['database']}/{athena['table_name']}/{prefix}/"

        # s3_res.Bucket(bucket).objects.filter(Prefix=prefix).delete()
        # Borrado antes de subir data
        client = boto3.client('s3')
        bucket = master_bucket['bucket_name']
        paginator = client.get_paginator('list_objects_v2')
        prefix = athena['additional_options'].replace(' and ', '/').replace(' ', '').replace("'", '')
        if prefix != '':
            prefix = f'{prefix}/'
        prefix = f"{master_bucket['client_id']}/{master_bucket['database']}/{athena['table_name']}/{prefix}"
        logger.info(f"el prefix {prefix} y bucket {bucket}")
        pages = paginator.paginate(Bucket=bucket, Prefix=prefix)
        particulars = []
        for page in pages:
            if 'Contents' in page:
                names = page['Contents']
                for name in names:
                    client.delete_object(Bucket=bucket, Key=name['Key'])
        AmazonS3_node1725925062981 = master_controller.upload_data(ChangeSchema_node)

        # getting all the content/file inside the bucket.
        paginator = client.get_paginator('list_objects_v2')
        pages = paginator.paginate(Bucket=bucket, Prefix=prefix)
        particulars = []
        for page in pages:
            if 'Contents' in page:
                names = page['Contents']
                particulars = [name['Key'] for name in names if 'part-block-0-0-r-000' in name['Key']] + particulars
            else:
                logger.info(f"la pagina es no contiene {str(page)}")
        logger.info(f"particulares {str(particulars)}")
        # Find out the prefix of part-000* because we want to retain the partitions schem
        location = [f'{Path(particular).parent}/' for particular in particulars]
        logger.info(f"localicaciones {str(location)}")
        # Constrain - copy_object has limit of 5GB.datepartition=20190131
        for key, particular in enumerate(particulars):
            client.copy_object(Bucket=bucket, CopySource=bucket + "/" + particular,
                               Key=f"{location[key]}{athena['table_name']}_{key}.parquet")
            client.delete_object(Bucket=bucket, Key=particular)
        logger.info("pase upload_data proces")
glue_job.job.commit()