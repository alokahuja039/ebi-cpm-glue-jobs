import io
import uuid
from typing import Dict, Any, Tuple

import pandas as pd

from common.connect.database_connect import SqlServer
from common.format.dateutil import get_date_now, get_date_t_1, today_less_n
from common.process_data.data_process import GetAndUploadData
from common.tools.init_job import InitGlueJob
from awsglue.transforms import ApplyMapping
from awsglue.dynamicframe import DynamicFrame

class GetAndUploadRaw(GetAndUploadData):
    """
    Extraction and upload to MinIO raw based on the extraction type.

    Parameters
    ----------
    bucket_scope : `str`
        Bucket key root where the parquet number files will be stored.
    table : `Dict`
        Dictionary that stores all the related information about the table to process.
    bucket : `Dict`
        Bucket name where the parquet/control number files will be stored.
    chunksize : `int`
        Number of rows to include in each chunk.
    control_number_path : `str`
        Bucket key root where the control number files will be stored
    minio_raw: `Minio object`
        Minio raw client.
    """

    def __init__(self,glue_job: InitGlueJob, table: Dict[str, Any], conn_data: Dict[str, str], bucket: Dict[str, Any], schema_structure: Dict[str,Any], chunksize) -> None:

        super().__init__(glue_job)
        self.bucket_scope = bucket['scope']
        self.table = table
        if not self.table.get('name_query'):
            self.table['name_query'] = table['name']
            self.table['name'] = table['name'].replace(' ', '_').replace('"', '')
        self.bucket = bucket
        self.schema = conn_data.get("schema") if conn_data.get("schema") else table['schema']
        self.schema_structure = schema_structure
        self.database = conn_data["database"]
        self.format_date = "%Y-%m-%d"
        self.bucket_name = bucket['name']
        self.chunksize = chunksize
        self.conn = SqlServer(glue_job, conn_data )


    def _get_extraction_type(self) -> None:
        """Selects the type of extraction to be performed based on the extraction_type property of each table.

        Raises
        ------
        error
            Raised when any method fails, execution is stopped for that table in execution.
        """
        self.log.info("****************** STARTING DATA EXTRACTION ******************")
        if self.table["extraction_type"] == "bulk":
            self._process_bulk_data()
        elif self.table["extraction_type"] == "d-n":
            self.process_d_n_data()
        elif self.table["extraction_type"] == "range_date":
            self._process_range_date_data()

        elif self.table["extraction_type"] == "series_date":
            self._process_series_data()

        elif self.table["extraction_type"] == "full":
            self._process_full_data()

        elif self.table["extraction_type"] == "perday":
            self._process_per_day_data()
        self.log.info("****************** ENDING DATA EXTRACTION ******************")

    def _process_bulk_data(self) -> None:
        """Logic for BULK type extraction where a complete extraction of the data is performed
            for each partition date(in descending order) in the table to be processed.
        """
        self.log.info("****************** START EXTRACT: BULK ******************")

        query = (
            f"SELECT distinct {self.table['partition_field']} FROM {self.schema}."
            f"{self.table['name_query']}"
        )
        list_date = self.conn._get_dataframe(query,self.table['name_query'])
        list_date = list_date.toDF().orderBy(self.table['partition_field'], descending=True).collect()
        for d in list_date:
            date_exc = d[self.table['partition_field']]
            query_exc = (
                f"SELECT {self.table['columns_to_extract']} FROM {self.schema}.{self.table['name_query']} "
                f"WHERE {self.table['partition_field']} = '{date_exc}'"
            )
            self.log.info(f"***** Query: {query_exc}")
            extra_conf = {"fetchsize":self.chunksize}
            data_exc = self.conn._get_dataframe(query_exc,f"{self.schema}.{self.table['name_query']}", extra_conf=extra_conf)
            self._process_rows(data_exc, date_exc)
            del data_exc
        del list_date

    def process_d_n_data(self) -> None:
        self.table["start_date"] = today_less_n(self.table['n_days'] + 1, self.format_date)
        self.table["end_date"] = get_date_t_1(self.format_date)
        self._process_range_date_data()

    def _process_range_date_data(self) -> None:
        """Logic for RANGE DATE type extraction where an extraction is performed given
            a range of dates to be extracted.
        """
        self.log.info("****************** START EXTRACT: RANGE DATE ******************")

        start_date = self._convert_dates(self.table["start_date"])
        end_date = self._convert_dates(self.table["end_date"])
        query = (
            f"SELECT distinct {self.table['partition_field']} FROM {self.schema}.{self.table['name_query']} "
            f"WHERE ( {self.table['partition_field']} BETWEEN '{start_date}' AND '{end_date}' ) "
        )

        list_date = self.conn._get_dataframe(query, self.table['name_query'])
        list_date = list_date.toDF().orderBy(self.table['partition_field'], descending=True).collect()
        for d in list_date:
            date_exc = d[self.table['partition_field']]
            self.log.info(
                f"****************** Query data from date: {date_exc} ******************"
            )

            date_converted = self._convert_dates(date_exc)
            query_exc = (
                f"SELECT {self.table['columns_to_extract']} FROM {self.schema}.{self.table['name_query']} "
                f"WHERE ({self.table['partition_field']} = '{date_converted}')"
            )
            self.log.info(f"***** Query: {query_exc}")
            extra_conf = {"fetchsize": self.chunksize}
            data_exc = self.conn._get_dataframe(query_exc, f"{self.schema}.{self.table['name_query']}",
                                                extra_conf=extra_conf)
            self._process_rows(data_exc, date_exc)
            del data_exc
        del list_date

    def _process_series_data(self) -> None:
        """Logic for SERIES DATE type extraction where an extraction is performed given
            certain specific dates to be extracted.
        """
        self.log.info("****************** START EXTRACT: SERIES DATE ******************")
        for date_exc in self.table["list_dates"]:
            self.log.info(
                f"****************** Query data from date: {date_exc} ******************"
            )
            date_converted = self._convert_dates(date_exc)
            query_exc = (
                f"SELECT {self.table['columns_to_extract']} FROM {self.schema}.{self.table['name_query']} "
                f"WHERE {self.table['partition_field']} = '{date_converted}'"
            )
            self.log.info(f"***** Query: {query_exc}")

            extra_conf = {"fetchsize": self.chunksize}
            data_exc = self.conn._get_dataframe(query_exc, f"{self.schema}.{self.table['name_query']}",
                                                extra_conf=extra_conf)
            self._process_rows(data_exc, date_exc)
            del data_exc

    def _process_per_day_data(self) -> None:
        """Logic for PERDAY type extraction where data is extracted with the date of the current day to be
            extracted(delta T1) or with the date of a day prior to the day of execution(delta T-1).
        """
        self.log.info(
            f"****************** START EXTRACT: PERDAY {self.table['delta_type']} ******************"
        )

        if self.table["delta_type"] == "t1":
            date_delta = get_date_now(self.format_date)
        elif self.table["delta_type"] == "t-1":
            date_delta = get_date_t_1(self.format_date)
        else:
            raise ValueError(f'Unknown delta_type value: {self.table["delta_type"]}')
        date_exc = self._convert_dates(date_delta)
        query_exc = (
            f"SELECT {self.table['columns_to_extract']} FROM {self.schema}.{self.table['name_query']} "
            f"WHERE {self.table['partition_field']} = '{date_exc}'"
        )
        self.log.info(f"***** Query: {query_exc}")

        extra_conf = {"fetchsize": self.chunksize}
        data_exc = self.conn._get_dataframe(query_exc, f"{self.schema}.{self.table['name_query']}",
                                            extra_conf=extra_conf)
        self._process_rows(data_exc, date_delta)
        del data_exc

    def _process_full_data(self) -> None:
        """Logic for FULL type extractions where extractions are divided depending
            on the complexity of the table to be extracted: standard or row_number
        """
        self.log.info("****************** START EXTRACT: FULL ******************")
        date_exc = get_date_now(self.format_date) if self.table["is_hash"] is False else get_date_t_1(self.format_date)


        if self.table["complexity"] == "standard":
            self.log.info(
                "****************** Extract Complexity: Standard ******************"
            )
            query_exc = f" SELECT {self.table['columns_to_extract']} FROM {self.schema}.{self.table['name_query']}"
            self.log.info(f"***** Query: {query_exc}")
            extra_conf = {"fetchsize": self.chunksize}
            data_exc = self.conn._get_dataframe(query_exc,f"{self.schema}.{self.table['name_query']}", extra_conf=extra_conf)
            self._process_rows(data_exc, date_exc)
            del data_exc
        else:

            self.log.info(
                "****************** Extract Complexity: Row Number ******************"
            )
            real_count_rows = self._get_total_rows()
            self._proces_row_number_data(date_exc, real_count_rows, self.conn)
            del real_count_rows

    def _proces_row_number_data(self, date_exc: Any, real_count_rows: DynamicFrame, conn) -> None:
        """Logic for the extraction of type ROW NUMBER where the SQLServer ROW_NUMBER function
            is applied to extract data by sequential partitions.

        Parameters
        ----------
        date_exc : `Any`
            Date of data extraction.
        real_count_rows: `pd.DataFrame`
            Total data source records.
        """
        row_numbers = 0
        offset = self.chunksize
        index_iterator = 0

        while row_numbers < real_count_rows.toDF().collect()[0][0]:
            self.log.info(
                f"****************** Query data from row number {row_numbers} to {offset} ******************"
            )

            query_exc = (
                f"WITH extraccion_table AS (SELECT {self.table['columns_to_extract']}, ROW_NUMBER() "
                f"OVER ( ORDER BY {self.table['partition_field']} ) row_num FROM {self.schema}.{self.table['name_query']}) "
                f"SELECT * FROM extraccion_table WHERE row_num > {row_numbers} and row_num <= {offset}"
            )
            self.log.info(f"***** Query: {query_exc}")
            data_exc = conn._get_dataframe(query_exc, f"{self.schema}.{self.table['name_query']}", extra_conf={"fetchsize": self.chunksize})
            data_exc = data_exc.drop_fields('row_num')
            self._process_rows(data=data_exc, date_exc=date_exc, index_iterator=index_iterator)
            row_numbers = offset
            offset += self.chunksize
            index_iterator += 1
            del data_exc
        del real_count_rows

    def _convert_dates(self, original_date: Any) -> Any:
        """Perform conversions between different types of dates for later use in queries.

        Parameters
        ----------
         : `Any`
            Date to convert.

        Returns
        -------
        new_date: `Any`
            Date converted.
        """
        return original_date

    def _process_rows(self, data: DynamicFrame, date_exc: Any, index_iterator:int = None) -> None:
        self.log.info(
            "****************** Loading Parquet to S3 ANTES ******************"
        )
        schema_map = self.create_schema_map(self.schema_structure)
        row_convert = self.mapping_process(data, schema_map)
        key_parquet,key_del, row_convert = self._get_partition_key(row_convert, date_exc, self.table["source_name"],
                                                      self.table["name"], self.bucket_scope, self.bucket_name)
        self.log.info(
            "****************** Loading Parquet to S3 ******************"
        )
        if index_iterator in [None, 0]:
            self.delete_info_s3(self.bucket_name, key_del)
        partitions_array = []
        for partition in self.schema_structure['partition']:
            partitions_array.append(partition['fieldName'])
        self.log.info(
            f"****************** Loading Parquet to S3 ****************** {key_parquet} partition {partitions_array}"
        )
        self.upload_data(row_convert, key_parquet, partitions_array)

    def _get_partition_key(self, data:DynamicFrame, date_exc: Any, business: str, table: str, bucket_scope: str, bucket_name: str) -> Tuple[str, str, DynamicFrame]:
        """Create the partition keys for MinIO for both the loading and validation paths.

        Parameters
        ----------
        date_exc: `Any`
            Extraction date.
        business: `str`
            Data source identifier.
        table: `str`
            Table name.
        bucket_scope: `str`
            Bucket key root.

        Returns
        -------
        key: `Tuple[str, DynamicFrame]`
            Key name to load.
        """
        date_exc = str(date_exc).split("-")
        sql_query = f'''
                    select *,
                    	'{date_exc[0]}' as year,
                    	'{date_exc[1]}' as month,
                    	'{date_exc[2]}' as day
                    	from table_origen
                    '''
        table_with_partitions = self.spark_data_t.sparkSqlQuery(query=sql_query,
                                                                mapping={"table_origen": data},
                                                                transformation_ctx=f"{uuid.uuid4()}")
        key = f"s3://{bucket_name}/{bucket_scope}{business}/{table}_test"
        partitions = f"year={date_exc[0]}/month={date_exc[1]}/day={date_exc[2]}"
        key_del = f"{bucket_scope}{business}/{table}_test/{partitions}/"
        return key, key_del, table_with_partitions

    def _put_s3_bucket(self, key: str, bytes_data: bytes) -> None:
        """Performs the upload of parquet data files to s3 bucket.

        Parameters
        ----------
        key: `str`
            Bucket key which indicates in which path
            of the bucket the files will be saved.
        bytes_data: `bytes`
            Data to be stored in bytes.
        """
        self.log.info(f"Loading Parquet in -> {self.bucket_name}:{key}")
        value_as_a_stream = io.BytesIO(bytes_data)
        self.s3_raw.load_file_obj(file_obj=value_as_a_stream,
                                  key=key,
                                  bucket_name=self.bucket_name,
                                  replace=True,
                                  encrypt=True)

        self.log.info("****************** ENDING LOADING ******************")

    def _get_total_rows(self, date_exc: Any = None)-> DynamicFrame:
        """Performs a query to the data source to find out how many records
            exist in total for a given date or, if not given, in general.

        Parameters
        ----------
        date_exc: `str`, optional
            Query date.

        Returns
        -------
        `DynamicFrame`
            DynamicFrame with the query result.
        """
        table_name = f"{self.schema}.{self.table['name_query']}"
        query_count = f"SELECT COUNT(1) FROM {table_name}"
        if self.table["extraction_type"] != "full":
            query_count += f" WHERE {self.table['partition_field']} = '{date_exc}'"

        return self.conn._get_dataframe(query_count,table_name)


