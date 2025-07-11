import uuid
from typing import Dict, Any

from common.process_data.data_process import GetAndUploadData
from common.tools.init_job import InitGlueJob
from awsglue.transforms import ApplyMapping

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

    def __init__(self,glue_job: InitGlueJob, table: Dict[str, Any], connection: Dict[str, str], bucket: Dict[str, Any], chunksize: int) -> None:

        super().__init__(glue_job)
        self.bucket_scope = bucket['scope']
        self.table = table
        self.connection = connection
        if not self.table.get('name_query'):
            self.table['name_query'] = table['name']
            self.table['name'] = table['name'].replace(' ', '_').replace('"', '')
        self.bucket = bucket
        self.chunksize = chunksize
        self.schema = connection.get("schema") if connection.get("schema") else table['schema']
        self.database = connection["database"]
        self.format_date = "%Y-%m-%d"
        self.bucket_name = bucket['name']


    def mapping_process(self, frame, mapping=None):
        if mapping is None:
            mapping = self.create_schema_map()
        self.log.info(f"mapa: {mapping}")
        return ApplyMapping.apply(frame=frame
                                  ,

                                  mappings=mapping,
                                  transformation_ctx=f"ChangeSchema_node{uuid.uuid4()}")


    def _get_extraction_type(self) -> None:
        """Selects the type of extraction to be performed based on the extraction_type property of each table.

        Raises
        ------
        error
            Raised when any method fails, execution is stopped for that table in execution.
        """
        logging.info("****************** STARTING DATA EXTRACTION ******************")

        conn = SqlServer(self.connection)
        if self.table["extraction_type"] == "bulk":
            self._process_bulk_data(conn)
        elif self.table["extraction_type"] == "d-n":
            self.process_d_n_data(conn)
        elif self.table["extraction_type"] == "range_date":
            self._process_range_date_data(conn)

        elif self.table["extraction_type"] == "series_date":
            self._process_series_data(conn)

        elif self.table["extraction_type"] == "full":
            self._process_full_data(conn)

        elif self.table["extraction_type"] == "perday":
            self._process_per_day_data(conn)
        logging.info("****************** ENDING DATA EXTRACTION ******************")

    def _process_bulk_data(self, conn) -> None:
        """Logic for BULK type extraction where a complete extraction of the data is performed
            for each partition date(in descending order) in the table to be processed.
        """
        logging.info("****************** START EXTRACT: BULK ******************")

        query = (
            f"SELECT distinct {self.table['partition_field']} FROM {self.schema}."
            f"{self.table['name_query']} ORDER BY {self.table['partition_field']} DESC"
        )

        list_date = conn._get_dataframe(query)
        for d in list_date.iloc:
            date_exc = d[0]
            query_exc = (
                f"SELECT {self.table['columns_to_extract']} FROM {self.schema}.{self.table['name_query']} "
                f"WHERE {self.table['partition_field']} = '{date_exc}'"
            )
            logging.info(f"***** Query: {query_exc}")

            data_exc = conn._get_dataframe(query_exc, chunksize=self.chunksize)
            self._process_rows(data_exc, date_exc)
            del data_exc
        del list_date

    def process_d_n_data(self, conn) -> None:
        self.table["start_date"] = today_less_n(self.table['n_days'] + 1, self.format_date)
        self.table["end_date"] = get_date_t_1(self.format_date)
        self._process_range_date_data(conn)

    def _process_range_date_data(self, conn) -> None:
        """Logic for RANGE DATE type extraction where an extraction is performed given
            a range of dates to be extracted.
        """
        logging.info("****************** START EXTRACT: RANGE DATE ******************")

        start_date = self._convert_dates(self.table["start_date"])
        end_date = self._convert_dates(self.table["end_date"])
        query = (
            f"SELECT distinct {self.table['partition_field']} FROM {self.schema}.{self.table['name_query']} "
            f"WHERE ( {self.table['partition_field']} BETWEEN '{start_date}' AND '{end_date}' ) "
            f"ORDER BY {self.table['partition_field']} DESC"
        )

        list_date = conn._get_dataframe(query)
        for d in list_date.iloc:
            date_exc = d[0]
            logging.info(
                f"****************** Query data from date: {date_exc} ******************"
            )

            date_converted = self._convert_dates(date_exc)
            query_exc = (
                f"SELECT {self.table['columns_to_extract']} FROM {self.schema}.{self.table['name_query']} "
                f"WHERE ({self.table['partition_field']} = '{date_converted}')"
            )
            logging.info(f"***** Query: {query_exc}")

            data_exc = conn._get_dataframe(query_exc, chunksize=self.chunksize)
            self._process_rows(data_exc, date_exc)
            del data_exc
        del list_date

    def _process_series_data(self, conn) -> None:
        """Logic for SERIES DATE type extraction where an extraction is performed given
            certain specific dates to be extracted.
        """
        logging.info("****************** START EXTRACT: SERIES DATE ******************")
        for date_exc in self.table["list_dates"]:
            logging.info(
                f"****************** Query data from date: {date_exc} ******************"
            )
            date_converted = self._convert_dates(date_exc)
            query_exc = (
                f"SELECT {self.table['columns_to_extract']} FROM {self.schema}.{self.table['name_query']} "
                f"WHERE {self.table['partition_field']} = '{date_converted}' ORDER BY {self.table['partition_field']} DESC"
            )
            logging.info(f"***** Query: {query_exc}")

            data_exc = conn._get_dataframe(query_exc, chunksize=self.chunksize)
            self._process_rows(data_exc, date_exc)
            del data_exc

    def _process_per_day_data(self, conn) -> None:
        """Logic for PERDAY type extraction where data is extracted with the date of the current day to be
            extracted(delta T1) or with the date of a day prior to the day of execution(delta T-1).
        """
        logging.info(
            f"****************** START EXTRACT: PERDAY {self.table['delta_type']} ******************"
        )

        if self.table["delta_type"] == "t1":
            date_delta = get_date_now(self.format_date)
        elif self.table["delta_type"] == "t-1":
            date_delta = get_date_t_1(self.format_date)
        else:
            raise AirflowException(f'Unknown delta_type value: {self.table["delta_type"]}')
        date_exc = self._convert_dates(date_delta)
        query_exc = (
            f"SELECT {self.table['columns_to_extract']} FROM {self.schema}.{self.table['name_query']} "
            f"WHERE {self.table['partition_field']} = '{date_exc}'"
        )
        logging.info(f"***** Query: {query_exc}")

        data_exc = conn._get_dataframe(query_exc, chunksize=self.chunksize)
        self._process_rows(data_exc, date_delta)
        del data_exc

    def _process_full_data(self, conn) -> None:
        """Logic for FULL type extractions where extractions are divided depending
            on the complexity of the table to be extracted: standard or row_number
        """
        logging.info("****************** START EXTRACT: FULL ******************")
        date_exc = get_date_now(self.format_date) if self.table["is_hash"] is False else get_date_t_1(self.format_date)
        real_count_rows = self._get_total_rows(conn)

        if self.table["complexity"] == "standard":
            logging.info(
                "****************** Extract Complexity: Standard ******************"
            )
            query_exc = f" SELECT {self.table['columns_to_extract']} FROM {self.schema}.{self.table['name_query']}"
            logging.info(f"***** Query: {query_exc}")
            data_exc = conn._get_dataframe(query_exc, chunksize=self.chunksize)
            self._process_rows(data_exc, date_exc)
            del data_exc
        else:
            logging.info(
                "****************** Extract Complexity: Row Number ******************"
            )
            self._proces_row_number_data(date_exc, real_count_rows, conn)
        del real_count_rows

    def _proces_row_number_data(self, date_exc: Any, real_count_rows: pd.DataFrame, conn) -> None:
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
        while row_numbers < real_count_rows.iat[0, 0]:
            logging.info(
                f"****************** Query data from row number {row_numbers} to {offset} ******************"
            )

            query_exc = (
                f"WITH extraccion_table AS (SELECT {self.table['columns_to_extract']}, ROW_NUMBER() "
                f"OVER ( ORDER BY {self.table['partition_field']} ) row_num FROM {self.schema}.{self.table['name_query']}) "
                f"SELECT * FROM extraccion_table WHERE row_num > {row_numbers} and row_num <= {offset}"
            )
            logging.info(f"***** Query: {query_exc}")

            data_exc = conn._get_dataframe(query_exc, chunksize=self.chunksize)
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

    def _process_rows(self, data: pd.DataFrame, date_exc: Any, index_iterator: int = 0) -> None:
        """The dataframe obtained is iterated by row, each row is converted to string and the store in a
            parquet file, then the control number file is create with the parquet file information and
            subsequently these files are uploaded to MinIO.

        Parameters
        ----------
        data : `pd.DataFrame`
            Dateframe to cast to string and load to MinIO.
        date_exc: `Any`
            Extraction date.
        index_iterator: `int`, optional
            Flag that indicate the iterations to make.
        """
        interator = index_iterator
        count_rows = 0

        for row in data:
            if len(row.index) != 0:
                row_convert = self.data_transformation.cast_dataframe(row, self.table['name'], "raw")
                interator = interator + 1
                count_rows += len(row_convert)
                logging.info(f"********** Iteration: {interator}")
                logging.info(f"********** Converted rows: {count_rows}")

                doc_parquet = f"{self.table['name']}_{interator}.parquet"
                key_parquet = self._get_partition_key(date_exc, self.table["source_name"],
                                                      self.table["name"], self.bucket_scope, doc_parquet)
                logging.info(
                    "****************** Loading Parquet to S3 ******************"
                )

                self._put_s3_bucket(key_parquet,
                                    row_convert.to_parquet(index=False, use_deprecated_int96_timestamps=True))
                del row_convert, row
            else:
                raise AirflowFailException(f"No records where found for date: {date_exc}")
        del data

    @staticmethod
    def _get_partition_key(date_exc: Any, business: str, table: str, bucket_scope: str, file: str) -> str:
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
        file: `str`
            File name to load.

        Returns
        -------
        key: `str`
            Key name to load.
        """
        date_exc = str(date_exc).split("-")
        partitions = f"year={date_exc[0]}/month={date_exc[1]}/day={date_exc[2]}"
        key = f"{bucket_scope}{business}/{table}/{partitions}/{file}"
        return key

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
        logging.info(f"Loading Parquet in -> {self.bucket_name}:{key}")
        value_as_a_stream = io.BytesIO(bytes_data)
        self.s3_raw.load_file_obj(file_obj=value_as_a_stream,
                                  key=key,
                                  bucket_name=self.bucket_name,
                                  replace=True,
                                  encrypt=True)

        logging.info("****************** ENDING LOADING ******************")

    def _get_total_rows(self, conn, date_exc: Any = None) -> pd.DataFrame:
        """Performs a query to the data source to find out how many records
            exist in total for a given date or, if not given, in general.

        Parameters
        ----------
        date_exc: `str`, optional
            Query date.

        Returns
        -------
        `pd.DataFrame`
            Dataframe with the query result.
        """
        query_count = f"SELECT COUNT(1) FROM {self.schema}.{self.table['name_query']}"
        if self.table["extraction_type"] != "full":
            query_count += f" WHERE {self.table['partition_field']} = '{date_exc}'"

        return conn._get_dataframe(query_count)


class ExtractionTypeHandler:
    def __init__(self, metadata_governance: List, tables: List, connection) -> None:
        self.metadata_governance = metadata_governance
        self.tables = tables
        self.connection = connection

    def _get_extraction_type_metadata(self) -> Dict[str, List]:
        metadata_daily = []
        metadata_others = []
        for table in self.tables:
            i = 0
            for metadata in self.metadata_governance:
                if table["name"] == os.path.splitext(os.path.basename(metadata["metadata_path"]))[0]:
                    logging.info(f"******* GETTING TYPE EXTRACTION METADATA FROM TABLE {table['name']} ********")
                    if table["extraction_type"] == "perday":
                        metadata["date"] = get_date_now(FORMAT_MASTER) if table["delta_type"] == "t1" else get_date_t_1(
                            FORMAT_MASTER)
                        metadata["table_core"] = table
                        metadata_daily.append(metadata)
                    elif table["extraction_type"] == "full":
                        metadata["date"] = get_date_now(FORMAT_MASTER)
                        metadata["table_core"] = table
                        metadata_daily.append(metadata)
                    else:
                        metadata["date"] = self._get_dates_mastering(table)
                        if len(metadata["date"]) > 0:
                            metadata["table_core"] = table
                            metadata_others.append(metadata)
                        else:
                            logging.info(f"**** NO DATES TO PROCESS FOR {table['name']} **********")
                            self.metadata_governance.pop(i)
                            break
                    logging.info("******* ENDING TYPE EXTRACTION METADATA *********")
                    self.metadata_governance.pop(i)
                    break
                i = i + 1

        return {"metadata_daily": metadata_daily, "metadata_others": metadata_others}

    def _get_dates_mastering(self, table: Dict) -> List:
        mastering_dates = []
        conn = SqlServer(self.connection)
        if table["extraction_type"] == "series_date":
            for date_exc in table["list_dates"]:
                date = datetime.strptime(date_exc, FORMAT_RAW).strftime(FORMAT_MASTER)
                mastering_dates.append(date)
        else:
            query = f"SELECT distinct {table['partition_field']} FROM {self.connection['schema']}.{table['name']}"
            if table["extraction_type"] == "bulk":
                query += f" ORDER BY {table['partition_field']} DESC"
            else:
                start_date = table["start_date"]
                end_date = table["end_date"]

                query += f" WHERE ( {table['partition_field']} BETWEEN '{start_date}' AND '{end_date}' )" \
                         f" ORDER BY {table['partition_field']} DESC"
            logging.info(f"query: {query}")
            list_date = pd.read_sql_query(query, conn)
            for date in list_date.iloc:
                date_exc = date[0]
                date = datetime.strptime(date_exc, FORMAT_RAW).strftime(FORMAT_MASTER)
                mastering_dates.append(date)
            del list_date
        mastering_dates = [*set(mastering_dates)]
        return mastering_dates