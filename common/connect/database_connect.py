import logging
import pandas as pd
from typing import  Dict, Any

from common.tools.init_job import InitGlueJob
from awsglue.dynamicframe import DynamicFrame

class SqlServer:
    """
    A singleton class to represent SQL Server connection handler.

    Parameters
    ----------
    config : `Dict`
        Dictionary with the necessary data to connect to SQL Server.
    """
    def __init__(self, glue_job: InitGlueJob, config: Dict[str, str]):
        self.glue_job = glue_job
        self.config = config
        self.spark = self.glue_job.spark_session
        self.__jdbc_conf = self.glue_job.glue_context.extract_jdbc_conf(connection_name=self.config['connection_name'])
        self.__url = self.__jdbc_conf["fullUrl"]
        self.__user = self.__jdbc_conf["user"]
        self.__password = self.__jdbc_conf["password"]



    def _get_url(self) -> str:
        """
        Create the JDBC url for the connection depending on the optional
        properties databaseName and useLOBs.

        Returns
        -------
        base_url: `str`
            JDBC url.
        """

        base_url = self.__url
        if base_url.endswith(";"):
            base_url = base_url[:-1]
        if bool(self.config.get("use_lobs")):
            base_url += f";useLOBs={self.config['use_lobs']}"
        return base_url


    def _table_exist(self, table, schema) -> bool:
        """
        Check if certain table exist in the indicated schema by launching a query.

        Returns
        -------
        True|False: `bool`
            Boolean expression which tells if the query return a result.
        """
        df = self._get_dataframe(
            f"SELECT COUNT(*) FROM INFORMATION_SCHEMA.TABLES WHERE table_schema = '{schema}' AND table_name = '{table}'",
            table_name=table).toDF().toPandas()
        return bool(df.iat[0, 0])

    def _get_dataframe(self, query: str, **kwargs) -> DynamicFrame:
        """
        Read SQL query into a DataFrame.

        Parameters
        ----------
        query : `str`
            SQL expression to query.

        Returns
        -------
        df: `pd.DataFrame`
           DataFrame corresponding to the result set of the query string.
        """

        table_name = kwargs['table_name']
        logging.info(f"***SQL Server: Executing Query create_dynamic_frame {query} ************")


        return self.glue_job.glue_context.create_dynamic_frame.from_options(
            connection_type="sqlserver",
            connection_options={
                "useConnectionProperties": "true",
                "connectionName": self.config['connection_name'],
                "dbtable": table_name,
                "sampleQuery": query
            },
            transformation_ctx="MicrosoftSQLServer_node"
        )






    def _get_dataframe_spark(self, query: str, table_name:str, extra_conf:Dict[str,Any]=None) -> DynamicFrame:
        """
        Read SQL query into a DataFrame.

        Parameters
        ----------
        query : `str`
            SQL expression to query.

        Returns
        -------
        df: `pd.DataFrame`
           DataFrame corresponding to the result set of the query string.
        """
        logging.info(f"***SQL Server: Executing Query {query} ************")

        if extra_conf is None:
            extra_conf = {}
        read_options = {
            "user": self.__user,
            "password": self.__password,
            "url": self._get_url(),
            "dbtable": f"({query}) as {table_name}",
            **extra_conf
        }

        df =self.spark.read.format("jdbc").options(**read_options).load()

        return DynamicFrame.fromDF(df, self.glue_job.glue_context, "dyf_result")





