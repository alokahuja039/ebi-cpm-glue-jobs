import logging
import glob
import pandas as pd
from typing import List, Dict, Any

from common.tools.init_job import InitGlueJob
from awsglue.dynamicframe import DynamicFrame

class SqlServer():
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
        self.drivers = self._get_drivers()
        self.driver_name = self.config["class_for_name"]
        self.__jdbc_conf = self.glue_job.glue_context.extract_jdbc_conf(connection_name=self.config['connection_name'])
        self.__url = self.__jdbc_conf["fullUrl"]
        self.__user = self.__jdbc_conf["user"]
        self.__password = self.__jdbc_conf["password"]
        self.encryptor= None

    
    @classmethod
    def _get_drivers(cls) -> List:
        """
        Retrive a list with the absolut paths where the drivers are.

        Returns
        -------
        root_dir: `List`
            Paths were the drivers are.
        """
        root_dir = "/usr/local/airflow/dags/common/jdbc/*.jar"
        return glob.glob(root_dir)

    def _get_url(self) -> str:
        """
        Create the JDBC url for the connection depending on the optional
        properties databaseName and useLOBs.

        Returns
        -------
        base_url: `str`
            JDBC url.
        """
        base_url = f"jdbc:jtds:sqlserver://{self.__host}:{self.__port}"
        if bool(self.config.get("database")):
            base_url += f";databaseName={self.config['database']}"

        if bool(self.config.get("use_lobs")):
            base_url += f";useLOBs={self.config['use_lobs']}"
        
        return base_url

    def __enter__(self):
        self.cursor = self.__conn.cursor()
        return self
    
    def __exit__(self, exc_type, exc_value, exc_traceback):
        self.cursor.close()
        self.__conn.close()
    
    def _check_connection(self) -> bool:
        """
        Check if we can establish a connection to the database server
        by launching a query.

        Returns
        -------
        True|False: `bool`
            Boolean expression which tells if the query return a result.
        """
        query = "SELECT @@VERSION"
        logging.info("************ SQL Server: Checking Connection ************")
        df = self._get_dataframe(query)
        return bool(df.iat[0, 0])

    def _table_exist(self, table, schema) -> bool:
        """
        Check if certain table exist in the indicated schema by launching a query.

        Returns
        -------
        True|False: `bool`
            Boolean expression which tells if the query return a result.
        """
        df = pd.read_sql(
            f"SELECT COUNT(*) FROM INFORMATION_SCHEMA.TABLES WHERE table_schema = '{schema}' AND table_name = '{table}'",
            self.__conn)
        return bool(df.iat[0, 0])

    def _get_dataframe(self, query: str, table_name:str, extra_conf:Dict[str,Any]=None) -> DynamicFrame:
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
        logging.info(f"*** Connection name {self.config['connection_name']} ************")
        logging.info(f"*** Table name {table_name} ************")

        read_options = {
            "user": self.__user,
            "password": self.__password,
            "url": self.__url,
            "dbtable": f"({query}) as {table_name}",
            **extra_conf
        }

        read_options_ = {
            "partitionColumn": "id",  # columna particionada (entera y balanceada)
            "lowerBound": "1",
            "upperBound": "1000000",
            "numPartitions": "10",  # puedes ajustarlo según el cluster
        }

        df =self.spark.read.format("jdbc").options(**read_options).load()

        return DynamicFrame.fromDF(df, self.glue_job.glue_context, "dyf_result")





