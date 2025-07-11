import logging
import jaydebeapi
import glob
import pandas as pd
from typing import List, Dict

from common.tools.init_job import InitGlueJob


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
        self.drivers = self._get_drivers()
        self.driver_name = self.config["class_for_name"]
        self.__host = self.config["host"]
        self.__port = self.config["port"]
        self.encryptor= Encryption()
        self.__user = self.encryptor.decrypt_data(config["user"])
        self.__password = self.encryptor.decrypt_data(config["password"])
        self.__url = self._get_url()
        self.__conn = jaydebeapi.connect(
            self.driver_name, self.__url,
            [self.__user, self.__password], self.drivers
        )
    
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

    def _get_dataframe(self, query: str, **kwargs) -> pd.DataFrame:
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
        return self.glue_job.glue_context.create_dynamic_frame.from_options(
            connection_type="sqlserver",
            connection_options={
                "useConnectionProperties": "true",
                "connectionName": "Conn",  # Pre-configured connection within AWS Glue
                # Specify your custom SQL query here:
                "query": "SELECT * FROM [Production Order] WHERE ORDER_DATE > '2023-01-01'"
            },
            transformation_ctx="MicrosoftSQLServer_node"
        )


