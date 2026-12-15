from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from src.base_pipeline import BasePipeline

class BronzeTaxiPipeline(BasePipeline):
    def __init__(self, spark, source_table: str, target_table: str):
        super().__init__(spark, target_table)  # Call parent __init__
        self.source_table = source_table

    def extract(self) -> DataFrame:
        # Read directly from Unity Catalog sample table using PySpark
        return self.spark.table(self.source_table)

    def transform(self, df: DataFrame) -> DataFrame:
        # Bronze rule: Do NOT delete or alter business values.
        # Only add audit metadata so we know WHEN the data arrived.
        return df.withColumn("ingested_at", F.current_timestamp())