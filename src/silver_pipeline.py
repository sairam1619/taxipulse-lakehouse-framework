from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from databricks.sdk import WorkspaceClient
from databricks.labs.dqx.engine import DQEngine
from databricks.labs.dqx.rule import DQRowRule
from databricks.labs.dqx import check_funcs
from src.base_pipeline import BasePipeline

class SilverTaxiPipeline(BasePipeline):
    def __init__(self, spark, bronze_table: str, target_table: str, quarantine_table: str):
        super().__init__(spark, target_table)
        self.bronze_table = bronze_table
        self.quarantine_table = quarantine_table
        # Initialize the open-source DQX Engine
        self.dq_engine = DQEngine(WorkspaceClient())

    def extract(self) -> DataFrame:
        return self.spark.table(self.bronze_table)

    def transform(self, df: DataFrame) -> DataFrame:
        # 1. Remove duplicate rows & compute trip duration in minutes
        cleaned_df = (
            df.dropDuplicates()
            .withColumn(
                "trip_duration_min",
                F.round(
                    (F.unix_timestamp("tpep_dropoff_datetime") - F.unix_timestamp("tpep_pickup_datetime")) / 60,
                    2
                )
            )
            .withColumn("pickup_date", F.to_date("tpep_pickup_datetime"))
        )

        # 2. Define Data Quality rules using open-source DQX
        dq_rules = [
            DQRowRule(
                name="fare_must_be_positive",
                criticality="error",
                check_func=check_funcs.is_not_less_than,
                column="fare_amount",
                check_func_kwargs={"limit": 1.0}
            ),
            DQRowRule(
                name="distance_must_be_positive",
                criticality="error",
                check_func=check_funcs.is_not_less_than,
                column="trip_distance",
                check_func_kwargs={"limit": 0.1}
            ),
            DQRowRule(
                name="pickup_zip_not_null",
                criticality="error",
                check_func=check_funcs.is_not_null,
                column="pickup_zip"
            )
        ]

        # 3. Split data: valid rows go to Silver, bad rows go to Quarantine!
        valid_df, quarantined_df = self.dq_engine.apply_checks_and_split(cleaned_df, dq_rules)

        # Save quarantined rows to a separate Delta table for debugging
        (
            quarantined_df.write
            .format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .saveAsTable(self.quarantine_table)
        )
        print(f"Bad rows quarantined to: {self.quarantine_table}")

        return valid_df