from pyspark.sql import DataFrame
from src.base_pipeline import BasePipeline

class GoldTaxiPipeline(BasePipeline):
    def __init__(self, spark, silver_table: str, target_table: str):
        super().__init__(spark, target_table)
        self.silver_table = silver_table

    def extract(self) -> DataFrame:
        return self.spark.table(self.silver_table)

    def transform(self, df: DataFrame) -> DataFrame:
        # Register Silver DataFrame as a temporary SQL view
        df.createOrReplaceTempView("silver_trips_view")

        # Use clean SQL to build executive KPIs per ZIP code and date
        gold_sql = """
            SELECT
                pickup_date,
                pickup_zip,
                COUNT(*) AS total_trips,
                ROUND(SUM(fare_amount), 2) AS total_revenue_usd,
                ROUND(AVG(fare_amount), 2) AS avg_fare_usd,
                ROUND(AVG(trip_distance), 2) AS avg_distance_miles,
                ROUND(AVG(trip_duration_min), 2) AS avg_duration_min
            FROM silver_trips_view
            GROUP BY pickup_date, pickup_zip
            ORDER BY total_revenue_usd DESC
        """
        return self.spark.sql(gold_sql)