from abc import ABC, abstractmethod
from pyspark.sql import SparkSession, DataFrame

class BasePipeline(ABC):
    """
    Parent Blueprint (Abstract Base Class) for all Medallion stages.
    Every child pipeline MUST follow Extract -> Transform -> Load.
    """

    def __init__(self, spark: SparkSession, target_table: str):
        # Encapsulation: storing shared config safely inside the object
        self.spark = spark
        self._target_table = target_table  # '_' signals internal/protected attribute

    @abstractmethod
    def extract(self) -> DataFrame:
        """Read input data."""
        pass

    @abstractmethod
    def transform(self, df: DataFrame) -> DataFrame:
        """Apply cleaning, validation, or business rules."""
        pass

    def load(self, df: DataFrame, mode: str = "overwrite") -> None:
        """Save DataFrame as a governed Delta Table in Unity Catalog."""
        (
            df.write
            .format("delta")
            .mode(mode)
            .option("overwriteSchema", "true")
            .saveAsTable(self._target_table)
        )
        print(f"Successfully loaded Delta table: {self._target_table}")

    def run(self) -> None:
        """Template Method: executes the full pipeline in fixed order."""
        print(f"--- Starting pipeline for {self._target_table} ---")
        raw_df = self.extract()
        transformed_df = self.transform(raw_df)
        self.load(transformed_df)