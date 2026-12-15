from src.bronze_pipeline import BronzeTaxiPipeline
from src.silver_pipeline import SilverTaxiPipeline
from src.gold_pipeline import GoldTaxiPipeline
from src.ai_agent import TaxiAIAnalyst

# 1. Instantiate each Medallion stage using our OOPS framework
pipelines = [
    BronzeTaxiPipeline(
        spark=spark,
        source_table="samples.nyctaxi.trips",
        target_table="taxi_lakehouse.bronze.raw_trips"
    ),
    SilverTaxiPipeline(
        spark=spark,
        bronze_table="taxi_lakehouse.bronze.raw_trips",
        target_table="taxi_lakehouse.silver.clean_trips",
        quarantine_table="taxi_lakehouse.silver.quarantine_trips"
    ),
    GoldTaxiPipeline(
        spark=spark,
        silver_table="taxi_lakehouse.silver.clean_trips",
        target_table="taxi_lakehouse.gold.daily_zip_revenue"
    )
]

# 2. Polymorphism in action: same .run() call triggers each layer's custom logic
for stage in pipelines:
    stage.run()

# 3. Launch the LangChain + LangGraph AI Analyst on our Gold Delta Table
analyst = TaxiAIAnalyst(
    spark=spark,
    gold_table="taxi_lakehouse.gold.daily_zip_revenue",
    model_endpoint="databricks-meta-llama-3-3-70b-instruct"  # Or your workspace serving endpoint
)

# 4. Ask a real business question in plain English!
answer = analyst.ask("Which top 5 pickup zip codes earned the highest total revenue?")
print("AI Analyst Answer:\n", answer)