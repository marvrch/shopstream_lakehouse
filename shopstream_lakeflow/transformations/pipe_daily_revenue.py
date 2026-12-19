from pyspark import pipelines as dp
from pyspark.sql.functions import to_date, expr

@dp.materialized_view(name="pipe_daily_revenue", comment="Daily revenue from the live event stream")
def pipe_daily_revenue():
    return (
        spark.read.table("shopstream.core.pipe_events_bronze")
        .where("status = 'completed'")
        .groupBy(to_date("event_ts").alias("event_date"))
        .agg(
            expr("COUNT(*) AS events"),
            expr("ROUND(SUM(quantity * unit_price), 2) AS revenue")
            )
        )
    