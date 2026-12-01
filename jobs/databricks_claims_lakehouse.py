# Databricks job entry point (Azure Databricks Runtime with Delta Lake).
# Configure widgets as job parameters or replace these defaults with environment values.
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from delta.tables import DeltaTable

# Databricks provides `dbutils` and `spark` in the job runtime.
dbutils.widgets.text("input_root", "abfss://landing@<storage-account>.dfs.core.windows.net/claims")
dbutils.widgets.text("lakehouse_root", "abfss://lakehouse@<storage-account>.dfs.core.windows.net/claims")
dbutils.widgets.text("run_id", "manual-run")
input_root = dbutils.widgets.get("input_root").rstrip("/")
lakehouse_root = dbutils.widgets.get("lakehouse_root").rstrip("/")
run_id = dbutils.widgets.get("run_id")

claims_source = spark.read.option("header", True).option("inferSchema", False).csv(f"{input_root}/claims/")
member_source = spark.read.option("header", True).csv(f"{input_root}/members/")
provider_source = spark.read.option("header", True).csv(f"{input_root}/provider_changes/")

# Immutable raw landing, partitioned by the execution date for traceable replay.
bronze_claims = claims_source.withColumn("_run_id", F.lit(run_id)).withColumn("_ingested_at", F.current_timestamp())
bronze_claims.write.format("delta").mode("overwrite").option("replaceWhere", f"_run_id = '{run_id}'").partitionBy("_run_id").save(f"{lakehouse_root}/bronze/claims")

# Rebuild effective-dated provider history using LEAD to form non-overlapping SCD2 windows.
provider_window = Window.partitionBy("provider_id").orderBy(F.to_date("effective_at"), F.col("source_version").cast("int"))
provider_scd2 = (provider_source
    .withColumn("valid_from", F.to_date("effective_at"))
    .withColumn("valid_to", F.lead(F.to_date("effective_at")).over(provider_window))
    .withColumn("is_current", F.col("valid_to").isNull())
    .drop("effective_at"))
provider_scd2.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(f"{lakehouse_root}/silver/provider_scd2")

# Event-level de-duplication precedes latest-state selection; this preserves source CDC semantics.
event_window = Window.partitionBy("claim_id", "claim_version").orderBy(F.col("updated_at").desc())
unique_events = (claims_source
    .withColumn("claim_version", F.col("claim_version").cast("int"))
    .withColumn("_event_rank", F.row_number().over(event_window))
    .filter(F.col("_event_rank") == 1).drop("_event_rank"))
latest_window = Window.partitionBy("claim_id").orderBy(F.col("claim_version").desc(), F.col("updated_at").desc())
current_claims = (unique_events.withColumn("_state_rank", F.row_number().over(latest_window))
                  .filter(F.col("_state_rank") == 1).drop("_state_rank")
                  .withColumn("service_date", F.to_date("service_date"))
                  .withColumn("claim_amount", F.col("claim_amount").cast("decimal(18,2)"))
                  .withColumn("claim_status", F.upper("claim_status")))

members = member_source.select("member_id", "plan_type", "region")
joined = current_claims.join(members, "member_id", "left")
provider_join = (joined.alias("c").join(provider_scd2.alias("p"),
    (F.col("c.provider_id") == F.col("p.provider_id")) &
    (F.col("c.service_date") >= F.col("p.valid_from")) &
    (F.col("p.valid_to").isNull() | (F.col("c.service_date") < F.col("p.valid_to"))), "left"))

reason = F.concat_ws("|",
    F.when(F.col("c.claim_id").isNull(), "missing_claim_id"),
    F.when(F.col("c.claim_amount").isNull(), "invalid_claim_amount"),
    F.when(F.col("c.claim_amount") <= 0, "non_positive_claim_amount"),
    F.when(F.col("c.service_date").isNull(), "invalid_service_date"),
    F.when(F.col("c.claim_status").isNull() | ~F.col("c.claim_status").isin("APPROVED", "DENIED", "PENDING"), "unsupported_claim_status"),
    F.when(F.col("c.member_id").isNull() | F.col("plan_type").isNull(), "unknown_member_id"),
    F.when(F.col("p.provider_id").isNull(), "provider_not_effective_on_service_date"))
classified = provider_join.withColumn("quarantine_reasons", reason)
valid = classified.filter(F.col("quarantine_reasons") == "")
invalid = classified.filter(F.col("quarantine_reasons") != "")

silver_columns = ["c.claim_id", "c.claim_version", "c.member_id", "plan_type", "region", "c.provider_id",
                  F.col("p.specialty").alias("provider_specialty"), "c.service_date", "c.claim_amount", "c.claim_status", "c.updated_at"]
silver = valid.select(*silver_columns).withColumn("service_month", F.date_format("service_date", "yyyy-MM"))

# Idempotent upsert by business key; version is the source ordering contract.
claims_path = f"{lakehouse_root}/silver/claims_current"
if DeltaTable.isDeltaTable(spark, claims_path):
    target = DeltaTable.forPath(spark, claims_path)
    (target.alias("t").merge(silver.alias("s"), "t.claim_id = s.claim_id")
        .whenMatchedUpdateAll(condition="s.claim_version >= t.claim_version")
        .whenNotMatchedInsertAll().execute())
else:
    silver.write.format("delta").mode("overwrite").save(claims_path)

invalid.withColumn("_run_id", F.lit(run_id)).write.format("delta").mode("overwrite").option("replaceWhere", f"_run_id = '{run_id}'").partitionBy("_run_id").save(f"{lakehouse_root}/silver/quarantine")

fact = spark.read.format("delta").load(claims_path)
gold = (fact.groupBy("service_month", "provider_specialty", "plan_type")
    .agg(F.countDistinct("claim_id").alias("claim_count"),
         F.sum("claim_amount").alias("total_claim_amount"),
         F.sum(F.when(F.col("claim_status") == "APPROVED", F.col("claim_amount")).otherwise(F.lit(0))).alias("approved_amount"),
         F.sum(F.when(F.col("claim_status") == "DENIED", F.col("claim_amount")).otherwise(F.lit(0))).alias("denied_amount")))
gold.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(f"{lakehouse_root}/gold/monthly_provider_plan_summary")

# Persist run-level reconciliation signals for ADF/monitoring integration.
metrics = {
    "run_id": run_id,
    "input_rows": claims_source.count(),
    "current_claims": current_claims.count(),
    "accepted_claims": silver.count(),
    "quarantined_claims": invalid.count(),
}
metrics["reconciliation_passed"] = metrics["current_claims"] == metrics["accepted_claims"] + metrics["quarantined_claims"]
spark.createDataFrame([metrics]).write.mode("overwrite").json(f"{lakehouse_root}/audit/run_metrics/run_id={run_id}")
if not metrics["reconciliation_passed"]:
    raise RuntimeError(f"Claims reconciliation failed: {metrics}")
print(f"CLAIMS_LAKEHOUSE_RUN={metrics}")
