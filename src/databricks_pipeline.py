"""Databricks PySpark/Delta production pattern.

Import individual functions from a Databricks notebook or wheel task. The local
reference implementation contains the exact business demonstration; this module
shows how the same stages scale using Spark-native operations.
"""
from pyspark.sql import DataFrame, functions as F, Window
from delta.tables import DeltaTable

AUDIT_COLS = ["source_system","source_record_id","run_id","record_hash"]

def ingest_files(source_path: str, source_format: str, schema_path: str,
                 checkpoint_path: str, bronze_table: str, source_id: str,
                 run_id: str) -> None:
    raw=(spark.readStream.format("cloudFiles")
         .option("cloudFiles.format",source_format)
         .option("cloudFiles.schemaLocation",schema_path)
         .option("cloudFiles.schemaEvolutionMode","rescue")
         .option("rescuedDataColumn","_rescued_data")
         .load(source_path))
    payload_cols=[c for c in raw.columns if not c.startswith("_")]
    enriched=(raw.withColumn("source_system",F.lit(source_id))
      .withColumn("source_file",F.col("_metadata.file_path"))
      .withColumn("source_file_size",F.col("_metadata.file_size"))
      .withColumn("source_modified_at",F.col("_metadata.file_modification_time"))
      .withColumn("ingested_at",F.current_timestamp()).withColumn("run_id",F.lit(run_id))
      .withColumn("record_hash",F.sha2(F.concat_ws("||",*[F.coalesce(F.col(c).cast("string"),F.lit("∅")) for c in payload_cols]),256)))
    (enriched.writeStream.option("checkpointLocation",checkpoint_path)
      .trigger(availableNow=True).toTable(bronze_table))

def standardize(df: DataFrame) -> DataFrame:
    clean=lambda c: F.upper(F.trim(F.regexp_replace(F.col(c),r"[^A-Za-z0-9 ]"," ")))
    return (df.withColumn("first_name_std",clean("first_name"))
      .withColumn("last_name_std",clean("last_name"))
      .withColumn("email_std",F.lower(F.trim("email")))
      .withColumn("phone_std",F.concat(F.lit("+"),F.regexp_replace("phone",r"\D","")))
      .withColumn("address_std",F.regexp_replace(clean("address"),r"\b(STREET|ROAD|AVENUE)\b","RD"))
      .withColumn("canonical_record_id",F.sha2(F.concat_ws(":","source_system","source_record_id"),256))
      .withColumn("standardization_version",F.lit("1.0")))

def apply_dq_rules(df: DataFrame, rules: DataFrame, run_id: str):
    """Rules hold Spark SQL predicates, enabling rule additions without deployment."""
    active=rules.filter("active_flag = true").select("rule_id","rule_expression","severity","failure_action","rule_version").collect()
    result_frames=[]; quarantine_expr=[]
    for r in active:
        passed=F.coalesce(F.expr(r.rule_expression),F.lit(False))
        result_frames.append(df.select("canonical_record_id",F.lit(run_id).alias("run_id"),F.lit(r.rule_id).alias("rule_id"),F.lit(r.rule_version).alias("rule_version"),passed.alias("passed"),F.lit(r.severity).alias("severity"),F.current_timestamp().alias("evaluated_at")))
        if r.failure_action=="QUARANTINE": quarantine_expr.append(F.when(~passed,F.lit(r.rule_id)))
    results=result_frames[0]
    for x in result_frames[1:]: results=results.unionByName(x)
    evaluated=df.withColumn("failed_rule_ids",F.array_compact(F.array(*quarantine_expr)))
    return evaluated.filter(F.size("failed_rule_ids")==0).drop("failed_rule_ids"), evaluated.filter(F.size("failed_rule_ids")>0), results

def candidate_pairs(valid: DataFrame) -> DataFrame:
    keyed=(valid.withColumn("birth_year",F.year("date_of_birth"))
      .withColumn("name_block",F.concat(F.soundex("last_name_std"),F.lit("|"),"birth_year")))
    a=keyed.alias("a"); b=keyed.alias("b")
    return a.join(b,(F.col("a.name_block")==F.col("b.name_block")) & (F.col("a.canonical_record_id")<F.col("b.canonical_record_id")))

def score_pairs(pairs: DataFrame) -> DataFrame:
    exact=lambda x: F.when(F.col(f"a.{x}").isNotNull() & (F.col(f"a.{x}")==F.col(f"b.{x}")),1.0).otherwise(0.0)
    sim=lambda x: 1-(F.levenshtein(F.col(f"a.{x}"),F.col(f"b.{x}"))/F.greatest(F.length(F.col(f"a.{x}")),F.length(F.col(f"b.{x}")),F.lit(1)))
    s=(pairs.withColumn("email_score",exact("email_std")).withColumn("phone_score",exact("phone_std"))
       .withColumn("name_score",(sim("first_name_std")+sim("last_name_std"))/2)
       .withColumn("dob_score",exact("date_of_birth")).withColumn("address_score",sim("address_std")))
    return (s.withColumn("overall_score",F.greatest(F.col("email_score")*.30+F.col("phone_score")*.25+F.col("name_score")*.20+F.col("dob_score")*.15+F.col("address_score")*.10,F.when((F.col("email_score")==1)|(F.col("phone_score")==1),.90).otherwise(0.0)))
      .withColumn("decision",F.when(F.col("overall_score")>=.85,"AUTO_MATCH").when(F.col("overall_score")>=.70,"REVIEW").otherwise("NO_MATCH")))

def merge_by_hash(increment: DataFrame, target_table: str) -> None:
    target=DeltaTable.forName(spark,target_table)
    (target.alias("t").merge(increment.alias("s"),"t.source_system=s.source_system AND t.source_record_id=s.source_record_id")
      .whenMatchedUpdateAll(condition="t.record_hash <> s.record_hash")
      .whenNotMatchedInsertAll().execute())

def choose_survivor(clustered: DataFrame, attribute: str) -> DataFrame:
    """Example attribute-level survivor: non-null, trusted source, then latest."""
    ranked=(clustered.withColumn("source_rank",F.expr("CASE source_system WHEN 'CRM' THEN 1 WHEN 'PORTAL' THEN 2 ELSE 3 END"))
      .withColumn("rn",F.row_number().over(Window.partitionBy("cluster_id").orderBy(F.col(attribute).isNull(),"source_rank",F.col("source_updated_at").desc()))))
    return ranked.filter("rn=1").select("cluster_id",F.col(attribute).alias("selected_value"),F.col("canonical_record_id").alias("winning_record_id"),"source_system")

