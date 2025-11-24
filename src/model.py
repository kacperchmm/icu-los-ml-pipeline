import os
import csv
import time
import logging

from operator import add
from functools import reduce

from sparkxgb import XGBoostRegressor

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import NumericType
from pyspark.sql.functions import col, log1p, expm1, countDistinct

from pyspark.ml import Pipeline
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.feature import VectorAssembler, StandardScaler

import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions

#
# Hyperparameters
#

MAX_ITER        = 500
MAX_DEPTH       = 10
LEARNING_RATE   = 0.1

#
# Output paths
#

LOG_PATH        = "./log/pipeline_timing.log"
MODEL_PATH      = "./output/model"
METRICS_PATH    = "./output/metrics.txt"
AGGREGATED_PATH = "./beam_output/aggregated"

#
# Output paths
#

INPUT_ICUSTAYS      = "./data/ICUSTAYS.csv.gz"
INPUT_DIAGNOSES     = "./data/DIAGNOSES_ICD.csv.gz"
INPUT_PROCEDURES    = "./data/PROCEDUREEVENTS_MV.csv.gz"
INPUT_CHARTEVENTS   = "./data/CHARTEVENTS.csv.gz"
INPUT_OUTPUTEVENTS  = "./data/OUTPUTEVENTS.csv.gz"
INPUT_PRESCRIPTIONS = "./data/PRESCRIPTIONS.csv.gz"

os.makedirs(os.path.dirname(METRICS_PATH), exist_ok=True)
logging.basicConfig(filename=LOG_PATH, level=logging.INFO)
log = logging.getLogger()

def time_block(name):
    def wrapper(fn):
        def inner(*args, **kwargs):
            start = time.time()
            result = fn(*args, **kwargs)
            duration = time.time() - start
            log.info(f"{name} took {duration:.2f} seconds")
            return result
        return inner
    return wrapper

class ParseMultiSourceCSV(beam.DoFn):
    def process(self, element, source):
        fields = list(csv.reader([element]))[0]
        try:
            if source == "chartevents" and len(fields) >= 10 and fields[9]:
                return [((fields[1], fields[2], fields[3], f"chartevent_{fields[4]}"), float(fields[9]))]
            elif source == "outputevents" and len(fields) >= 7 and fields[6]:
                return [((fields[1], fields[2], fields[3], f"outputevent_{fields[5]}"), float(fields[6]))]
            elif source == "procedures" and len(fields) >= 8 and fields[7]:
                return [((fields[1], fields[2], fields[3], f"procedure_{fields[7]}"), float(fields[8]))]
        except Exception:
            return []

@time_block("Beam pipeline")
def run_beam():
    inputs = {
        "chartevents": INPUT_CHARTEVENTS,
        "outputevents": INPUT_OUTPUTEVENTS,
        "procedures": INPUT_PROCEDURES
    }
    for name, path in inputs.items():
        with beam.Pipeline(options=PipelineOptions()) as p:
            (
                p
                | f"Read {name}" >> beam.io.ReadFromText(path, compression_type=beam.io.filesystem.CompressionTypes.GZIP, skip_header_lines=1)
                | f"Parse {name}" >> beam.ParDo(ParseMultiSourceCSV(), source=name)
                | f"GroupBy {name}" >> beam.GroupByKey()
                | f"Aggregate {name}" >> beam.Map(lambda x: x[0] + (sum(x[1]) / len(x[1]),))
                | f"Format {name}" >> beam.Map(lambda x: ','.join(map(str, x)))
                | f"Write {name}" >> beam.io.WriteToText(f"{AGGREGATED_PATH}_{name}", file_name_suffix='.csv', shard_name_template='')
            )

@time_block("Spark setup")
def init_spark():
    spark = SparkSession.builder \
        .appName("ICU LOS Training with Logging") \
        .config("spark.jars.packages", "ml.dmlc:xgboost4j-spark_2.12:1.6.1") \
        .config("spark.executor.memory", "12g") \
        .config("spark.driver.memory", "12g") \
        .getOrCreate()
    spark.sparkContext.setCheckpointDir("/tmp/spark-checkpoints")
    return spark

@time_block("Data loading and transformation")
def prepare_data(spark):
    df = spark.read.option("header", False).csv(AGGREGATED_PATH + "_chartevents.csv*") \
        .toDF("SUBJECT_ID", "HADM_ID", "ICUSTAY_ID", "ITEMID", "MEAN_VALUENUM") \
        .withColumn("MEAN_VALUENUM", col("MEAN_VALUENUM").cast("float"))

    pivoted = df.groupBy("SUBJECT_ID", "HADM_ID", "ICUSTAY_ID").pivot("ITEMID").agg({"MEAN_VALUENUM": "first"})
    icustays = spark.read.option("header", True).csv(INPUT_ICUSTAYS).withColumn("LOS", col("LOS").cast("float"))
    data = pivoted.join(icustays.select("ICUSTAY_ID", "LOS"), on="ICUSTAY_ID").fillna(0)
    data = data.withColumn("log_LOS", log1p(col("LOS")))

    feature_cols = [c for c in data.columns if c.startswith("chartevent_") or c.startswith("outputevent_")]
    density_exprs = [F.when(F.col(c) > 0, 1).otherwise(0) for c in feature_cols]
    chunk_size = 100
    chunks = [density_exprs[i:i + chunk_size] for i in range(0, len(density_exprs), chunk_size)]
    feature_density_expr = reduce(add, [reduce(add, ch) for ch in chunks])
    data = data.withColumn("feature_density", feature_density_expr)

    diag = spark.read.option("header", True).csv(INPUT_DIAGNOSES)
    diag = diag.groupBy("SUBJECT_ID", "HADM_ID").agg(countDistinct("ICD9_CODE").alias("ICD9_COUNT"))
    data = data.join(diag, on=["SUBJECT_ID", "HADM_ID"], how="left").fillna(0)

    presc = spark.read.option("header", True).csv(INPUT_PRESCRIPTIONS)
    presc = presc.groupBy("SUBJECT_ID", "HADM_ID").agg(countDistinct("DRUG").alias("NUM_DRUGS"))
    data = data.join(presc, on=["SUBJECT_ID", "HADM_ID"], how="left").fillna(0)

    return data.checkpoint().repartition(100, "ICUSTAY_ID").fillna(0)

@time_block("Model training")
def train_model(data):
    exclude = {"SUBJECT_ID", "HADM_ID", "ICUSTAY_ID", "LOS", "log_LOS"}
    numeric_cols = [f.name for f in data.schema.fields if f.name not in exclude and isinstance(f.dataType, NumericType)]

    assembler = VectorAssembler(inputCols=numeric_cols, outputCol="features")
    scaler = StandardScaler(inputCol="features", outputCol="scaledFeatures", withMean=False)

    xgb = XGBoostRegressor(
        objective='reg:squarederror',
        featuresCol="scaledFeatures",
        labelCol="log_LOS",
        maxDepth=MAX_DEPTH,
        eta=float(LEARNING_RATE),
        numRound=MAX_ITER,
        missing=0.0
    )

    pipeline = Pipeline(stages=[assembler, scaler, xgb])
    model = pipeline.fit(data)

    model.write().overwrite().save(MODEL_PATH)

    return model

@time_block("Model evaluation")
def evaluate_model(model, data):
    preds = model.transform(data)
    preds = preds.withColumn("prediction_LOS", expm1(col("prediction")))

    rmse = RegressionEvaluator(labelCol="LOS", predictionCol="prediction_LOS", metricName="rmse").evaluate(preds)
    mae = RegressionEvaluator(labelCol="LOS", predictionCol="prediction_LOS", metricName="mae").evaluate(preds)

    with open(METRICS_PATH, "w") as f:
        f.write(f"RMSE: {rmse:.4f}\nMAE: {mae:.4f}\n")

    preds.select("ICUSTAY_ID", "LOS", "prediction_LOS").write.option("header", True).mode("overwrite").csv("./output/test_predictions")

if __name__ == '__main__':
    # run_beam()
    spark = init_spark()
    data = prepare_data(spark)
    train_data, test_data = data.randomSplit([0.8, 0.2], seed=42)

    model = train_model(train_data)
    evaluate_model(model, test_data)
    spark.stop()
