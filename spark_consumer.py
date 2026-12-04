import psycopg2
from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, coalesce, col, count, date_format, from_json, hour, month, to_timestamp, year
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

# عدّاد الباتشات الحقيقية (1, 2, 3...)
batch_counter = 0

# إعدادات الاتصال بـ PostgreSQL (تُفتح مرة واحدة في بداية التشغيل)
DB_CONFIG = {
    "host": "localhost",
    "database": "traffic_db",
    "user": "yahya",
    "password": "yahya2026pass",  # <-- حط باسوورد PostgreSQL بتاعك هنا
}
conn = psycopg2.connect(**DB_CONFIG)

# 1. تشغيل محرك Spark بأعلى سرعة للبيانات المتدفقة
spark = (
    SparkSession.builder.appName("TrafficAccidentsStream")
    .config(
        "spark.jars.packages",
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0",
        
    )
    .config("spark.sql.legacy.timeParserPolicy", "LEGACY")
    .config("spark.sql.shuffle.partitions", "2")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

# 2. قراءة البث المباشر من Kafka
raw_stream = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "cleaned-accidents")
    .option("startingOffsets", "earliest")
    .option("maxOffsetsPerTrigger", 50)
    .load()
)

# 3. تعريف الـ Schema للـ 10 أعمدة
schema = StructType([
    
    StructField("City", StringType(), True),
    StructField("State", StringType(), True),
    StructField("Severity", IntegerType(), True),
    StructField("Accident_Time", StringType(), True),
    StructField("Weather_Condition", StringType(), True),
    StructField("Road_Condition", StringType(), True),
    StructField("Contributing_Factor", StringType(), True),
    StructField("Vehicle_Type", StringType(), True),

])

# 4. فك الـ JSON وتنظيف القيم الناقصة
parsed_df = (
    raw_stream.selectExpr("CAST(value AS STRING) as json_str")
    .select(from_json(col("json_str"), schema).alias("data"))
    .select("data.*")
    .dropna(subset=["City", "State", "Severity"])
    .fillna({
        "Weather_Condition": "Unknown",
        "Road_Condition": "Unknown",
        "Contributing_Factor": "Unknown",
        "Vehicle_Type": "Unknown",
        
    })
  .withColumn(
       "parsed_ts",
       coalesce(
           to_timestamp(col("Accident_Time"), "yyyy-MM-dd HH:mm:ss"),
           to_timestamp(col("Accident_Time"), "yyyy-MM-dd HH:mm:ss.SSSSSSSSS"),
           to_timestamp(col("Accident_Time"), "yyyy-MM-dd HH:mm:ss.SSSSSS"),
           to_timestamp(col("Accident_Time"), "M/d/yyyy H:mm")
       )
   )
   .withColumn("accident_hour", hour(col("parsed_ts")))
   .withColumn("day_of_week", date_format(col("parsed_ts"), "EEEE"))
   .withColumn("accident_month", month(col("parsed_ts")))
   .withColumn("accident_year", year(col("parsed_ts")))
)


# 5. دالة التجميع والحفظ (Upsert) في الجداول الخمسة
def write_to_postgres(batch_df, spark_tick_id):
  global batch_counter, conn

  # تجاهل أي لفة فاضية من غير ما نعدها
  if batch_df.isEmpty():
    return

  batch_counter += 1
  batch_df.cache()  # تثبيت الباتش في الرام عشان يتجمع للـ 5 جداول بسرعة
  total_rows = batch_df.count()

  # إعادة الاتصال لو PostgreSQL قفله بسبب الخمول
  if conn.closed != 0:
    conn = psycopg2.connect(**DB_CONFIG)

  cur = conn.cursor()

  try:
    # أ) جدول المدن والولايات (geo_accidents)
    geo_rows = (
        batch_df.groupBy("City", "State")
        .agg(
            count("*").alias("cnt"),
            avg("Severity").alias("avg_sev"),
        )
        .collect()
    )
    for r in geo_rows:
      cur.execute(
          """
                INSERT INTO geo_accidents (city, state, accident_count, avg_severity)
                VALUES (%s, %s, %s, %s)
                ON CONFLICT (city, state) DO UPDATE SET
                    avg_severity = ((geo_accidents.avg_severity * geo_accidents.accident_count) + (EXCLUDED.avg_severity * EXCLUDED.accident_count))
                                   / (geo_accidents.accident_count + EXCLUDED.accident_count),
                    accident_count = geo_accidents.accident_count + EXCLUDED.accident_count;
            """,
          (r["City"], r["State"], r["cnt"], float(r["avg_sev"])),
      )

    # ب) جدول الساعات (time_accidents)
    time_rows = (
    batch_df.dropna(subset=["accident_hour", "day_of_week", "accident_month", "accident_year"])
    .groupBy("accident_hour", "day_of_week", "accident_month", "accident_year")
    .agg(count("*").alias("cnt"))
    .collect()
)
    for r in time_rows:
     cur.execute(
        """
        INSERT INTO time_accidents (accident_hour, day_of_week, accident_month, accident_year, accident_count)
        VALUES (%s, %s, %s, %s, %s)
        ON CONFLICT (accident_hour, day_of_week, accident_month, accident_year) DO UPDATE SET
            accident_count = time_accidents.accident_count + EXCLUDED.accident_count;
        """,
        (int(r["accident_hour"]), r["day_of_week"], int(r["accident_month"]), int(r["accident_year"]), r["cnt"]),
    )

    # ج) جدول الطقس والطريق (weather_road_accidents)
    wr_rows = (
        batch_df.groupBy("Weather_Condition", "Road_Condition")
        .agg(count("*").alias("cnt"))
        .collect()
    )
    for r in wr_rows:
      cur.execute(
          """
                INSERT INTO weather_road_accidents (weather_condition, road_condition, accident_count)
                VALUES (%s, %s, %s)
                ON CONFLICT (weather_condition, road_condition) DO UPDATE SET
                    accident_count = weather_road_accidents.accident_count + EXCLUDED.accident_count;
            """,
          (r["Weather_Condition"], r["Road_Condition"], r["cnt"]),
      )

    # د) جدول أسباب الحوادث (factor_accidents)
    factor_rows = (
        batch_df.groupBy("Contributing_Factor")
        .agg(count("*").alias("cnt"))
        .collect()
    )
    for r in factor_rows:
      cur.execute(
          """
                INSERT INTO factor_accidents (contributing_factor, accident_count)
                VALUES (%s, %s)
                ON CONFLICT (contributing_factor) DO UPDATE SET
                    accident_count = factor_accidents.accident_count + EXCLUDED.accident_count;
            """,
          (r["Contributing_Factor"], r["cnt"]),
      )

    # هـ) جدول نوع المركبة (vehicle_accidents)
    veh_rows = (
        batch_df.groupBy("Vehicle_Type")
        .agg(count("*").alias("cnt"))
        .collect()
    )
    for r in veh_rows:
      cur.execute(
          """
                INSERT INTO vehicle_accidents (vehicle_type, accident_count)
                VALUES (%s, %s)
                ON CONFLICT (vehicle_type) DO UPDATE SET
                    accident_count = vehicle_accidents.accident_count + EXCLUDED.accident_count;
            """,
          (r["Vehicle_Type"], r["cnt"]),
      )

    conn.commit()
    print(
        f"✅ Batch {batch_counter} | {total_rows} rows -> Saved to PostgreSQL."
    )

  except Exception as e:
    conn.rollback()
    print(f"❌ Error in Batch {batch_counter}: {e}")
  finally:
    cur.close()
    batch_df.unpersist()  # تفريغ الباتش من الرام بعد الحفظ


# 6. تشغيل البث المستمر
query = (
    parsed_df.writeStream.foreachBatch(write_to_postgres)
    .option("checkpointLocation", "./spark-checkpoints")
    .trigger(processingTime="3 seconds")
    .start()
)

query.awaitTermination()