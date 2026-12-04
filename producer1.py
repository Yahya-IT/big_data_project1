import csv
import json
import sys
import time
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers=["localhost:9092"],
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)


def send_single_file(file_path):
  print(f"🚀 Starting stream for: {file_path}")
  sent = 0
  with open(file_path, mode="r", encoding="utf-8") as f:
    reader = csv.DictReader(f)
    for row in reader:
      # تحويل Severity لرقم صحيح لو موجود
      if "Severity" in row and row["Severity"].isdigit():
        row["Severity"] = int(row["Severity"])

      producer.send("raw-accidents", value=row)
      sent += 1

      # سرعة متوازنة: 50 صف في الثانية (تقدر تخليها 0.01 لو عايز أسرع)
      time.sleep(0.02)

      if sent % 100 == 0:
        print(f"   -> Sent {sent} rows...")

  producer.flush()
  print(f"✅ Finished {file_path} | Total sent: {sent} rows.\n")


if __name__ == "__main__":
  # لو كتبت اسم الملف في الأمر: python producer.py data/batches/accidents_batch_001.csv
  if len(sys.argv) > 1:
    send_single_file(sys.argv[1])
  else:
    print("Usage: python producer.py <path_to_csv_file>")