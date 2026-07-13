(spark.readStream.format("cloudFiles")
  .option("cloudFiles.format", "csv")
  .option("cloudFiles.schemaLocation", "/Volumes/nab_dev/bronze/card_landing/_schema")
  .option("header", "true")
  .load("/Volumes/nab_dev/bronze/card_landing/")
  .writeStream
  .option("checkpointLocation", "/Volumes/nab_dev/bronze/card_landing/_chk")
  .trigger(availableNow=True)
  .toTable("nab_dev.bronze.card_txn_raw"))