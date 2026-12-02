import sys, shutil, os
from pyspark.sql import SparkSession
jar = sys.argv[1]; out = sys.argv[2]; ver = sys.argv[3] if len(sys.argv) > 3 and sys.argv[3] != "-" else None
spark = (SparkSession.builder.master("local[2]").config("spark.jars", jar)
  .config("spark.serializer","org.apache.spark.serializer.KryoSerializer")
  .config("spark.sql.extensions","org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
  .config("spark.sql.catalog.spark_catalog","org.apache.spark.sql.hudi.catalog.HoodieCatalog")
  .config("spark.ui.enabled","false").config("spark.sql.shuffle.partitions","2").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
def write(df, path, name, ttype, mode, part=None, extra=None):
    o = {"hoodie.table.name": name, "hoodie.datasource.write.recordkey.field": "id",
         "hoodie.datasource.write.precombine.field": "ts", "hoodie.datasource.write.table.type": ttype,
         "hoodie.upsert.shuffle.parallelism":"2","hoodie.insert.shuffle.parallelism":"2",
         "hoodie.compact.inline":"false","hoodie.metadata.enable":"true","hoodie.index.bloom.num_entries":"100","hoodie.bloom.index.filter.dynamic.max.entries":"100","hoodie.parquet.small.file.limit":"0"}
    if ver: o["hoodie.write.table.version"] = ver
    if part: o["hoodie.datasource.write.partitionpath.field"] = part
    else: o["hoodie.datasource.write.keygenerator.class"]="org.apache.hudi.keygen.NonpartitionedKeyGenerator"
    o.update(extra or {})
    df.write.format("hudi").options(**o).mode(mode).save(path)
for ttype in (sys.argv[4].split(",") if len(sys.argv)>4 else ["COW","MOR"]):
  for parted in [True, False]:
    name = f"{ttype.lower()}_{'part' if parted else 'flat'}"
    p = f"{out}/{name}"; shutil.rmtree(p, ignore_errors=True)
    part = "region" if parted else None
    d1 = spark.createDataFrame([(i, f"name{i}", float(i), 1, "eu" if i%2 else "us") for i in range(1,11)], "id int, name string, val double, ts long, region string")
    write(d1, p, name, "COPY_ON_WRITE" if ttype=="COW" else "MERGE_ON_READ", "overwrite", part)
    d2 = spark.createDataFrame([(i, f"upd{i}", float(i*10), 2, "eu" if i%2 else "us") for i in range(3,6)] + [(11,"new11",11.0,2,"eu")], "id int, name string, val double, ts long, region string")
    write(d2, p, name, "COPY_ON_WRITE" if ttype=="COW" else "MERGE_ON_READ", "append", part)
    d3 = spark.createDataFrame([(i, "x", 0.0, 3, "eu" if i%2 else "us") for i in (1,2)], "id int, name string, val double, ts long, region string")
    write(d3, p, name, "COPY_ON_WRITE" if ttype=="COW" else "MERGE_ON_READ", "append", part, {"hoodie.datasource.write.operation":"delete"})
    print(name, spark.read.format("hudi").load(p).select("id","name","val","ts").orderBy("id").collect())
