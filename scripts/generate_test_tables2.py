import sys, shutil, datetime, decimal
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
jar = sys.argv[1]; out = sys.argv[2]; ver = sys.argv[3] if len(sys.argv) > 3 and sys.argv[3] != "-" else None
only = sys.argv[4].split(",") if len(sys.argv) > 4 else None
spark = (SparkSession.builder.master("local[2]").config("spark.jars", jar)
  .config("spark.serializer","org.apache.spark.serializer.KryoSerializer")
  .config("spark.sql.extensions","org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
  .config("spark.sql.catalog.spark_catalog","org.apache.spark.sql.hudi.catalog.HoodieCatalog")
  .config("spark.sql.session.timeZone","UTC")
  .config("spark.ui.enabled","false").config("spark.sql.shuffle.partitions","2").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
def opts(name, ttype="COPY_ON_WRITE", part=None, pre="ts", extra=None, key="id"):
    o = {"hoodie.table.name": name, "hoodie.datasource.write.recordkey.field": key,
         "hoodie.datasource.write.table.type": ttype, "hoodie.upsert.shuffle.parallelism":"2",
         "hoodie.insert.shuffle.parallelism":"2","hoodie.bulkinsert.shuffle.parallelism":"2",
         "hoodie.delete.shuffle.parallelism":"2","hoodie.parquet.small.file.limit":"0",
         "hoodie.metadata.enable":"true"}
    if pre: o["hoodie.datasource.write.precombine.field"] = pre
    if ver: o["hoodie.write.table.version"] = ver
    if part: o["hoodie.datasource.write.partitionpath.field"] = part
    else: o["hoodie.datasource.write.keygenerator.class"]="org.apache.hudi.keygen.NonpartitionedKeyGenerator"
    o.update(extra or {}); return o
def w(df, path, o, mode="append"):
    df.write.format("hudi").options(**o).mode(mode).save(path)
def want(n): return only is None or n in only
def fresh(n):
    p = f"{out}/{n}"; shutil.rmtree(p, ignore_errors=True); return p

if want("types"):
    p = fresh("types_cow")
    df = spark.sql("""select 1 as id, 1 as ts, true as b, cast(1 as tinyint) as t8, cast(2 as smallint) as t16, 3 as i32, cast(4 as bigint) as i64,
       cast(1.5 as float) as f, 2.5d as d, cast(123.45 as decimal(10,2)) as dec, 'héllo' as s, cast('abc' as binary) as bin,
       date'2024-03-05' as dt, timestamp'2024-03-05 12:34:56.789' as tsval,
       array(1,2,3) as arr, map('a',1,'b',2) as m, named_struct('x',1,'y','z') as st, cast(null as string) as nul
       union all select 2, 1, false, cast(-1 as tinyint), cast(-2 as smallint), -3, cast(-4 as bigint), cast(-1.5 as float), -2.5d, cast(-123.45 as decimal(10,2)), '', cast('' as binary),
       date'1970-01-01', timestamp'1970-01-01 00:00:00', array(), map(), named_struct('x',2,'y',cast(null as string)), 'x'""")
    w(df, p, opts("types_cow"), "overwrite")
    p = fresh("types_mor")
    w(df, p, opts("types_mor", "MERGE_ON_READ"), "overwrite")
    # update one row -> goes to a log file
    df2 = df.where("id = 1").withColumn("ts", F.lit(5)).withColumn("s", F.lit("updated")).withColumn("dec", F.lit(decimal.Decimal("9.99")).cast("decimal(10,2)"))
    w(df2, p, opts("types_mor", "MERGE_ON_READ"))

if want("hive"):
    p = fresh("cow_hive")
    d = spark.createDataFrame([(i, f"n{i}", 1, 2024 + i % 2, i % 3) for i in range(1, 13)], "id int, name string, ts long, year int, bucket int")
    w(d, p, opts("cow_hive", part="year,bucket", extra={"hoodie.datasource.write.hive_style_partitioning":"true",
        "hoodie.datasource.write.keygenerator.class":"org.apache.hudi.keygen.ComplexKeyGenerator"}), "overwrite")
    p = fresh("cow_drop_partcols")
    w(d, p, opts("cow_drop_partcols", part="year", extra={"hoodie.datasource.write.drop.partition.columns":"true"}), "overwrite")
    p = fresh("cow_nonhive_multi")
    w(d, p, opts("cow_nonhive_multi", part="year,bucket", extra={"hoodie.datasource.write.keygenerator.class":"org.apache.hudi.keygen.ComplexKeyGenerator"}), "overwrite")

if want("replace"):
    p = fresh("cow_insert_overwrite")
    d = spark.createDataFrame([(i, f"n{i}", 1, "a" if i < 4 else "b") for i in range(1, 7)], "id int, name string, ts long, p string")
    w(d, p, opts("cow_insert_overwrite", part="p"), "overwrite")
    d2 = spark.createDataFrame([(100, "new", 2, "a")], "id int, name string, ts long, p string")
    w(d2, p, opts("cow_insert_overwrite", part="p", extra={"hoodie.datasource.write.operation":"insert_overwrite"}))
    p = fresh("cow_clustering")
    w(d, p, opts("cow_clustering", part="p"), "overwrite")
    w(d2.withColumn("id", F.lit(101)), p, opts("cow_clustering", part="p", extra={"hoodie.clustering.inline":"true","hoodie.clustering.inline.max.commits":"1","hoodie.clustering.plan.strategy.small.file.limit":"104857600","hoodie.clustering.plan.strategy.target.file.max.bytes":"1073741824"}))
    p = fresh("cow_delete_partition")
    w(d, p, opts("cow_delete_partition", part="p"), "overwrite")
    w(d.where("p='a'").limit(1), p, opts("cow_delete_partition", part="p", extra={"hoodie.datasource.write.operation":"delete_partition","hoodie.datasource.write.partitions.to.delete":"a"}))

if want("compact"):
    p = fresh("mor_compacted")
    d = spark.createDataFrame([(i, f"n{i}", 1, "a") for i in range(1, 6)], "id int, name string, ts long, p string")
    o = opts("mor_compacted", "MERGE_ON_READ", part="p", extra={"hoodie.compact.inline":"true","hoodie.compact.inline.max.delta.commits":"2"})
    w(d, p, o, "overwrite")
    for k in range(3):
        w(spark.createDataFrame([(1, f"u{k}", 10 + k, "a"), (6 + k, f"i{k}", 2, "a")], "id int, name string, ts long, p string"), p, o)

if want("evolve"):
    p = fresh("cow_evolve")
    d = spark.createDataFrame([(1, "a", 1), (2, "b", 1)], "id int, name string, ts long")
    w(d, p, opts("cow_evolve"), "overwrite")
    d2 = spark.createDataFrame([(2, "b2", 2, 3.5), (3, "c", 2, 4.5)], "id int, name string, ts long, extra double")
    w(d2, p, opts("cow_evolve"))
    p = fresh("mor_evolve")
    w(d, p, opts("mor_evolve", "MERGE_ON_READ"), "overwrite")
    w(d2, p, opts("mor_evolve", "MERGE_ON_READ"))
    w(spark.createDataFrame([(1, "a3", 3, 9.5)], "id int, name string, ts long, extra double"), p, opts("mor_evolve", "MERGE_ON_READ"))

if want("order"):
    # event-time ordering: a late record with a smaller ts must lose; commit-time ordering: it wins
    for mode in ["EVENT_TIME_ORDERING", "COMMIT_TIME_ORDERING"]:
        n = "mor_" + mode.lower()
        p = fresh(n)
        o = opts(n, "MERGE_ON_READ", extra={"hoodie.record.merge.mode": mode})
        if mode == "COMMIT_TIME_ORDERING": o.pop("hoodie.datasource.write.precombine.field")
        d = spark.createDataFrame([(1, "v1", 10), (2, "v1", 10)], "id int, name string, ts long")
        w(d, p, o, "overwrite")
        w(spark.createDataFrame([(1, "late", 5), (2, "newer", 20)], "id int, name string, ts long"), p, o)
        w(spark.createDataFrame([(2, "x", 1)], "id int, name string, ts long"), p, dict(o, **{"hoodie.datasource.write.operation":"delete"}))
for n in (only or []): pass
for (n,) in [(x,) for x in ["types_cow","types_mor","cow_hive","cow_drop_partcols","cow_nonhive_multi","cow_insert_overwrite","cow_clustering","cow_delete_partition","mor_compacted","cow_evolve","mor_evolve","mor_event_time_ordering","mor_commit_time_ordering"]]:
    import os
    if os.path.exists(f"{out}/{n}"):
        r = spark.read.format("hudi").load(f"{out}/{n}")
        r.drop(*[c for c in r.columns if c.startswith("_hoodie")]).coalesce(1).write.mode("overwrite").parquet(f"{out}/../expected/{os.path.basename(out)}/{n}")
        print("RESULT", n, sorted([tuple(str(x) for x in row) for row in r.drop(*[c for c in r.columns if c.startswith("_hoodie")]).collect()])[:20])
