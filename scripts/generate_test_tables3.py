import sys, shutil, os
from pyspark.sql import SparkSession
jar, out = sys.argv[1], sys.argv[2]
spark = (SparkSession.builder.master("local[2]").config("spark.jars", jar)
  .config("spark.serializer","org.apache.spark.serializer.KryoSerializer")
  .config("spark.sql.extensions","org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
  .config("spark.sql.catalog.spark_catalog","org.apache.spark.sql.hudi.catalog.HoodieCatalog")
  .config("spark.ui.enabled","false").config("spark.sql.shuffle.partitions","2").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
def o(name, extra=None, part=None):
    d = {"hoodie.table.name": name, "hoodie.datasource.write.recordkey.field": "id", "hoodie.datasource.write.precombine.field": "ts",
         "hoodie.datasource.write.table.type": "MERGE_ON_READ", "hoodie.parquet.small.file.limit":"0",
         "hoodie.index.bloom.num_entries":"100","hoodie.bloom.index.filter.dynamic.max.entries":"100","hoodie.metadata.enable":"false"}
    if part: d["hoodie.datasource.write.partitionpath.field"]=part
    else: d["hoodie.datasource.write.keygenerator.class"]="org.apache.hudi.keygen.NonpartitionedKeyGenerator"
    d.update(extra or {}); return d
def w(df,p,opt,mode="append"): df.write.format("hudi").options(**opt).mode(mode).save(p)
# parquet log blocks
n="mor_parquet_logs"; p=f"{out}/{n}"; shutil.rmtree(p, ignore_errors=True)
opt=o(n, {"hoodie.logfile.data.block.format":"parquet"})
w(spark.createDataFrame([(i,f"n{i}",1.5*i,1) for i in range(1,6)],"id int, name string, val double, ts long"),p,opt,"overwrite")
w(spark.createDataFrame([(2,"u2",9.5,2),(6,"n6",6.5,2)],"id int, name string, val double, ts long"),p,opt)
w(spark.createDataFrame([(3,"x",0.0,3)],"id int, name string, val double, ts long"),p,dict(opt,**{"hoodie.datasource.write.operation":"delete"}))
# no meta fields
n="cow_no_meta"; p=f"{out}/{n}"; shutil.rmtree(p, ignore_errors=True)
opt=o(n, {"hoodie.populate.meta.fields":"false","hoodie.datasource.write.table.type":"COPY_ON_WRITE"})
w(spark.createDataFrame([(i,f"n{i}",1.5*i,1) for i in range(1,6)],"id int, name string, val double, ts long"),p,opt,"overwrite")
w(spark.createDataFrame([(2,"u2",9.5,2),(6,"n6",6.5,2)],"id int, name string, val double, ts long"),p,opt)
n="mor_no_meta"; p=f"{out}/{n}"; shutil.rmtree(p, ignore_errors=True)
opt=o(n, {"hoodie.populate.meta.fields":"false"})
w(spark.createDataFrame([(i,f"n{i}",1.5*i,1) for i in range(1,6)],"id int, name string, val double, ts long"),p,opt,"overwrite")
w(spark.createDataFrame([(2,"u2",9.5,2),(6,"n6",6.5,2)],"id int, name string, val double, ts long"),p,opt)
for n in ["mor_parquet_logs","cow_no_meta","mor_no_meta"]:
    r=spark.read.format("hudi").load(f"{out}/{n}")
    r2=r.drop(*[c for c in r.columns if c.startswith("_hoodie")])
    r2.coalesce(1).write.mode("overwrite").parquet(f"{out}/../expected/{os.path.basename(out)}/{n}")
    print("RESULT", n, sorted(map(str, r2.collect())))
