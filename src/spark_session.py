"""SparkSession connectée au S3 d'Onyxia (même configuration que le lab PySpark silver)."""
import os
from pyspark.sql import SparkSession

# Le service vscode-pyspark a une limite de 2 Gio, dont ~750 Mo pris par VS Code, mais la JVM
# voit les 24 cœurs du nœud et dimensionne ses pools (GC, Netty, JIT) en conséquence : OOMKilled.
# On borne donc Spark : 1 cœur, 480 Mo de heap (minimum accepté par Spark) et des limites sur la mémoire hors heap.
JVM_OPTS = ("-XX:ActiveProcessorCount=1 -XX:MaxDirectMemorySize=256m -XX:MaxMetaspaceSize=256m "
            "-XX:ReservedCodeCacheSize=96m -XX:+UseSerialGC -Dio.netty.allocator.numDirectArenas=2 "
            "-Dio.netty.allocator.numHeapArenas=2")


def get_spark(app_name):
    b = (SparkSession.builder.appName(app_name)
         .master(os.environ.get("SPARK_MASTER", "local[1]"))
         .config("spark.driver.memory", os.environ.get("SPARK_DRIVER_MEMORY", "480m"))
         .config("spark.driver.extraJavaOptions", JVM_OPTS)
         .config("spark.ui.enabled", "false"))
    if os.environ.get("AWS_S3_ENDPOINT"):
        b = (
            b.config("spark.hadoop.fs.s3a.endpoint", f"https://{os.environ['AWS_S3_ENDPOINT']}")
            .config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
            .config("spark.hadoop.fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"])
            .config("spark.hadoop.fs.s3a.session.token", os.environ.get("AWS_SESSION_TOKEN", ""))
            .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                    "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider")
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
            .config("spark.hadoop.fs.s3a.fast.upload.buffer", "disk")
            .config("spark.hadoop.fs.s3a.threads.max", "4")
            .config("spark.hadoop.fs.s3a.connection.maximum", "8")
        )
    spark = (b.config("spark.sql.session.timeZone", "Europe/Paris")
             .config("spark.sql.shuffle.partitions", "4")  # petit volume : 200 partitions = surcoût
             .config("spark.ui.showConsoleProgress", "false")
             .config("parquet.block.size", str(16 * 1024 * 1024))
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    return spark
