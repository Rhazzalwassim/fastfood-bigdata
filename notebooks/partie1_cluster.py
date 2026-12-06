# Partie 1 - SparkSession connectee au Master standalone
import os
from spark_session import get_spark

spark = get_spark("FastFood-Partie1", os.getenv("SPARK_MASTER", "spark://spark-master:7077"))
sc = spark.sparkContext

# Attendre que les 2 executors soient enregistres (sinon defaultParallelism = 2 par defaut)
import time
for _ in range(30):
    if sc._jsc.sc().getExecutorMemoryStatus().size() >= 3:   # driver + 2 executors
        break
    time.sleep(1)

print("Version Spark        :", spark.version)
print("Master               :", sc.master)
print("appName              :", sc.appName)
print("Coeurs (defaultParallelism):", sc.defaultParallelism)   # attendu : 4 (2 workers x 2 coeurs)
print("applicationId        :", sc.applicationId)
print("Spark UI (driver)    :", sc.uiWebUrl)

# Petit test distribue : sur quels executors tournent les taches ?
import socket
hosts = sc.parallelize(range(8), 8).map(lambda _: socket.gethostname()).distinct().collect()
print("Executors (hostnames):", hosts)

spark.stop()
