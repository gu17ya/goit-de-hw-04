
from pyspark.sql import SparkSession

# Створюємо сесію Spark
# local[*] — запуск локально на всіх ядрах процесора
# shuffle.partitions=2 — після shuffle дані ділитимуться на 2 партиції
# spark.ui.bindAddress=0.0.0.0 — дозволяє підключення до Spark UI через IP WSL
spark = SparkSession.builder \
    .master("local[*]") \
    .config("spark.sql.shuffle.partitions", "2") \
    .config("spark.ui.bindAddress", "0.0.0.0") \
    .config("spark.driver.bindAddress", "0.0.0.0") \
    .config("spark.driver.host", "0.0.0.0") \
    .config("spark.ui.host", "0.0.0.0") \
    .appName("MyGoitSparkSandbox") \
    .getOrCreate()

# Завантажуємо датасет
# header=true — перший рядок містить назви колонок
# inferSchema=true — Spark визначає типи даних
nuek_df = spark.read \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .csv('./nuek-vuh3.csv')

# Нормалізуємо назви колонок
nuek_df = nuek_df.toDF(
    *[c.strip().lower().replace(' ', '_') for c in nuek_df.columns]
)

# Перерозподіляємо дані на 2 партиції
nuek_repart = nuek_df.repartition(2)

# Фільтрація, вибір колонок, групування та підрахунок
nuek_processed = nuek_repart \
    .where("final_priority < 3") \
    .select("unit_id", "final_priority") \
    .groupBy("unit_id") \
    .count()

# Додаткова фільтрація
nuek_processed = nuek_processed.where("count > 2")

# Action — запускає виконання всього плану
nuek_processed.collect()

# Утримуємо Spark UI активним
input("Press Enter to continue...")

# Закриваємо сесію Spark
spark.stop()
