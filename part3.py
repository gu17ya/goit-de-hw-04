from pyspark.sql import SparkSession

# Створюємо сесію Spark
spark = SparkSession.builder \
    .master("local[*]") \
    .config("spark.sql.shuffle.partitions", "2") \
    .appName("MyGoitSparkSandbox") \
    .getOrCreate()

# Завантажуємо датасет (2 Jobs: заголовок + визначення схеми)
nuek_df = spark.read \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .csv('./nuek-vuh3.csv')

# Приводимо назви колонок до вигляду final_priority, unit_id
nuek_df = nuek_df.toDF(*[c.strip().lower().replace(' ', '_') for c in nuek_df.columns])

# Перерозподіляємо дані на 2 партиції
nuek_repart = nuek_df.repartition(2)

# Трансформації + cache()
# cache() — лінивий: дані збережуться в пам'яті лише під час першого action
nuek_processed_cached = nuek_repart \
    .where("final_priority < 3") \
    .select("unit_id", "final_priority") \
    .groupBy("unit_id") \
    .count() \
    .cache()  # Додано функцію cache

# Проміжний action: collect
# Обчислюється весь план, і результат groupBy().count() кешується в пам'яті
nuek_processed_cached.collect()

# Ось ТУТ додано рядок
nuek_processed = nuek_processed_cached.where("count>2")

# Другий action: дані беруться з кешу (InMemoryTableScan),
# тому repartition і groupBy повторно НЕ виконуються — Jobs менше, ніж у частині 2
nuek_processed.collect()

# Тримаємо програму запущеною, щоб SparkUI був доступний
input("Press Enter to continue...5")

# Звільняємо пам'ять від закешованого DataFrame
nuek_processed_cached.unpersist()

# Закриваємо сесію Spark
spark.stop()
