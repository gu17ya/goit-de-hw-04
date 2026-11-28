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

# Трансформації: фільтр, вибір колонок, групування та підрахунок
nuek_processed = nuek_repart \
    .where("final_priority < 3") \
    .select("unit_id", "final_priority") \
    .groupBy("unit_id") \
    .count()

# Проміжний action: collect
# Spark виконує весь план (repartition -> groupBy -> результат), але НЕ зберігає результат
nuek_processed.collect()

# Ось ТУТ додано рядок
nuek_processed = nuek_processed.where("count>2")

# Другий action: оскільки попередній результат ніде не збережено,
# Spark заново обчислює весь ланцюжок з самого початку — звідси +3 Jobs
nuek_processed.collect()

# Тримаємо програму запущеною, щоб SparkUI був доступний
input("Press Enter to continue...5")

# Закриваємо сесію Spark
spark.stop()
