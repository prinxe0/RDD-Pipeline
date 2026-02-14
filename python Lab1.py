from pyspark import SparkContext

spark = SparkContext("local", "Student Scores RDD Piepline")

scores = [
    ("Henry", 85),
    ("Alex", 72),
    ("Steven", 70),
    ("Charlie", 78),
    ("Alex", 88),
    ("Charlie", 92),
    ("Henry", 65),
    ("Steven", 67),
]

rdd = spark.parallelize(scores)

result = (
    rdd
    .map(lambda x: (x[0], (x[1], 1)))                     
    .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1])) 
    .mapValues(lambda x: round(x[0] / x[1], 2))           
    .filter(lambda x: x[1] >= 70)                         
    .sortBy(lambda x: x[1], ascending=False)             
)

output = result.collect()

for student, avg in output:
    print(student, avg)

spark.stop()