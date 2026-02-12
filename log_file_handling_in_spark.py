
from pyspark.sql import SparkSession
import pyspark.sql.functions as F
spark = SparkSession.builder.appName("HandleLogFiles").getOrCreate()
# Load all .gz files in the directory into a DataFrame
df = spark.read.text("log_files")
# Check the number of partitions
print(df.rdd.getNumPartitions())
df.show(truncate=False)
# Create a parsed dataframe (log_df)
# Extract the necessary information from log data using regular expressions
pattern = r'(\d+\.\d+\.\d+\.\d+) - - \[(.*?)\] "(.*?) (.*?) HTTP.*" (\d+) (\d+)'
	
	# Answer 3(1): Create the input DataFrame (df) from 7 files and parsed DataFrame (log_df)
log_df = df.select(
	F.regexp_extract("value", pattern, 1).alias("ip"),
	F.regexp_extract("value", pattern, 2).alias("timestamp"),
	F.regexp_extract("value", pattern, 3).alias("method"),
	F.regexp_extract("value", pattern, 4).alias("url"),
	F.regexp_extract("value", pattern, 5).alias("status").cast("integer"),
	F.regexp_extract("value", pattern, 6).alias("size").cast("integer")
)
log_df.show()

# Answer 4: Compute status and method combination counts using DataFrame operations
# 4.1 Count the occurrences of each unique (status, method) pair
# 4.2 Sort the result in descending order by count
# 4.3 Print the result
status_method_count_df = log_df.groupBy("status", "method").count().orderBy(F.desc("count"))
status_method_count_df.show(truncate=False)


# Answer 5: Repeat step 4 using Spark SQL instead of DataFrame operations
log_df.createOrReplaceTempView("logs")
status_method_count_sql = spark.sql("""
	SELECT status, method, COUNT(*) as count
	FROM logs
	GROUP BY status, method
	ORDER BY count DESC
""")
status_method_count_sql.show(truncate=False)

# 404 Error Log Analysis

# 1. Keep only 404 error logs
error_404_logs = log_df.filter(log_df.status == 404)

# 2. Group by URL and then count, and sort by count in descending order
url_404_count = error_404_logs.groupBy("url").count().orderBy(F.desc("count"))

# 3. Print the outcome
url_404_count.show()

# 4. Register the DataFrame as a temporary SQL table (already done above, but repeated for clarity)
log_df.createOrReplaceTempView("logs")

# 5. Use SparkSQL to count URLs with 404 status
url_404_count = spark.sql("""
SELECT url, COUNT(1) as count
FROM logs
WHERE status = 404
GROUP BY url
ORDER BY count DESC
""")
url_404_count.show()