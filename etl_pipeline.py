from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg
print("start");
# create spark session
spark = SparkSession.builder.appName("Employee ETL PipeLine").getOrCreate();

df = spark.read.csv("data/employees.csv",header=True,inferSchema=True);

print("Original Data");

df.show();

cleaned_df = df.dropna(subset=["salary"])

filtered_df = cleaned_df.filter(col("salary")>50000);

avg_salary_df = cleaned_df.groupBy("department").agg(avg("salary").alias("average_salary"));

print("Filtered Data");

filtered_df.show();

print("Average Salary By Department");

avg_salary_df.show();

filtered_df.write.mode("overwrite").csv("data/output/high_salary_employees", header=True);

avg_salary_df.write.mode("overwrite").csv("data/output/department_avg_salary", header=True);

print("ETL Pipeline Completed Successfully!");

spark.stop();

