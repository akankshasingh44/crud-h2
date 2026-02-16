# Apache Spark Interview Questions Guide

A comprehensive collection of easy-to-medium, frequently asked interview questions on Apache Spark with practical code examples and visual diagrams.

---

## Table of Contents

1. [Spark Fundamentals](#1-spark-fundamentals)
2. [Spark Architecture](#2-spark-architecture)
3. [RDD (Resilient Distributed Dataset)](#3-rdd-resilient-distributed-dataset)
4. [Spark DataFrames & Datasets](#4-spark-dataframes--datasets)
5. [Spark SQL](#5-spark-sql)
6. [Transformations vs Actions](#6-transformations-vs-actions)
7. [Joins in Spark](#7-joins-in-spark)
8. [Partitioning & Bucketing](#8-partitioning--bucketing)
9. [Caching & Persistence](#9-caching--persistence)
10. [Shuffle & Performance Tuning](#10-shuffle--performance-tuning)
11. [Spark Streaming](#11-spark-streaming)
12. [Window Functions in Spark](#12-window-functions-in-spark)
13. [UDFs (User Defined Functions)](#13-udfs-user-defined-functions)
14. [File Formats & Data Sources](#14-file-formats--data-sources)
15. [Memory Management & Optimization](#15-memory-management--optimization)
16. [Spark on YARN / Cluster Managers](#16-spark-on-yarn--cluster-managers)
17. [Delta Lake & Data Lakehouse](#17-delta-lake--data-lakehouse)
18. [Scenario-Based Questions](#18-scenario-based-questions)

---

# PART 1: Core Concepts

---

## 1. Spark Fundamentals

### Q1: What is Apache Spark and why is it popular?

**Answer:** Apache Spark is a **unified analytics engine** for large-scale data processing. It provides high-level APIs in Java, Scala, Python (PySpark), and R.

```mermaid
mindmap
  root((Apache Spark))
    Speed
      In-memory computing
      100x faster than MapReduce
    Ease of Use
      High-level APIs
      Python, Scala, Java, R
    Unified Engine
      Batch processing
      Streaming
      Machine Learning
      Graph processing
    Fault Tolerance
      RDD lineage
      Automatic recovery
```

**Key advantages over MapReduce:**

| Feature | MapReduce | Spark |
|---|---|---|
| **Speed** | Disk-based, slow | In-memory, 100x faster |
| **Ease of use** | Verbose Java code | Concise APIs (Python/Scala) |
| **Processing** | Batch only | Batch + Streaming + ML + Graph |
| **Iterations** | Writes to disk each iteration | Keeps data in memory |
| **DAG** | Two-stage (Map → Reduce) | Multi-stage DAG |

---

### Q2: What are the main components of the Spark ecosystem?

**Answer:**

```mermaid
flowchart TB
    SPARK["Apache Spark"] --> CORE["Spark Core<br/>RDD, Task Scheduling,<br/>Memory Management"]
    SPARK --> SQL["Spark SQL<br/>DataFrames, Datasets,<br/>Hive Integration"]
    SPARK --> STREAM["Spark Streaming<br/>/ Structured Streaming<br/>Real-time processing"]
    SPARK --> MLLIB["MLlib<br/>Machine Learning<br/>Algorithms"]
    SPARK --> GRAPHX["GraphX<br/>Graph Processing"]
```

| Component | Purpose | Key APIs |
|---|---|---|
| **Spark Core** | Foundation — scheduling, memory, fault tolerance | RDD, SparkContext |
| **Spark SQL** | Structured data processing | DataFrame, Dataset, SQL queries |
| **Structured Streaming** | Real-time stream processing | readStream, writeStream |
| **MLlib** | Machine learning at scale | Pipelines, Transformers, Estimators |
| **GraphX** | Graph computation | Graph, VertexRDD, EdgeRDD |

---

### Q3: What is a SparkSession and how does it differ from SparkContext?

**Answer:**

```mermaid
flowchart TB
    SS["SparkSession (Spark 2.0+)<br/>Unified entry point"] --> SC["SparkContext<br/>Core engine connection"]
    SS --> SQLC["SQLContext<br/>SQL operations"]
    SS --> HIVEC["HiveContext<br/>Hive integration"]
    SS --> STREAMC["StreamingContext<br/>Streaming operations"]
```

- **SparkContext** (Spark 1.x) — Entry point for RDD operations only
- **SparkSession** (Spark 2.0+) — Unified entry point that encapsulates SparkContext, SQLContext, and HiveContext

```python
# Spark 2.0+ (recommended)
from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("MyApp") \
    .master("local[*]") \
    .config("spark.sql.shuffle.partitions", "200") \
    .getOrCreate()

# Access SparkContext from SparkSession
sc = spark.sparkContext

# Spark 1.x (legacy)
from pyspark import SparkContext, SparkConf
conf = SparkConf().setAppName("MyApp").setMaster("local[*]")
sc = SparkContext(conf=conf)
```

---

## 2. Spark Architecture

### Q4: Explain Spark's cluster architecture.

**Answer:**

```mermaid
flowchart TB
    DRIVER["Driver Program<br/>SparkSession / SparkContext<br/>Creates DAG, schedules tasks"] --> CM["Cluster Manager<br/>(YARN / Mesos / K8s / Standalone)"]
    CM --> W1["Worker Node 1"]
    CM --> W2["Worker Node 2"]
    CM --> W3["Worker Node 3"]

    W1 --> E1["Executor 1<br/>Cache + Tasks"]
    W2 --> E2["Executor 2<br/>Cache + Tasks"]
    W3 --> E3["Executor 3<br/>Cache + Tasks"]

    E1 --> T1["Task 1"]
    E1 --> T2["Task 2"]
    E2 --> T3["Task 3"]
    E2 --> T4["Task 4"]
    E3 --> T5["Task 5"]
    E3 --> T6["Task 6"]
```

| Component | Role |
|---|---|
| **Driver** | Main program; creates SparkSession, builds DAG, schedules tasks |
| **Cluster Manager** | Allocates resources (YARN, Mesos, Kubernetes, Standalone) |
| **Worker Node** | Physical machine that runs executors |
| **Executor** | JVM process on a worker; runs tasks and caches data |
| **Task** | Smallest unit of work; runs on a single partition |

---

### Q5: What is a DAG (Directed Acyclic Graph) in Spark?

**Answer:** A DAG represents the logical execution plan of a Spark job. Spark builds a DAG of stages and tasks from your transformations.

```mermaid
flowchart LR
    subgraph "Stage 1 (No Shuffle)"
        A["read CSV"] --> B["filter()"]
        B --> C["map()"]
    end
    subgraph "Stage 2 (After Shuffle)"
        D["groupBy()"] --> E["agg()"]
    end
    subgraph "Stage 3"
        F["sort()"] --> G["write"]
    end
    C -->|"Shuffle<br/>Boundary"| D
    E -->|"Shuffle<br/>Boundary"| F
```

**Key Points:**
- **Stage** = Set of tasks that can run in parallel without a shuffle
- **Shuffle** = Data redistribution across partitions (expensive!)
- Stage boundaries are created at **wide transformations** (groupBy, join, repartition)
- **Narrow transformations** (map, filter) stay within the same stage

---

### Q6: What is the difference between a Job, Stage, and Task?

**Answer:**

```mermaid
flowchart TD
    APP["Spark Application"] --> J1["Job 1<br/>(triggered by action: collect)"]
    APP --> J2["Job 2<br/>(triggered by action: save)"]

    J1 --> S1["Stage 1<br/>Narrow transforms"]
    J1 --> S2["Stage 2<br/>After shuffle"]

    S1 --> T1["Task 1<br/>Partition 1"]
    S1 --> T2["Task 2<br/>Partition 2"]
    S1 --> T3["Task 3<br/>Partition 3"]

    S2 --> T4["Task 4<br/>Partition 1"]
    S2 --> T5["Task 5<br/>Partition 2"]
```

| Concept | Definition | Created By |
|---|---|---|
| **Application** | A single Spark program (one SparkSession) | `spark-submit` |
| **Job** | Triggered by each **action** (collect, save, count) | Actions |
| **Stage** | Group of tasks separated by shuffle boundaries | Wide transformations |
| **Task** | Execution on a single partition | One task per partition per stage |

---

### Q7: What is Lazy Evaluation in Spark?

**Answer:** Spark does **not** execute transformations immediately. It builds a DAG of transformations and only executes when an **action** is called.

```mermaid
sequenceDiagram
    participant User as User Code
    participant Spark as Spark Engine

    User->>Spark: df.filter(col("age") > 25)
    Note right of Spark: Records transformation<br/>(no execution)

    User->>Spark: df.select("name", "age")
    Note right of Spark: Adds to DAG<br/>(no execution)

    User->>Spark: df.groupBy("dept").count()
    Note right of Spark: Adds to DAG<br/>(no execution)

    User->>Spark: df.show() — ACTION
    Note right of Spark: NOW executes entire<br/>optimized DAG!
    Spark-->>User: Results displayed
```

**Benefits of Lazy Evaluation:**
- **Optimization** — Catalyst optimizer can rearrange and optimize the entire plan
- **Efficiency** — Avoids unnecessary computation
- **Pipelining** — Multiple narrow transforms are fused into a single stage

---

## 3. RDD (Resilient Distributed Dataset)

### Q8: What is an RDD and what are its key properties?

**Answer:** RDD is the fundamental data structure of Spark — an **immutable, distributed collection** of objects partitioned across a cluster.

```mermaid
flowchart TB
    RDD["RDD Properties"] --> IMM["Immutable<br/>Cannot be modified after creation"]
    RDD --> DIST["Distributed<br/>Partitioned across nodes"]
    RDD --> LAZY["Lazily Evaluated<br/>Computed only on action"]
    RDD --> FT["Fault Tolerant<br/>Rebuilt via lineage graph"]
    RDD --> TYPED["Type-safe<br/>Compile-time type checking"]
```

```python
# Creating RDDs
rdd = sc.parallelize([1, 2, 3, 4, 5], numSlices=3)
rdd = sc.textFile("hdfs://path/to/file.txt")
rdd2 = rdd.filter(lambda x: x > 2)

# Basic RDD operations
rdd = sc.parallelize([("Alice", 85), ("Bob", 92), ("Alice", 90), ("Bob", 88)])
mapped = rdd.mapValues(lambda x: (x, 1))
reduced = mapped.reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))
averages = reduced.mapValues(lambda x: x[0] / x[1])
result = averages.collect()
# [('Alice', 87.5), ('Bob', 90.0)]
```

---

### Q9: What is RDD Lineage and how does it provide fault tolerance?

**Answer:** Every RDD remembers the sequence of transformations used to build it. If a partition is lost, Spark can **recompute** it from the lineage.

```mermaid
flowchart LR
    A["textFile()<br/>HadoopRDD"] --> B["filter()<br/>FilteredRDD"]
    B --> C["map()<br/>MappedRDD"]
    C --> D["reduceByKey()<br/>ShuffledRDD"]

    style A fill:#e3f2fd
    style B fill:#e8f5e9
    style C fill:#fff3e0
    style D fill:#fce4ec
```

If **Partition 2 of MappedRDD** is lost:
1. Spark looks at the lineage graph
2. Recomputes Partition 2 of FilteredRDD → then MappedRDD
3. No need to recompute the entire dataset

```python
# View lineage
rdd = sc.textFile("data.txt").filter(lambda x: "error" in x).map(lambda x: x.split(","))
print(rdd.toDebugString())
```

---

### Q10: What is the difference between `map()` and `flatMap()`?

**Answer:**

| Function | Input to Output | Use Case |
|---|---|---|
| `map()` | 1 element → 1 element | Transform each element |
| `flatMap()` | 1 element → 0 or more elements | Split/expand elements |

```python
rdd = sc.parallelize(["Hello World", "Hi Spark"])

# map: one line → one list
rdd.map(lambda x: x.split(" ")).collect()
# [['Hello', 'World'], ['Hi', 'Spark']]

# flatMap: one line → multiple words (flattened)
rdd.flatMap(lambda x: x.split(" ")).collect()
# ['Hello', 'World', 'Hi', 'Spark']
```

```mermaid
flowchart LR
    subgraph "map()"
        A1["'Hello World'"] --> B1["['Hello', 'World']"]
        A2["'Hi Spark'"] --> B2["['Hi', 'Spark']"]
    end
    subgraph "flatMap()"
        C1["'Hello World'"] --> D1["'Hello'"]
        C1 --> D2["'World'"]
        C2["'Hi Spark'"] --> D3["'Hi'"]
        C2 --> D4["'Spark'"]
    end
```

---

## 4. Spark DataFrames & Datasets

### Q11: What is the difference between RDD, DataFrame, and Dataset?

**Answer:**

```mermaid
flowchart LR
    RDD["RDD<br/>(Spark 1.0)<br/>Low-level, unstructured"] --> DF["DataFrame<br/>(Spark 1.3)<br/>Structured, no type safety"]
    DF --> DS["Dataset<br/>(Spark 1.6)<br/>Structured + type safe"]

    style RDD fill:#ffcdd2
    style DF fill:#c8e6c9
    style DS fill:#bbdefb
```

| Feature | RDD | DataFrame | Dataset |
|---|---|---|---|
| **Type Safety** | Yes (compile-time) | No (runtime) | Yes (compile-time) |
| **Schema** | No schema | Has schema | Has schema |
| **Optimization** | No Catalyst/Tungsten | Yes | Yes |
| **API** | Functional (map, filter) | Declarative (select, where) | Both |
| **Serialization** | Java serialization | Tungsten (off-heap) | Tungsten (off-heap) |
| **Language** | Java, Scala, Python | Java, Scala, Python, R | Java, Scala only |
| **Performance** | Slowest | Fast | Fast |
| **Use When** | Low-level control needed | Most use cases (Python) | Type safety needed (Scala) |

> **Note:** In PySpark, DataFrame = Dataset[Row]. The Dataset API is only available in Scala/Java.

```python
# RDD
rdd = sc.parallelize([(1, "Alice", 85), (2, "Bob", 92)])

# DataFrame
df = spark.createDataFrame([(1, "Alice", 85), (2, "Bob", 92)],
                           ["id", "name", "score"])

# DataFrame from RDD
df = rdd.toDF(["id", "name", "score"])
```

---

### Q12: How do you create DataFrames in Spark?

**Answer:**

```python
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType

spark = SparkSession.builder.appName("Demo").getOrCreate()

# 1. From a list of tuples
df = spark.createDataFrame(
    [(1, "Alice", 75000), (2, "Bob", 82000)],
    ["emp_id", "name", "salary"]
)

# 2. From a list of dictionaries
data = [{"emp_id": 1, "name": "Alice"}, {"emp_id": 2, "name": "Bob"}]
df = spark.createDataFrame(data)

# 3. With explicit schema
schema = StructType([
    StructField("emp_id", IntegerType(), False),
    StructField("name", StringType(), True),
    StructField("salary", DoubleType(), True)
])
df = spark.createDataFrame([(1, "Alice", 75000.0)], schema)

# 4. From files
df = spark.read.csv("employees.csv", header=True, inferSchema=True)
df = spark.read.json("employees.json")
df = spark.read.parquet("employees.parquet")
df = spark.read.orc("employees.orc")

# 5. From a database (JDBC)
df = spark.read.format("jdbc") \
    .option("url", "jdbc:mysql://host:3306/db") \
    .option("dbtable", "employees") \
    .option("user", "user") \
    .option("password", "pass") \
    .load()

# 6. From Hive table
df = spark.sql("SELECT * FROM hive_db.employees")
```

---

### Q13: What are the most common DataFrame operations?

**Answer:**

```python
from pyspark.sql.functions import col, lit, when, avg, sum, count, max, min, desc, asc

# ---- Selection & Filtering ----
df.select("name", "salary")
df.select(col("name"), col("salary") * 12)
df.filter(col("salary") > 70000)
df.filter((col("dept") == "Engineering") & (col("salary") > 70000))
df.where("salary > 70000 AND dept = 'Engineering'")

# ---- Adding / Renaming / Dropping Columns ----
df.withColumn("annual_salary", col("salary") * 12)
df.withColumn("bonus", when(col("salary") > 80000, col("salary") * 0.2)
                       .otherwise(col("salary") * 0.1))
df.withColumnRenamed("name", "employee_name")
df.drop("manager_id")

# ---- Aggregations ----
df.groupBy("dept").agg(
    avg("salary").alias("avg_salary"),
    max("salary").alias("max_salary"),
    count("*").alias("emp_count")
)

# ---- Sorting ----
df.orderBy(desc("salary"))
df.sort(col("dept").asc(), col("salary").desc())

# ---- Distinct & Duplicates ----
df.distinct()
df.dropDuplicates(["name", "dept"])

# ---- Null Handling ----
df.na.drop()                           # Drop rows with any null
df.na.drop(subset=["salary"])          # Drop rows where salary is null
df.na.fill(0, subset=["salary"])       # Fill nulls with 0
df.na.fill({"salary": 0, "dept": "Unknown"})

# ---- Show / Print ----
df.show(10, truncate=False)
df.printSchema()
df.describe().show()                   # Summary statistics
df.count()                             # Number of rows
```

---

## 5. Spark SQL

### Q14: How do you run SQL queries in Spark?

**Answer:**

```python
# Register DataFrame as a temporary view
df.createOrReplaceTempView("employees")

# Run SQL queries
result = spark.sql("""
    SELECT dept, AVG(salary) AS avg_salary, COUNT(*) AS emp_count
    FROM employees
    WHERE hire_date > '2020-01-01'
    GROUP BY dept
    HAVING AVG(salary) > 60000
    ORDER BY avg_salary DESC
""")
result.show()

# Global temporary view (accessible across sessions)
df.createOrReplaceGlobalTempView("global_employees")
spark.sql("SELECT * FROM global_temp.global_employees")

# Mix SQL and DataFrame API
spark.sql("SELECT * FROM employees WHERE dept = 'Engineering'") \
     .groupBy("manager_id") \
     .agg(avg("salary").alias("avg_salary")) \
     .show()
```

---

### Q15: What is the Catalyst Optimizer?

**Answer:** Catalyst is Spark SQL's **query optimization engine** that automatically optimizes your queries.

```mermaid
flowchart LR
    A["SQL Query /<br/>DataFrame API"] --> B["Unresolved<br/>Logical Plan"]
    B --> C["Analyzed<br/>Logical Plan<br/>(Catalog lookup)"]
    C --> D["Optimized<br/>Logical Plan<br/>(Catalyst Rules)"]
    D --> E["Physical<br/>Plans"]
    E --> F["Selected<br/>Physical Plan<br/>(Cost-based)"]
    F --> G["RDDs<br/>(Code Generation)"]

    style D fill:#4CAF50,color:white
    style F fill:#2196F3,color:white
```

**Key optimizations Catalyst performs:**
- **Predicate Pushdown** — Push filters closer to the data source
- **Column Pruning** — Read only required columns
- **Constant Folding** — Evaluate constant expressions at compile time
- **Join Reordering** — Optimize join order based on table sizes
- **Broadcast Join** — Automatically broadcast small tables

```python
# View the execution plan
df.filter(col("salary") > 70000).select("name", "salary").explain(True)
```

---

## 6. Transformations vs Actions

### Q16: What is the difference between Transformations and Actions?

**Answer:**

```mermaid
flowchart TB
    OPS["Spark Operations"] --> T["Transformations<br/>(Lazy — build DAG)"]
    OPS --> A["Actions<br/>(Eager — trigger execution)"]

    T --> NT["Narrow Transformations<br/>No shuffle"]
    T --> WT["Wide Transformations<br/>Require shuffle"]

    NT --> NT1["map, filter, flatMap<br/>mapPartitions, union"]
    WT --> WT1["groupBy, reduceByKey<br/>join, repartition, distinct"]

    A --> A1["collect, count, show<br/>take, first, save<br/>foreach, reduce"]
```

| Type | Behavior | Examples |
|---|---|---|
| **Narrow Transformation** | Each input partition → one output partition | `map`, `filter`, `flatMap`, `union` |
| **Wide Transformation** | Input partitions → multiple output partitions (shuffle) | `groupBy`, `join`, `reduceByKey`, `distinct`, `repartition` |
| **Action** | Triggers computation, returns result to driver or writes to storage | `collect`, `count`, `show`, `save`, `take`, `foreach` |

```mermaid
flowchart LR
    subgraph "Narrow (No Shuffle)"
        P1A["Partition 1"] --> P1B["Partition 1"]
        P2A["Partition 2"] --> P2B["Partition 2"]
        P3A["Partition 3"] --> P3B["Partition 3"]
    end

    subgraph "Wide (Shuffle)"
        P4A["Partition 1"] --> P4B["Partition 1"]
        P4A --> P5B["Partition 2"]
        P5A["Partition 2"] --> P4B
        P5A --> P5B
        P6A["Partition 3"] --> P4B
        P6A --> P5B
    end
```

---

### Q17: What happens when you call `collect()`?

**Answer:** `collect()` brings **all data from all executors to the driver** as a Python list.

```mermaid
flowchart LR
    E1["Executor 1<br/>Partition 1 data"] --> DRIVER["Driver<br/>(Single machine)"]
    E2["Executor 2<br/>Partition 2 data"] --> DRIVER
    E3["Executor 3<br/>Partition 3 data"] --> DRIVER
    DRIVER --> LIST["Python List<br/>(All data in memory)"]
```

> **Warning:** `collect()` on a large DataFrame can cause **OutOfMemoryError** on the driver. Use `take(n)`, `show(n)`, or `toPandas()` (with limits) instead.

```python
# Bad — dangerous on large data
all_data = df.collect()

# Good — safe alternatives
df.show(20)                    # Display first 20 rows
df.take(10)                    # Get first 10 rows
df.limit(100).toPandas()       # Convert small subset to Pandas
df.write.parquet("output/")    # Write to storage instead
```

---

## 7. Joins in Spark

### Q18: What types of joins does Spark support?

**Answer:**

```python
from pyspark.sql.functions import col

employees = spark.createDataFrame([
    (1, "Alice", 10), (2, "Bob", 20), (3, "Charlie", None)
], ["emp_id", "name", "dept_id"])

departments = spark.createDataFrame([
    (10, "Engineering"), (20, "Sales"), (30, "HR")
], ["dept_id", "dept_name"])

# INNER JOIN
employees.join(departments, "dept_id", "inner")

# LEFT (OUTER) JOIN
employees.join(departments, "dept_id", "left")

# RIGHT (OUTER) JOIN
employees.join(departments, "dept_id", "right")

# FULL OUTER JOIN
employees.join(departments, "dept_id", "full")

# CROSS JOIN
employees.crossJoin(departments)

# LEFT SEMI JOIN (like EXISTS — returns left rows that have a match)
employees.join(departments, "dept_id", "left_semi")

# LEFT ANTI JOIN (like NOT EXISTS — returns left rows with NO match)
employees.join(departments, "dept_id", "left_anti")

# Join on different column names
employees.join(departments, employees.dept_id == departments.dept_id, "inner") \
         .drop(departments.dept_id)
```

| Join Type | Description |
|---|---|
| `inner` | Only matching rows |
| `left` / `left_outer` | All left + matching right |
| `right` / `right_outer` | All right + matching left |
| `full` / `full_outer` | All rows from both |
| `cross` | Cartesian product |
| `left_semi` | Left rows WITH a match (no right columns) |
| `left_anti` | Left rows WITHOUT a match |

---

### Q19: What are the different join strategies in Spark?

**Answer:**

```mermaid
flowchart TB
    JOINS["Spark Join Strategies"] --> BHJ["Broadcast Hash Join<br/>Small table broadcast to all nodes<br/>Fastest, no shuffle"]
    JOINS --> SMJ["Sort Merge Join<br/>Both tables sorted and merged<br/>Default for large-large joins"]
    JOINS --> SHJ["Shuffle Hash Join<br/>Hash partition both tables<br/>Good when one side is smaller"]
    JOINS --> BNL["Broadcast Nested Loop<br/>Fallback for non-equi joins<br/>Slowest"]
```

| Strategy | When Used | Shuffle? | Best For |
|---|---|---|---|
| **Broadcast Hash Join** | One side < `spark.sql.autoBroadcastJoinThreshold` (10MB default) | No | Small + Large table |
| **Sort Merge Join** | Both sides are large | Yes (sort + shuffle) | Large + Large table |
| **Shuffle Hash Join** | One side is moderately smaller | Yes (hash + shuffle) | Medium + Large table |
| **Broadcast Nested Loop** | Non-equi joins or fallback | Depends | Cross joins, theta joins |

```python
from pyspark.sql.functions import broadcast

# Force broadcast join (when Spark doesn't auto-detect)
result = large_df.join(broadcast(small_df), "key")

# Check/set broadcast threshold
spark.conf.get("spark.sql.autoBroadcastJoinThreshold")  # Default: 10485760 (10MB)
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", 50 * 1024 * 1024)  # 50MB
```

---

### Q20: How do you handle data skew in joins?

**Answer:** Data skew occurs when some keys have significantly more records than others, causing some tasks to take much longer.

```mermaid
flowchart LR
    subgraph "Skewed Data"
        P1["Partition 1<br/>Key A: 10M rows"]
        P2["Partition 2<br/>Key B: 100 rows"]
        P3["Partition 3<br/>Key C: 50 rows"]
    end
    style P1 fill:#ff6b6b,color:white
```

**Solutions:**

```python
# 1. Salting — Add random prefix to skewed key
from pyspark.sql.functions import concat, lit, floor, rand

salt_range = 10
large_df_salted = large_df.withColumn("salted_key",
    concat(col("join_key"), lit("_"), floor(rand() * salt_range).cast("int")))

from pyspark.sql.functions import explode, array
small_df_salted = small_df.withColumn("salt", explode(array([lit(i) for i in range(salt_range)]))) \
    .withColumn("salted_key", concat(col("join_key"), lit("_"), col("salt")))

result = large_df_salted.join(small_df_salted, "salted_key")

# 2. Broadcast the smaller table (if it fits in memory)
result = large_df.join(broadcast(small_df), "join_key")

# 3. Adaptive Query Execution (Spark 3.0+)
spark.conf.set("spark.sql.adaptive.enabled", True)
spark.conf.set("spark.sql.adaptive.skewJoin.enabled", True)

# 4. Isolate skewed keys
skewed_keys = ["key_with_most_data"]
skewed = large_df.filter(col("join_key").isin(skewed_keys))
non_skewed = large_df.filter(~col("join_key").isin(skewed_keys))
result_skewed = skewed.join(broadcast(small_df), "join_key")
result_normal = non_skewed.join(small_df, "join_key")
result = result_skewed.union(result_normal)
```

---

## 8. Partitioning & Bucketing

### Q21: What is the difference between Partitioning and Bucketing?

**Answer:**

```mermaid
flowchart TB
    subgraph "Partitioning (by year)"
        DIR["data/"] --> Y1["year=2022/"]
        DIR --> Y2["year=2023/"]
        DIR --> Y3["year=2024/"]
        Y1 --> F1["part-00000.parquet"]
        Y2 --> F2["part-00000.parquet"]
        Y3 --> F3["part-00000.parquet"]
    end

    subgraph "Bucketing (4 buckets by emp_id)"
        B1["Bucket 0<br/>emp_id % 4 = 0"]
        B2["Bucket 1<br/>emp_id % 4 = 1"]
        B3["Bucket 2<br/>emp_id % 4 = 2"]
        B4["Bucket 3<br/>emp_id % 4 = 3"]
    end
```

| Feature | Partitioning | Bucketing |
|---|---|---|
| **How** | Creates subdirectories per value | Distributes into fixed number of files |
| **Best for** | Low-cardinality columns (year, country) | High-cardinality columns (user_id) |
| **Query benefit** | Partition pruning (skip irrelevant dirs) | Avoids shuffle in joins and aggregations |
| **Cardinality** | Low (< 10K values) | High (millions of values) |

```python
# Partitioning
df.write.partitionBy("year", "month").parquet("output/partitioned/")

# Reading with partition pruning
spark.read.parquet("output/partitioned/").filter(col("year") == 2024)

# Bucketing (only works with saveAsTable)
df.write.bucketBy(16, "emp_id").sortBy("emp_id").saveAsTable("bucketed_employees")

# Repartitioning in memory
df.repartition(10)                          # Random repartition to 10 partitions
df.repartition(10, "dept_id")               # Hash repartition by dept_id
df.coalesce(5)                              # Reduce partitions (no shuffle)
```

---

### Q22: What is the difference between `repartition()` and `coalesce()`?

**Answer:**

| Feature | `repartition(n)` | `coalesce(n)` |
|---|---|---|
| **Direction** | Increase or decrease partitions | Only decrease partitions |
| **Shuffle** | Yes (full shuffle) | No (narrow transformation) |
| **Data distribution** | Even distribution | May be uneven |
| **Use case** | Before a join/aggregation | Before writing output, reduce small files |

```mermaid
flowchart LR
    subgraph "repartition(4) — Full Shuffle"
        A1["P1"] --> B1["P1"]
        A1 --> B2["P2"]
        A2["P2"] --> B3["P3"]
        A2 --> B4["P4"]
        A3["P3"] --> B1
        A3 --> B2
    end

    subgraph "coalesce(2) — No Shuffle"
        C1["P1"] --> D1["P1"]
        C2["P2"] --> D1
        C3["P3"] --> D2["P2"]
    end
```

---

## 9. Caching & Persistence

### Q23: What is the difference between `cache()` and `persist()`?

**Answer:**

```mermaid
flowchart TB
    CACHE["cache() / persist()"] --> ML["MEMORY_ONLY<br/>Store in JVM heap"]
    CACHE --> MAS["MEMORY_AND_DISK<br/>Spill to disk if<br/>memory is full"]
    CACHE --> DO["DISK_ONLY<br/>Store only on disk"]
    CACHE --> MSE["MEMORY_ONLY_SER<br/>Serialized in memory<br/>(less space, more CPU)"]
    CACHE --> MADSE["MEMORY_AND_DISK_SER<br/>Serialized, spill to disk"]
```

| Method | Storage Level | Description |
|---|---|---|
| `cache()` | `MEMORY_AND_DISK` | Shorthand for default persist |
| `persist(MEMORY_ONLY)` | Memory only | Recompute lost partitions |
| `persist(MEMORY_AND_DISK)` | Memory + Disk | Spill to disk if needed |
| `persist(DISK_ONLY)` | Disk only | When data is too large for memory |
| `persist(MEMORY_ONLY_SER)` | Serialized in memory | Saves space, costs CPU |

```python
from pyspark import StorageLevel

df.cache()
df.persist(StorageLevel.MEMORY_AND_DISK)
df.persist(StorageLevel.DISK_ONLY)
df.unpersist()     # Free memory
df.is_cached        # Check if cached
```

**When to cache:** DataFrame is reused multiple times, after expensive transformations, in iterative algorithms.
**When NOT to cache:** DataFrame used only once, data too large for memory, source already fast (Parquet with pushdown).

---

## 10. Shuffle & Performance Tuning

### Q24: What is a Shuffle and why is it expensive?

**Answer:** A shuffle is the process of **redistributing data across partitions**, typically across the network.

```mermaid
flowchart TB
    subgraph "Before Shuffle"
        P1["Partition 1<br/>(A:1, B:2, A:3)"]
        P2["Partition 2<br/>(B:4, C:5, A:6)"]
        P3["Partition 3<br/>(C:7, B:8, C:9)"]
    end

    P1 -->|"A records"| Q1
    P2 -->|"A records"| Q1
    P3 -->|"A records"| Q1
    P1 -->|"B records"| Q2
    P2 -->|"B records"| Q2
    P3 -->|"B records"| Q2
    P1 -->|"C records"| Q3
    P2 -->|"C records"| Q3
    P3 -->|"C records"| Q3

    subgraph "After Shuffle (groupBy key)"
        Q1["Partition 1<br/>(A:1, A:3, A:6)"]
        Q2["Partition 2<br/>(B:2, B:4, B:8)"]
        Q3["Partition 3<br/>(C:5, C:7, C:9)"]
    end
```

**Why shuffles are expensive:**
1. **Disk I/O** — Data written to disk before transfer
2. **Network I/O** — Data sent across the network
3. **Serialization** — Data must be serialized/deserialized
4. **GC pressure** — Creates many temporary objects

**Operations that cause shuffles:** `groupBy()`, `reduceByKey()`, `join()`, `distinct()`, `repartition()`, `sortBy()`

---

### Q25: How do you tune Spark performance?

**Answer:**

```mermaid
flowchart TB
    PERF["Performance Tuning"] --> PART["Partitioning<br/>Right number of partitions"]
    PERF --> CACHE2["Caching<br/>Reuse expensive results"]
    PERF --> BROAD["Broadcast Joins<br/>Small table joins"]
    PERF --> SER["Serialization<br/>Use Kryo serializer"]
    PERF --> MEM["Memory Tuning<br/>Executor/driver memory"]
    PERF --> SHUF["Reduce Shuffles<br/>Minimize wide transforms"]
    PERF --> AQE["AQE (Spark 3.0+)<br/>Adaptive Query Execution"]
```

```python
# 1. Set shuffle partitions (default 200, tune based on data size)
spark.conf.set("spark.sql.shuffle.partitions", 100)

# 2. Enable Adaptive Query Execution (Spark 3.0+)
spark.conf.set("spark.sql.adaptive.enabled", True)
spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", True)
spark.conf.set("spark.sql.adaptive.skewJoin.enabled", True)

# 3. Use Kryo serialization
spark.conf.set("spark.serializer", "org.apache.spark.serializer.KryoSerializer")

# 4. Broadcast small tables
from pyspark.sql.functions import broadcast
result = large_df.join(broadcast(small_df), "key")

# 5. Avoid UDFs when possible — use built-in functions
# Slow: UDF
from pyspark.sql.functions import udf
upper_udf = udf(lambda x: x.upper())
df.withColumn("upper_name", upper_udf("name"))

# Fast: Built-in function
from pyspark.sql.functions import upper
df.withColumn("upper_name", upper("name"))

# 6. Use Parquet format (columnar, compressed, predicate pushdown)
df.write.parquet("output/")

# 7. Select only needed columns early
df.select("name", "salary").filter(col("salary") > 70000)
```

**Key Configuration Parameters:**

| Parameter | Default | Description |
|---|---|---|
| `spark.sql.shuffle.partitions` | 200 | Partitions after shuffle |
| `spark.default.parallelism` | Total cores | Default parallelism for RDD ops |
| `spark.sql.autoBroadcastJoinThreshold` | 10MB | Auto-broadcast threshold |
| `spark.executor.memory` | 1g | Memory per executor |
| `spark.driver.memory` | 1g | Memory for driver |
| `spark.executor.cores` | 1 | Cores per executor |
| `spark.sql.adaptive.enabled` | true (3.2+) | Enable AQE |

---

### Q26: What is Adaptive Query Execution (AQE)?

**Answer:** AQE (Spark 3.0+) **dynamically optimizes** query plans at runtime based on actual data statistics.

```mermaid
flowchart LR
    A["Static Plan<br/>(Compile time)"] --> B["Execute Stage 1"]
    B --> C["Collect Runtime<br/>Statistics"]
    C --> D["Re-optimize<br/>Remaining Plan"]
    D --> E["Execute Stage 2<br/>(Optimized)"]

    style C fill:#4CAF50,color:white
    style D fill:#2196F3,color:white
```

| Feature | What It Does |
|---|---|
| **Coalesce Shuffle Partitions** | Merges small partitions after shuffle |
| **Switch Join Strategy** | Converts Sort Merge Join to Broadcast Join if one side is small |
| **Skew Join Optimization** | Splits skewed partitions into smaller sub-partitions |

---

## 11. Spark Streaming

### Q27: What is the difference between DStreams and Structured Streaming?

**Answer:**

```mermaid
flowchart TB
    STREAM["Spark Streaming"] --> DS["DStreams (Legacy)<br/>Spark 1.x<br/>Micro-batch on RDDs"]
    STREAM --> SS["Structured Streaming (Modern)<br/>Spark 2.0+<br/>Continuous on DataFrames"]

    style DS fill:#ffcdd2
    style SS fill:#c8e6c9
```

| Feature | DStreams | Structured Streaming |
|---|---|---|
| **API** | RDD-based | DataFrame/Dataset-based |
| **Optimization** | No Catalyst | Full Catalyst optimization |
| **Event time** | No native support | Built-in watermarking |
| **Exactly-once** | At-least-once | Exactly-once (with checkpointing) |
| **Status** | Legacy / maintenance mode | Actively developed |

```python
# Structured Streaming — Read from Kafka
df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "host:9092") \
    .option("subscribe", "topic_name") \
    .load()

# Parse and transform
from pyspark.sql.functions import from_json, col, window
from pyspark.sql.types import StructType, StringType, TimestampType

schema = StructType() \
    .add("user_id", StringType()) \
    .add("action", StringType()) \
    .add("timestamp", TimestampType())

parsed = df.select(from_json(col("value").cast("string"), schema).alias("data")) \
           .select("data.*")

# Aggregation with watermark
result = parsed \
    .withWatermark("timestamp", "10 minutes") \
    .groupBy(window("timestamp", "5 minutes"), "action") \
    .count()

# Write stream
query = result.writeStream \
    .outputMode("update") \
    .format("console") \
    .option("checkpointLocation", "/checkpoint/path") \
    .start()

query.awaitTermination()
```

---

### Q28: What are the output modes in Structured Streaming?

**Answer:**

| Output Mode | Description | Use Case |
|---|---|---|
| **Append** | Only new rows added since last trigger | Simple transforms, no aggregations |
| **Update** | Only rows that changed since last trigger | Aggregations with watermark |
| **Complete** | Entire result table every trigger | Aggregations without watermark |

```mermaid
flowchart LR
    subgraph "Append Mode"
        A1["Batch 1: rows 1-3"] --> A2["Batch 2: rows 4-6"]
        A2 --> A3["Batch 3: rows 7-9"]
    end
    subgraph "Update Mode"
        B1["Batch 1: A=5"] --> B2["Batch 2: A=8, B=3"]
        B2 --> B3["Batch 3: B=7"]
    end
    subgraph "Complete Mode"
        C1["Batch 1: A=5"] --> C2["Batch 2: A=8, B=3"]
        C2 --> C3["Batch 3: A=10, B=7, C=2"]
    end
```

---

## 12. Window Functions in Spark

### Q29: How do you use Window Functions in Spark?

**Answer:**

```python
from pyspark.sql.window import Window
from pyspark.sql.functions import row_number, rank, dense_rank, lag, lead, sum, avg, desc, col

# Define window specification
dept_window = Window.partitionBy("dept").orderBy(desc("salary"))

# ROW_NUMBER, RANK, DENSE_RANK
df.withColumn("row_num", row_number().over(dept_window)) \
  .withColumn("rank", rank().over(dept_window)) \
  .withColumn("dense_rank", dense_rank().over(dept_window))

# Top N per group (top 3 salaries per department)
ranked = df.withColumn("rnk", dense_rank().over(dept_window))
top3 = ranked.filter(col("rnk") <= 3)

# LAG and LEAD
time_window = Window.partitionBy("emp_id").orderBy("month")
df.withColumn("prev_salary", lag("salary", 1).over(time_window)) \
  .withColumn("next_salary", lead("salary", 1).over(time_window)) \
  .withColumn("salary_change", col("salary") - lag("salary", 1).over(time_window))

# Running total
running_window = Window.partitionBy("dept").orderBy("hire_date") \
                       .rowsBetween(Window.unboundedPreceding, Window.currentRow)
df.withColumn("running_total_salary", sum("salary").over(running_window))

# Moving average (last 3 rows)
moving_window = Window.partitionBy("dept").orderBy("hire_date") \
                      .rowsBetween(-2, Window.currentRow)
df.withColumn("moving_avg_salary", avg("salary").over(moving_window))
```

```mermaid
flowchart TB
    WIN["Window Spec"] --> PB["partitionBy<br/>Groups (like GROUP BY<br/>but keeps all rows)"]
    WIN --> OB["orderBy<br/>Sort within partition"]
    WIN --> FRAME["Frame<br/>rowsBetween / rangeBetween"]

    FRAME --> UBP["unboundedPreceding<br/>From start of partition"]
    FRAME --> CR["currentRow<br/>Current row"]
    FRAME --> UBF["unboundedFollowing<br/>To end of partition"]
```

---

## 13. UDFs (User Defined Functions)

### Q30: What are UDFs and when should you use them?

**Answer:**

```mermaid
flowchart TB
    UDF["UDF Types"] --> PUDF["Python UDF<br/>Row-at-a-time<br/>Slowest (serialization overhead)"]
    UDF --> VUDF["Vectorized UDF (Pandas UDF)<br/>Batch processing with Arrow<br/>Much faster"]
    UDF --> SUDF["Scala/Java UDF<br/>Runs in JVM<br/>Fast"]
    UDF --> BUILTIN["Built-in Functions<br/>No overhead<br/>Fastest"]

    style BUILTIN fill:#4CAF50,color:white
    style PUDF fill:#ff6b6b,color:white
```

```python
# Regular Python UDF (slow — serialization per row)
from pyspark.sql.functions import udf
from pyspark.sql.types import StringType

@udf(returnType=StringType())
def categorize_salary(salary):
    if salary > 100000: return "High"
    elif salary > 60000: return "Medium"
    else: return "Low"

df.withColumn("category", categorize_salary("salary"))

# Pandas UDF / Vectorized UDF (fast — batch processing)
import pandas as pd
from pyspark.sql.functions import pandas_udf

@pandas_udf(StringType())
def categorize_salary_v(salary: pd.Series) -> pd.Series:
    return salary.apply(lambda x: "High" if x > 100000 else ("Medium" if x > 60000 else "Low"))

df.withColumn("category", categorize_salary_v("salary"))

# Best: Use built-in functions (no UDF needed)
from pyspark.sql.functions import when

df.withColumn("category",
    when(col("salary") > 100000, "High")
    .when(col("salary") > 60000, "Medium")
    .otherwise("Low"))
```

> **Rule of Thumb:** Always try built-in functions first → Pandas UDF → Regular UDF (last resort).

---

## 14. File Formats & Data Sources

### Q31: Compare different file formats in Spark.

**Answer:**

```mermaid
flowchart TB
    FORMATS["File Formats"] --> COL["Columnar"]
    FORMATS --> ROW["Row-based"]

    COL --> PARQ["Parquet<br/>Default for Spark<br/>Best for analytics"]
    COL --> ORC2["ORC<br/>Optimized for Hive<br/>Good compression"]

    ROW --> CSV2["CSV<br/>Human readable<br/>No schema"]
    ROW --> JSON2["JSON<br/>Semi-structured<br/>Schema inference"]
    ROW --> AVRO2["Avro<br/>Schema evolution<br/>Good for streaming"]
```

| Format | Type | Compression | Schema | Predicate Pushdown | Best For |
|---|---|---|---|---|---|
| **Parquet** | Columnar | Excellent | Embedded | Yes | Analytics, Spark default |
| **ORC** | Columnar | Excellent | Embedded | Yes | Hive workloads |
| **Avro** | Row-based | Good | Embedded + evolution | Limited | Streaming, schema evolution |
| **CSV** | Row-based | None | No | No | Data exchange, small files |
| **JSON** | Row-based | None | Inferred | No | APIs, semi-structured data |
| **Delta** | Columnar (Parquet+) | Excellent | Embedded + evolution | Yes | Data lakehouse, ACID |

```python
# Reading different formats
df = spark.read.parquet("data.parquet")
df = spark.read.orc("data.orc")
df = spark.read.csv("data.csv", header=True, inferSchema=True)
df = spark.read.json("data.json")
df = spark.read.format("avro").load("data.avro")

# Writing different formats
df.write.parquet("output.parquet")
df.write.mode("overwrite").orc("output.orc")
df.write.option("header", True).csv("output.csv")

# Write modes
df.write.mode("overwrite").parquet("output/")    # Replace existing
df.write.mode("append").parquet("output/")       # Add to existing
df.write.mode("ignore").parquet("output/")       # Skip if exists
df.write.mode("errorifexists").parquet("output/") # Error if exists (default)
```

---

### Q32: What is Predicate Pushdown and Column Pruning?

**Answer:**

```mermaid
flowchart LR
    subgraph "Without Pushdown"
        A1["Read ALL data<br/>from storage"] --> B1["Filter in Spark"]
    end
    subgraph "With Predicate Pushdown"
        A2["Read ONLY matching<br/>data from storage"] --> B2["Already filtered!"]
    end

    style A1 fill:#ff6b6b,color:white
    style A2 fill:#4CAF50,color:white
```

| Optimization | What It Does | Supported Formats |
|---|---|---|
| **Predicate Pushdown** | Pushes WHERE filters to the data source | Parquet, ORC, JDBC, Delta |
| **Column Pruning** | Reads only selected columns | Parquet, ORC, Delta |

```python
# Both optimizations happen automatically with Parquet
df = spark.read.parquet("huge_dataset.parquet") \
         .select("name", "salary") \
         .filter(col("salary") > 70000)

# Verify with explain
df.explain(True)
# Physical plan shows: PushedFilters: [IsNotNull(salary), GreaterThan(salary, 70000)]
```

---

## 15. Memory Management & Optimization

### Q33: Explain Spark's memory model.

**Answer:**

```mermaid
flowchart TB
    EXEC["Executor Memory<br/>(spark.executor.memory)"] --> JVM["JVM Heap"]
    JVM --> SPARK_MEM["Spark Memory (60%)<br/>(spark.memory.fraction = 0.6)"]
    JVM --> USER_MEM["User Memory (40%)<br/>User data structures,<br/>UDF variables"]

    SPARK_MEM --> EXEC_MEM["Execution Memory (50%)<br/>Shuffles, joins, sorts,<br/>aggregations"]
    SPARK_MEM --> STOR_MEM["Storage Memory (50%)<br/>Cached DataFrames,<br/>broadcast variables"]

    EXEC --> OFF["Off-Heap Memory<br/>(spark.memory.offHeap.size)<br/>Tungsten"]
```

**Unified Memory Manager (Spark 1.6+):**
- Execution and Storage memory can **borrow from each other**
- If execution needs more memory, it can evict cached data from storage
- Storage cannot evict execution memory (execution has priority)

```python
spark.conf.set("spark.executor.memory", "4g")
spark.conf.set("spark.executor.memoryOverhead", "1g")
spark.conf.set("spark.memory.fraction", "0.6")
spark.conf.set("spark.memory.storageFraction", "0.5")
spark.conf.set("spark.driver.memory", "2g")
```

---

### Q34: What are common causes of OutOfMemoryError in Spark?

**Answer:**

```mermaid
flowchart TB
    OOM["OutOfMemoryError"] --> DRIVER["Driver OOM"]
    OOM --> EXEC2["Executor OOM"]

    DRIVER --> D1["collect() on large data"]
    DRIVER --> D2["Large broadcast variable"]
    DRIVER --> D3["Too many partitions metadata"]

    EXEC2 --> E1["Data skew (one partition too large)"]
    EXEC2 --> E2["Too much cached data"]
    EXEC2 --> E3["Exploding joins (cartesian)"]
    EXEC2 --> E4["Large UDF objects"]
```

| Problem | Solution |
|---|---|
| `collect()` on large data | Use `take(n)`, `show()`, or write to file |
| Data skew | Salting, broadcast join, AQE |
| Too few partitions | `repartition()` to increase parallelism |
| Large broadcast | Increase `spark.driver.memory` or avoid broadcast |
| Excessive caching | `unpersist()` unused DataFrames |
| Executor OOM | Increase `spark.executor.memory` or reduce partition size |

---

## 16. Spark on YARN / Cluster Managers

### Q35: What are the different deploy modes in Spark?

**Answer:**

```mermaid
flowchart TB
    subgraph "Client Mode"
        CLIENT_DRIVER["Driver<br/>(on client machine)"] --> CM1["Cluster Manager"]
        CM1 --> EX1["Executor 1"]
        CM1 --> EX2["Executor 2"]
    end

    subgraph "Cluster Mode"
        CM2["Cluster Manager"] --> CLUSTER_DRIVER["Driver<br/>(on cluster node)"]
        CM2 --> EX3["Executor 1"]
        CM2 --> EX4["Executor 2"]
    end
```

| Feature | Client Mode | Cluster Mode |
|---|---|---|
| **Driver location** | Client machine | Cluster node |
| **Use case** | Interactive (notebooks, spark-shell) | Production jobs |
| **Logs** | Visible on client | On cluster (check YARN UI) |
| **Network** | Driver-Executor traffic over network | All within cluster |
| **Failure** | Client dies → job dies | Client can disconnect |

```bash
# Client mode (default)
spark-submit --master yarn --deploy-mode client app.py

# Cluster mode (production)
spark-submit --master yarn --deploy-mode cluster \
    --num-executors 10 \
    --executor-memory 4g \
    --executor-cores 4 \
    --driver-memory 2g \
    app.py
```

---

### Q36: How do you size a Spark cluster?

**Answer:**

**Example:** Cluster with 10 nodes, each having 16 cores and 64 GB RAM.

```
Recommended configuration:
- Leave 1 core per node for OS/YARN → 15 usable cores per node
- Leave ~1 GB per node for OS → 63 GB usable per node

Option A: Fat executors (fewer, larger)
  --num-executors 10 (1 per node)
  --executor-cores 15
  --executor-memory 55g (leave overhead)

Option B: Balanced (recommended)
  --executor-cores 5 (sweet spot: 2-5 cores)
  --num-executors 29 (10 nodes x 3 executors - 1 for AM)
  --executor-memory 17g ((63 / 3) - overhead)

Option C: Thin executors (many, smaller)
  --executor-cores 2
  --num-executors 74
  --executor-memory 7g
```

> **Rule of Thumb:** 3-5 cores per executor is optimal. Too many cores → GC overhead. Too few → underutilized.

---

## 17. Delta Lake & Data Lakehouse

### Q37: What is Delta Lake?

**Answer:** Delta Lake is an **open-source storage layer** that brings ACID transactions to data lakes.

```mermaid
flowchart TB
    DL["Delta Lake"] --> ACID2["ACID Transactions<br/>Atomic commits"]
    DL --> SCHEMA["Schema Enforcement<br/>and Evolution"]
    DL --> TT["Time Travel<br/>Query historical versions"]
    DL --> UPSERT["Upserts (MERGE)<br/>Update + Insert"]
    DL --> AUDIT["Audit History<br/>Full change log"]
    DL --> SCALABLE["Scalable Metadata<br/>Handles billions of files"]
```

```python
# Write Delta table
df.write.format("delta").save("/delta/employees")

# Read Delta table
df = spark.read.format("delta").load("/delta/employees")

# Upsert (MERGE)
from delta.tables import DeltaTable

delta_table = DeltaTable.forPath(spark, "/delta/employees")
delta_table.alias("target").merge(
    updates_df.alias("source"),
    "target.emp_id = source.emp_id"
).whenMatchedUpdateAll() \
 .whenNotMatchedInsertAll() \
 .execute()

# Time Travel — query a previous version
df_v0 = spark.read.format("delta").option("versionAsOf", 0).load("/delta/employees")
df_ts = spark.read.format("delta").option("timestampAsOf", "2024-01-01").load("/delta/employees")

# View history
delta_table.history().show()

# Schema evolution
df_new.write.format("delta") \
    .option("mergeSchema", "true") \
    .mode("append") \
    .save("/delta/employees")

# VACUUM — clean up old files
delta_table.vacuum(168)  # Delete files older than 168 hours (7 days)
```

---

### Q38: What is the difference between a Data Lake, Data Warehouse, and Data Lakehouse?

**Answer:**

```mermaid
flowchart LR
    DW["Data Warehouse<br/>(Structured, SQL, ACID)<br/>Snowflake, Redshift"]
    DL2["Data Lake<br/>(Raw, all formats, cheap)<br/>S3, ADLS, HDFS"]
    LH["Data Lakehouse<br/>(Best of both)<br/>Delta Lake, Iceberg, Hudi"]

    DW --> LH
    DL2 --> LH
```

| Feature | Data Warehouse | Data Lake | Data Lakehouse |
|---|---|---|---|
| **Data types** | Structured only | All types | All types |
| **Schema** | Schema-on-write | Schema-on-read | Both |
| **ACID** | Yes | No | Yes (Delta/Iceberg) |
| **Cost** | Expensive | Cheap | Cheap |
| **Performance** | Fast queries | Slow without optimization | Fast (with caching/indexing) |
| **Use case** | BI, reporting | ML, raw data storage | Unified analytics |

---

## 18. Scenario-Based Questions

### Q39: How would you read a 1TB CSV file efficiently in Spark?

**Answer:**

```python
# 1. Read with explicit schema (avoid inferSchema on large files)
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType

schema = StructType([
    StructField("id", IntegerType()),
    StructField("name", StringType()),
    StructField("amount", DoubleType()),
    StructField("date", StringType())
])

df = spark.read.csv("s3://bucket/huge_file.csv", header=True, schema=schema)

# 2. Repartition for parallelism
df = df.repartition(200)

# 3. Convert to Parquet for future reads (one-time cost)
df.write.partitionBy("date").parquet("s3://bucket/output_parquet/")

# 4. Future reads are much faster
df = spark.read.parquet("s3://bucket/output_parquet/") \
         .filter(col("date") == "2024-01-01")  # Partition pruning!
```

---

### Q40: How do you handle the small files problem in Spark?

**Answer:** Many small files = many tasks = high overhead.

```mermaid
flowchart LR
    PROBLEM["1000 small files<br/>(1MB each)"] -->|"1000 tasks<br/>High overhead"| SLOW["Slow Processing"]
    SOLUTION["Coalesced to 10 files<br/>(100MB each)"] -->|"10 tasks<br/>Efficient"| FAST["Fast Processing"]
```

```python
# 1. Coalesce before writing
df.coalesce(10).write.parquet("output/")

# 2. Repartition for even distribution
df.repartition(10).write.parquet("output/")

# 3. Use maxRecordsPerFile
df.write.option("maxRecordsPerFile", 1000000).parquet("output/")

# 4. Compact existing small files
df = spark.read.parquet("small_files/")
df.coalesce(10).write.mode("overwrite").parquet("compacted/")

# 5. Delta Lake auto-compaction
spark.conf.set("spark.databricks.delta.autoCompact.enabled", True)
```

---

### Q41: Write a Spark job to find the top 5 most purchased products per category.

**Answer:**

```python
from pyspark.sql.functions import col, sum, dense_rank, desc
from pyspark.sql.window import Window

orders = spark.read.parquet("orders.parquet")
products = spark.read.parquet("products.parquet")
order_items = spark.read.parquet("order_items.parquet")

# Join and aggregate
product_sales = order_items \
    .join(products, "product_id") \
    .groupBy("category", "product_id", "product_name") \
    .agg(
        sum("quantity").alias("total_quantity"),
        sum(col("quantity") * col("unit_price")).alias("total_revenue")
    )

# Rank within each category
window = Window.partitionBy("category").orderBy(desc("total_quantity"))
ranked = product_sales.withColumn("rank", dense_rank().over(window))

# Top 5 per category
top5 = ranked.filter(col("rank") <= 5) \
             .orderBy("category", "rank")

top5.show(50, truncate=False)
```

---

### Q42: How do you deduplicate a streaming DataFrame?

**Answer:**

```python
# Structured Streaming deduplication with watermark
deduped = streaming_df \
    .withWatermark("event_time", "10 minutes") \
    .dropDuplicates(["event_id", "event_time"])

# For batch deduplication — keep latest record per key
from pyspark.sql.window import Window
from pyspark.sql.functions import row_number, desc

window = Window.partitionBy("email").orderBy(desc("updated_at"))
deduped = df.withColumn("rn", row_number().over(window)) \
            .filter(col("rn") == 1) \
            .drop("rn")
```

---

### Q43: Explain the difference between `reduceByKey` and `groupByKey` in RDDs.

**Answer:**

```mermaid
flowchart TB
    subgraph "groupByKey (Inefficient)"
        A1["Partition 1<br/>(A:1, B:2)"] -->|"Shuffle ALL values"| R1["A: 1,3<br/>B: 2,4"]
        A2["Partition 2<br/>(A:3, B:4)"] -->|"Shuffle ALL values"| R1
        R1 --> AGG1["Then reduce:<br/>A:4, B:6"]
    end

    subgraph "reduceByKey (Efficient)"
        B1["Partition 1<br/>(A:1, B:2)"] -->|"Local reduce first"| LR1["A:1, B:2"]
        B2["Partition 2<br/>(A:3, B:4)"] -->|"Local reduce first"| LR2["A:3, B:4"]
        LR1 -->|"Shuffle reduced"| AGG2["A:4, B:6"]
        LR2 -->|"Shuffle reduced"| AGG2
    end

    style A1 fill:#ff6b6b,color:white
    style A2 fill:#ff6b6b,color:white
    style B1 fill:#4CAF50,color:white
    style B2 fill:#4CAF50,color:white
```

| Feature | `groupByKey` | `reduceByKey` |
|---|---|---|
| **Shuffle** | Shuffles ALL values | Combines locally first, then shuffles |
| **Memory** | High (all values in memory) | Low (only aggregated values) |
| **Performance** | Slow | Fast |
| **Use** | When you need all values | When you can combine values |

```python
rdd = sc.parallelize([("a", 1), ("b", 2), ("a", 3), ("b", 4)])

# groupByKey — shuffles all data
rdd.groupByKey().mapValues(sum).collect()
# [('a', 4), ('b', 6)]

# reduceByKey — combines locally first (preferred)
rdd.reduceByKey(lambda a, b: a + b).collect()
# [('a', 4), ('b', 6)]
```

---

### Q44: How do you handle late data in Structured Streaming?

**Answer:**

```mermaid
flowchart LR
    subgraph "Event Time vs Processing Time"
        E1["Event: 10:01<br/>Arrived: 10:05"]
        E2["Event: 10:02<br/>Arrived: 10:03"]
        E3["Event: 10:00<br/>Arrived: 10:15<br/>(LATE!)"]
    end
```

```python
# Watermark: Allow data up to 10 minutes late
result = streaming_df \
    .withWatermark("event_time", "10 minutes") \
    .groupBy(
        window("event_time", "5 minutes"),
        "user_id"
    ) \
    .count()
```

| Concept | Description |
|---|---|
| **Event Time** | When the event actually occurred |
| **Processing Time** | When Spark processes the event |
| **Watermark** | Maximum allowed lateness; late data beyond this is dropped |
| **Window** | Time-based grouping of events |

---

### Q45: Write a spark-submit command for a production job.

**Answer:**

```bash
spark-submit \
    --master yarn \
    --deploy-mode cluster \
    --name "Daily ETL Pipeline" \
    --num-executors 20 \
    --executor-memory 8g \
    --executor-cores 4 \
    --driver-memory 4g \
    --conf spark.sql.shuffle.partitions=200 \
    --conf spark.sql.adaptive.enabled=true \
    --conf spark.sql.adaptive.coalescePartitions.enabled=true \
    --conf spark.sql.adaptive.skewJoin.enabled=true \
    --conf spark.serializer=org.apache.spark.serializer.KryoSerializer \
    --conf spark.dynamicAllocation.enabled=true \
    --conf spark.dynamicAllocation.minExecutors=5 \
    --conf spark.dynamicAllocation.maxExecutors=50 \
    --conf spark.sql.autoBroadcastJoinThreshold=52428800 \
    --jars /path/to/extra-lib.jar \
    --py-files /path/to/utils.zip \
    s3://bucket/jobs/etl_pipeline.py \
    --input s3://bucket/raw/ \
    --output s3://bucket/processed/
```

---

### Q46: What is Dynamic Resource Allocation?

**Answer:** Allows Spark to **add/remove executors** dynamically based on workload.

```mermaid
flowchart LR
    A["Job starts<br/>5 executors"] --> B["Heavy stage<br/>Scale up to 30"]
    B --> C["Light stage<br/>Scale down to 10"]
    C --> D["Idle<br/>Release executors"]
```

```python
spark.conf.set("spark.dynamicAllocation.enabled", True)
spark.conf.set("spark.dynamicAllocation.minExecutors", 5)
spark.conf.set("spark.dynamicAllocation.maxExecutors", 50)
spark.conf.set("spark.dynamicAllocation.executorIdleTimeout", "60s")
spark.conf.set("spark.dynamicAllocation.schedulerBacklogTimeout", "1s")
```

---

### Q47: What is a Broadcast Variable and an Accumulator?

**Answer:**

```mermaid
flowchart TB
    SV["Shared Variables"] --> BV["Broadcast Variable<br/>Read-only, cached on each node<br/>Avoids shipping data with every task"]
    SV --> ACC["Accumulator<br/>Write-only (from executors)<br/>Read on driver<br/>Used for counters/sums"]
```

```python
# Broadcast Variable — share lookup data efficiently
lookup_data = {"US": "United States", "IN": "India", "UK": "United Kingdom"}
broadcast_lookup = sc.broadcast(lookup_data)

# Use in transformation (no network transfer per task)
df.withColumn("country_name",
    when(col("country_code") == "US", lit(broadcast_lookup.value["US"]))
    .when(col("country_code") == "IN", lit(broadcast_lookup.value["IN"]))
    .otherwise(lit("Unknown")))

# Accumulator — count bad records
bad_records = sc.accumulator(0)

def parse_record(record):
    try:
        return process(record)
    except:
        bad_records.add(1)
        return None

rdd.map(parse_record).filter(lambda x: x is not None).collect()
print(f"Bad records: {bad_records.value}")
```

---

### Q48: What is Speculative Execution?

**Answer:** Spark can launch **duplicate copies** of slow-running tasks on other nodes. Whichever copy finishes first is used.

```python
spark.conf.set("spark.speculation", True)
spark.conf.set("spark.speculation.multiplier", 1.5)      # 1.5x slower than median
spark.conf.set("spark.speculation.quantile", 0.75)        # Start after 75% tasks complete
```

> **Use when:** Tasks are slow due to hardware issues (bad disk, slow network). **Avoid when:** Tasks are slow due to data skew (fix skew instead).

---

### Q49: How do you monitor and debug Spark applications?

**Answer:**

```mermaid
flowchart TB
    MON["Monitoring Tools"] --> UI["Spark UI<br/>:4040 (driver)<br/>Jobs, Stages, Storage, SQL"]
    MON --> HIST["History Server<br/>:18080<br/>Completed applications"]
    MON --> YARN2["YARN UI<br/>:8088<br/>Resource usage"]
    MON --> LOGS["Executor Logs<br/>stderr/stdout<br/>Error details"]
    MON --> METRICS["Metrics<br/>Graphite, Prometheus<br/>Custom sinks"]
```

**Key things to check in Spark UI:**
- **Jobs tab** — Failed jobs, long-running jobs
- **Stages tab** — Shuffle read/write sizes, task distribution
- **Storage tab** — Cached DataFrames, memory usage
- **SQL tab** — Query plans, scan sizes
- **Executors tab** — GC time, memory usage, failed tasks

**Common debugging steps:**
1. Check Spark UI for failed/slow stages
2. Look at task distribution (skew = one task much larger)
3. Check GC time (> 10% = memory pressure)
4. Review shuffle read/write (minimize shuffles)
5. Use `df.explain(True)` to check query plan

---

### Q50: Quick Reference — Spark Cheat Sheet

**DataFrame Operations:**

| Operation | Code |
|---|---|
| Read CSV | `spark.read.csv("f.csv", header=True, inferSchema=True)` |
| Read Parquet | `spark.read.parquet("f.parquet")` |
| Filter | `df.filter(col("x") > 10)` |
| Select | `df.select("a", "b")` |
| Add Column | `df.withColumn("new", col("a") * 2)` |
| Rename | `df.withColumnRenamed("old", "new")` |
| Group + Agg | `df.groupBy("x").agg(avg("y"))` |
| Join | `df1.join(df2, "key", "inner")` |
| Sort | `df.orderBy(desc("x"))` |
| Distinct | `df.distinct()` |
| Drop Nulls | `df.na.drop()` |
| Fill Nulls | `df.na.fill(0)` |
| Cache | `df.cache()` |
| Write | `df.write.mode("overwrite").parquet("out/")` |
| SQL | `spark.sql("SELECT * FROM t")` |
| Explain | `df.explain(True)` |
| Count | `df.count()` |
| Schema | `df.printSchema()` |

**Key Configurations:**

| Config | Recommended |
|---|---|
| `spark.sql.shuffle.partitions` | 2-3x total cores |
| `spark.executor.cores` | 3-5 |
| `spark.executor.memory` | 4-8g per executor |
| `spark.sql.adaptive.enabled` | true |
| `spark.serializer` | KryoSerializer |
| `spark.sql.autoBroadcastJoinThreshold` | 10-50MB |
| `spark.dynamicAllocation.enabled` | true (production) |

---

> **Study Tip:** Practice on [Databricks Community Edition](https://community.cloud.databricks.com/) (free) or set up a local Spark instance with `pip install pyspark`. Use `spark.sql.explain(True)` to understand query plans.

---

*Created for interview preparation — covers easy to medium difficulty, most frequently asked Apache Spark questions.*
