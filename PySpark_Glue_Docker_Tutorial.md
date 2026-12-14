# PySpark with AWS Glue, on your laptop

Learn PySpark the way AWS Glue runs it: twenty short, runnable lessons on the AmeriMed healthcare data from the Data Lake course, executed in the official AWS Glue 5.0 Docker image. No AWS account, no cost, results in seconds. Every lesson shows the code, the command and the exact output you should get, and the last lessons open up the Spark UI to show how shuffles and data skew really work.

## How this course works

You run every lesson in a Docker container that holds the same Spark, Python and Glue libraries as an AWS Glue 5.0 job. The lessons read small CSV files from your disk instead of S3, so a lesson finishes in 10 to 30 seconds.

| | |
|---|---|
| **Engine** | AWS Glue 5.0: Apache Spark 3.5.4, Python 3.11, Java 17 (image `public.ecr.aws/glue/aws-glue-libs:5`) |
| **Data** | AmeriMed: patients, doctors, medications, encounters, prescriptions, plus the Lab 10 change set |
| **Lessons** | 20 scripts in `pyspark-course/lessons/`, each with its expected output in `pyspark-course/expected/` |
| **Time** | About 6 hours with exercises; lessons 0–7 fit in a morning |
| **Cost** | Free. Nothing runs in AWS |

For each lesson:

1. Read the goal.
2. Run the command.
3. Compare your terminal with the **Expected output** on this page.
4. Read the **Teaching point**, which explains *why*.
5. Check the **✅ Checkpoint** before you move on.
6. Then change the code and run it again: that is where the learning happens.

> **Teaching point:** A Glue job is a Spark application plus the `awsglue` library (GlueContext, DynamicFrame, Glue transforms). Everything you learn here works unchanged in a Glue job; only the file paths (S3 instead of your disk) and the table catalog change. The last section, *From Docker to AWS Glue*, shows exactly what to change.

## Setup

### 1. Install the tools

- **Docker Desktop** (Windows, Mac) or Docker Engine (Linux). On Windows, use the WSL 2 backend. Give Docker at least **4 GB of memory** (Settings → Resources).
- **Git**, to download the course.
- **VS Code** (optional), to open the lesson files and the output folder.

### 2. Download the course and the Glue image

```bash
git clone -b pyspark-glue-docker-course https://github.com/jaykumsi/tinitiate-aws-glue.git
cd tinitiate-aws-glue/pyspark-course
docker pull public.ecr.aws/glue/aws-glue-libs:5
```

The `-b pyspark-glue-docker-course` part picks the branch that holds this course. The image is about **6.8 GB**. Download it before class, on a good connection.

### 3. Start the container

The course folder holds a `compose.yaml` that starts the Glue image, mounts the course folder inside it at `/home/hadoop/workspace`, and opens port 4040 for the Spark UI.

**Download:** [compose.yaml](pyspark-course/compose.yaml)

```yaml
services:
  glue:
    image: public.ecr.aws/glue/aws-glue-libs:5
    container_name: tini-glue
    entrypoint: ["sleep", "infinity"]      # keep the container running; we run jobs with docker exec
    working_dir: /home/hadoop/workspace
    volumes:
      - ./:/home/hadoop/workspace          # this folder (lessons/, data/) inside the container
    ports:
      - "4040:4040"                        # Spark UI of the job that is running
    environment:
      SPARK_SUBMIT_OPTS: "-Dlog4j2.configurationFile=file:/home/hadoop/workspace/log4j2.properties"
      PYTHONUNBUFFERED: "1"                # print() output appears immediately
```

```bash
docker compose up -d
docker ps --filter name=tini-glue
```

![Starting the Glue container with docker compose and checking it with docker ps](images/pyspark/term-setup.svg)

**✅ Checkpoint:** `docker ps` lists `tini-glue` with status `Up` and port `0.0.0.0:4040->4040/tcp`.

### 4. Run your first lesson

```bash
docker exec -it tini-glue spark-submit lessons/00_hello_glue.py
```

- `docker exec -it tini-glue` runs a command inside the running container.
- `spark-submit` is how every Spark (and Glue) job starts: it launches the driver and runs your Python file.

![Running lesson 0 with spark-submit and the output it prints](images/pyspark/term-run.svg)

**✅ Checkpoint:** you see `Spark version : 3.5.4-amzn-0`, a table with two patients, and `DynamicFrame rows: 2`. The first run takes about 20 seconds while Spark starts.

### 5. Three places to see results

| Where | What you see | How |
|---|---|---|
| **The terminal** | Everything the lesson prints: `show()` tables, schemas, counts | Compare with *Expected output* on this page, or with `pyspark-course/expected/<lesson>.txt` |
| **The `output/` folder** | Files the lessons write (CSV, JSON, Parquet, partition folders) | Open `pyspark-course/output/` in VS Code or Explorer. It is your folder, shared with the container |
| **The Spark UI** | Jobs, stages, tasks, shuffle sizes, query plans | Run a lesson with `-e HOLD_UI=600`, then open **http://localhost:4040** |

A lesson's Spark UI only lives while the lesson runs. `HOLD_UI=<seconds>` keeps the lesson alive at the end so you can explore:

```bash
docker exec -it -e HOLD_UI=600 tini-glue spark-submit lessons/17_skew.py
```

![Holding the Spark UI open for 600 seconds after a lesson finishes](images/pyspark/term-hold-ui.svg)

![The Spark UI Jobs tab at localhost:4040: one row per Spark job, with its stages and tasks](images/pyspark/ui-jobs.png)

Press **Ctrl+C** in the terminal to end the lesson early.

### 6. If something goes wrong

| Symptom | Fix |
|---|---|
| `Error response from daemon: No such container: tini-glue` | Start it: `docker compose up -d` in `pyspark-course/` |
| `No such file or directory: lessons/...` | Run the command from `pyspark-course/`, where `compose.yaml` is |
| `port is already allocated` for 4040 | Another program uses port 4040. Stop it, or change the left side of `"4040:4040"` to `"4050:4040"` and open http://localhost:4050 |
| The lesson is killed, or `java.lang.OutOfMemoryError` | Give Docker more memory (Settings → Resources) |
| On Windows, output files appear with odd permissions | Harmless: the container runs as user `hadoop` |
| You changed `compose.yaml` | Run `docker compose up -d` again to recreate the container |

## The AmeriMed data

The same five tables as the Data Lake course (5 / 5 / 5 / 12 / 5 rows), plus a messy lookup file and the Lab 10 change set. They are small on purpose: you can check every answer by eye.

| File | Rows | Key | Links to |
|---|---|---|---|
| `landing/patients.csv` | 5 | `PatientID` | |
| `landing/doctors.csv` | 5 | `DoctorID` | |
| `landing/medications.csv` | 5 | `MedicationID` | |
| `landing/encounters.csv` | 12 | `EncounterID` | `PatientID`, `DoctorID`, `ParentEncounterID` (another encounter) |
| `landing/prescriptions.csv` | 5 | `PrescriptionID` | `EncounterID`, `MedicationID` |
| `landing/encounter_types.csv` | 5 | `encounter_type` | messy codes: `a `, `B`, `b`, `c`, `D ` |
| `cdc/*_cdc_20250115.csv` | 1–3 each | same keys | `Op` (I/U/D) and `ChangeTs` columns: the Lab 10 change set |

The data is deliberately messy, so the lessons have something to clean:

- spaces around text: `"  Alpha-One  "`;
- mixed case: `beta-Two`, `ALPHA-Six`, status `closed`;
- a missing charge (encounter 4);
- dates stored as numbers: `20240101`;
- a leap day: `20240229`;
- a patient with no encounters (patient 5);
- encounters that point to a parent encounter.

Known totals you will meet again: **total charges 1700**, **medication cost 145.00**. After the change set: **5 / 6 / 5 / 13 / 5 rows**, **charges 1965**, **medication cost 102.50**.

Download the data: [patients.csv](pyspark-course/data/amerimed/landing/patients.csv) · [doctors.csv](pyspark-course/data/amerimed/landing/doctors.csv) · [medications.csv](pyspark-course/data/amerimed/landing/medications.csv) · [encounters.csv](pyspark-course/data/amerimed/landing/encounters.csv) · [prescriptions.csv](pyspark-course/data/amerimed/landing/prescriptions.csv) · [encounter_types.csv](pyspark-course/data/amerimed/landing/encounter_types.csv)

Every lesson imports a small helper, `common.py`. It creates the GlueContext the way a Glue job does, and it sets up a few things for the course:

- it pins Spark to 4 cores (`local[4]`), so every laptop shows the same tasks;
- it uses 4 shuffle partitions instead of 200;
- it switches the Spark UI on;
- it adds the `stage_report()` helper used in the performance lessons.

@code common

## Lesson 1: Read CSV files

**Goal:** load a CSV file three ways (raw strings, inferred types, an explicit schema) and once as a Glue DynamicFrame.

```bash
docker exec -it tini-glue spark-submit lessons/01_read_csv.py
```

@code 01_read_csv
@output 01_read_csv

> **Teaching point:** `inferSchema` reads the file an extra time and guesses. Here it guessed `EncounterDate` as an *integer* (20240101) and `Charge` as an *integer*, which would drop cents. An explicit schema is faster and puts you in control. Text stays exactly as written: the brackets in step 4 show the hidden spaces in `a ` and `D `.

**✅ Checkpoint:** patients has 5 rows. With `inferSchema`, `EncounterDate` is `integer`; with the explicit schema, `Charge` is `decimal(12,2)` and encounter 4's charge is `NULL`.

## Lesson 2: Write CSV, JSON, Parquet

**Goal:** write the same DataFrame in four formats, see the files Spark creates, and read them back.

```bash
docker exec -it tini-glue spark-submit lessons/02_write_formats.py
```

@code 02_write_formats
@output 02_write_formats

Open `pyspark-course/output/02_formats/` to see the folders. Spark always writes a **folder** of `part-*` files, never a single file: each task writes its own part.

> **Teaching point:** Parquet is the format to use in a data lake: it stores the schema, compresses well, and lets Spark read only the columns a query needs. `partitionBy("Region")` turns a column into folders (`Region=North/`), which lesson 18 uses for partition pruning. `mode("overwrite")` makes a lesson safe to rerun; the default mode fails if the folder exists.

**✅ Checkpoint:** four `Region=` folders, and all formats read back as 5 rows.

## Lesson 3: Select, rename and clean columns

**Goal:** pick and rename columns, add new ones with `withColumn`, cast types and clean text.

```bash
docker exec -it tini-glue spark-submit lessons/03_select_transform.py
```

@code 03_select_transform
@output 03_select_transform

> **Teaching point:** DataFrames are immutable: `withColumn` returns a *new* DataFrame. Look closely at `initcap`: it turned `Alpha-One` into `Alpha-one`, because it only capitalizes after a space. Always check cleaning rules against real values. Dividing a `decimal` by an `int` keeps decimals (`66.67`); `NULL` in a calculation gives `NULL`.

**✅ Checkpoint:** `reference_clean` has no leading or trailing spaces, and encounter 3's `charge_per_unit` is `66.67`.

## Lesson 4: Filter rows and when / otherwise

**Goal:** keep only the rows you need, and build a category column from conditions.

```bash
docker exec -it tini-glue spark-submit lessons/04_filter_conditions.py
```

@code 04_filter_conditions
@output 04_filter_conditions

> **Teaching point:** In Python, combine conditions with `&` and `|` (not `and`/`or`) and put each condition in brackets: `(a) & (b)`. `when` is checked from top to bottom and stops at the first match, so put the most specific test (`isNull`) first.

**✅ Checkpoint:** 4 encounters are `Open`; encounter 4 gets `charge_band = unknown` and encounter 7 gets `free`.

## Lesson 5: Find and handle NULLs

**Goal:** count missing values, replace them, and see how NULL behaves in comparisons, sorting and sums.

```bash
docker exec -it tini-glue spark-submit lessons/05_null_checks.py
```

@code 05_null_checks
@output 05_null_checks

> **Teaching point:** `NULL = NULL` is not true, it is `NULL`, so `filter(col == None)` finds nothing. Use `isNull()` or `eqNullSafe`. Aggregates skip NULLs: `count("Charge")` is 11 while `count("*")` is 12, and `sum` still gives 1700.

**✅ Checkpoint:** `Charge` has 1 NULL, `ParentEncounterID` has 1 NULL, and the total of charges is **1700**.

## Lesson 6: Dates and timestamps

**Goal:** turn `20240101` into a real date, take dates apart, format them, and do date arithmetic.

```bash
docker exec -it tini-glue spark-submit lessons/06_dates.py
```

@code 06_dates
@output 06_dates

> **Teaching point:** Store dates as `date` or `timestamp` types, not text or numbers. Only then do sorting, `datediff` and month truncation work. The pattern letters are case-sensitive: `MM` is month, `mm` is minutes. An impossible date (`20230229`) becomes NULL instead of failing the job, so check for NULLs after parsing.

**✅ Checkpoint:** encounter 7 is `2024-02-29` (a Thursday), and `20230229` parses to `NULL`.

## Lesson 7: Sort, distinct and drop duplicates

**Goal:** order rows, find unique values and remove duplicates by a key.

```bash
docker exec -it tini-glue spark-submit lessons/07_sort_distinct.py
```

@code 07_sort_distinct
@output 07_sort_distinct

> **Teaching point:** Text sorts character by character, so `"10"` comes before `"2"`; cast first. `distinct()` on the raw codes finds 5 values, but after `upper(trim(...))` only 4: cleaning changes what "duplicate" means. `dropDuplicates` keeps *one* row per key, and which one is **not guaranteed**. When it matters which row survives, use a window with `row_number` (lessons 11 and 19).

**✅ Checkpoint:** sorted as text the ids run `1, 10, 11, 12, 2, …`. There are 4 cleaned encounter types, 4 patients seen and 6 months with visits.

## Lesson 8: Group by and HAVING

**Goal:** summarize rows per group with `count`, `sum`, `avg`, `min` and `max`, then filter the groups.

```bash
docker exec -it tini-glue spark-submit lessons/08_groupby_having.py
```

@code 08_groupby_having
@output 08_groupby_having

> **Teaching point:** PySpark has no `having()`: a `filter` *after* the `agg` is the HAVING clause, and a `filter` *before* the `groupBy` is the WHERE clause. `groupBy` is a **wide** transformation: rows with the same key have to meet in one task, which means a shuffle (lesson 16).

**✅ Checkpoint:** 12 encounters and total charges **1700.00**. Doctors 2 (580.00) and 1 (450.00) pass `total > 400`.

## Lesson 9: Joins

**Goal:** combine tables with inner, left, anti and semi joins, then join all five tables to cost each prescription.

```bash
docker exec -it tini-glue spark-submit lessons/09_joins.py
```

@code 09_joins
@output 09_joins

> **Teaching point:** Choose the join by the question. **Inner** asks "matching rows only". **Left** asks "everything on the left, matched or not". **Left anti** asks "rows on the left with *no* match", which is the classic way to find orphans or missing data. **Left semi** asks "rows on the left with *a* match" and adds no columns. Joining with `on="patient_id"` keeps one `patient_id` column; joining with an expression keeps both, so use aliases.

**✅ Checkpoint:** patient 5 is the only patient without encounters, and the total medication cost is **145.00**.

## Lesson 10: Set operations

**Goal:** combine and compare two DataFrames with union, intersect and subtract, using the landing and CDC doctor files.

```bash
docker exec -it tini-glue spark-submit lessons/10_set_operations.py
```

@code 10_set_operations
@output 10_set_operations

> **Teaching point:** `union` matches columns **by position**, not by name. In step 3 that silently put `Pediatrics` into `DoctorID`. Use `unionByName` whenever the two sides could have a different column order. `union` keeps duplicates (SQL `UNION ALL`); add `.distinct()` for SQL `UNION`.

**✅ Checkpoint:** union has 7 rows. Doctor 3 is in both files, and doctor 6 is new in the CDC file.

## Lesson 11: Window functions

**Goal:** number, rank and compare rows within a group without collapsing them: `row_number`, `rank`, `lag`/`lead`, running totals.

```bash
docker exec -it tini-glue spark-submit lessons/11_window_functions.py
```

@code 11_window_functions
@output 11_window_functions

> **Teaching point:** A window keeps every row and adds a value computed over its *partition* (the group) in a given *order*. `groupBy` gives one row per group; a window gives every row plus group context. `rank` leaves gaps after ties (1, 1, 3), `dense_rank` does not (1, 1, 2), and `row_number` never ties. "Latest row per key" with `row_number` is the heart of CDC (lesson 19).

**✅ Checkpoint:** charges 300 rank 1 and 1; charges 200 rank 3 (dense rank 2). Patient 4's running total ends at 530.

## Lesson 12: Pivot and unpivot

**Goal:** turn encounter types into columns (a pivot table) and back again.

```bash
docker exec -it tini-glue spark-submit lessons/12_pivot_unpivot.py
```

@code 12_pivot_unpivot
@output 12_pivot_unpivot

> **Teaching point:** Pass the list of pivot values (`["A", "B", "C"]`). Without it, Spark runs an extra job just to find them, and a new value in the data silently adds a column. A missing combination is `NULL`, not 0: decide which one your report needs.

**✅ Checkpoint:** North has A = 100, B = 370, C = 300. South has only C = 400.

## Lesson 13: Spark SQL, CTEs and CTAS

**Goal:** query DataFrames with SQL, structure a query with `WITH`, and create a table from a query.

```bash
docker exec -it tini-glue spark-submit lessons/13_spark_sql_cte.py
```

@code 13_spark_sql_cte
@output 13_spark_sql_cte

> **Teaching point:** `createOrReplaceTempView` gives a DataFrame a name that SQL can use for this session. SQL and the DataFrame API produce the *same* plan, so use whichever reads better. Locally, CTAS writes Parquet into `output/warehouse/` and registers the table in memory. In an AWS Glue job, the catalog is the **Glue Data Catalog**, so the same CTAS creates a table that Athena can query right away.

**✅ Checkpoint:** patient totals 530 + 420 + 400 + 350 = 1700. `doctor_summary` shows Doctor 5 with 0 encounters.

## Lesson 14: Hierarchical queries

**Goal:** walk the `ParentEncounterID` tree from the root down (like SQL `CONNECT BY` or a recursive CTE) and from a leaf up.

```bash
docker exec -it tini-glue spark-submit lessons/14_hierarchy.py
```

@code 14_hierarchy
@output 14_hierarchy

> **Teaching point:** Spark has no recursive query, so you loop: each pass joins the current level to its children until a pass finds none. Each pass makes the plan longer, and `localCheckpoint()` cuts that history so later passes stay fast. Collecting to Python (step 4) is fine for 12 rows, never for millions.

**✅ Checkpoint:** 4 passes, levels with 1 / 2 / 4 / 5 encounters, and the chain `12 → 6 → 3 → 1`.

## Lesson 15: Glue DynamicFrames

**Goal:** use Glue's own frame: `ApplyMapping`, `Filter`, choice types with `ResolveChoice`, `DropNullFields`, and converting to and from DataFrames.

```bash
docker exec -it tini-glue spark-submit lessons/15_dynamicframe.py
```

@code 15_dynamicframe
@output 15_dynamicframe

> **Teaching point:** A DataFrame needs one type per column up front. A DynamicFrame can hold a **choice** when the data disagrees (`charge` is an `int` in one record and a `string` in another), and lets you decide later with `ResolveChoice`. Use DynamicFrames at the edges of a Glue job (crawled sources, Glue writers, bookmarks) and DataFrames in the middle for Spark functions. `toDF()` and `DynamicFrame.fromDF()` are cheap.

**✅ Checkpoint:** the schema shows `charge: choice` with `int` and `string`. `cast:double` gives `100.0` and `200.5`, and `DropNullFields` removes `unused`.

## Lesson 16: Shuffles

**Goal:** see what a shuffle is, find it in a query plan, and measure how much data it moves.

A **narrow** transformation (`filter`, `select`, `withColumn`) works on each partition by itself. A **wide** transformation (`groupBy`, `join`, `orderBy`, `distinct`, `repartition`) needs all rows with the same key in the same task. Spark then writes every row to *shuffle files*, grouped by target partition, and the next stage's tasks read their part from every map task. That is a **shuffle**, shown as `Exchange` in a plan. It costs disk, network and a new stage.

![How a shuffle works: every map task sends rows to every reduce task, grouped by hash of the key](images/pyspark/shuffle-diagram.svg)

```bash
docker exec -it -e HOLD_UI=600 tini-glue spark-submit lessons/16_shuffle.py
```

@code 16_shuffle
@output 16_shuffle

The table after each step comes from `stage_report()`, which reads the same numbers the Spark UI shows. While the lesson holds the UI, open **http://localhost:4040**, choose **SQL / DataFrame**, and click the first query (the `groupBy`):

![Spark UI query plan for the groupBy: HashAggregate before and after the Exchange; 4,000,000 rows in, only 8,000 rows shuffled](images/pyspark/ui-sql-groupby.png)

Read the plan from top to bottom:

1. `Range` produces 4,000,000 rows.
2. The first `HashAggregate` (partial aggregation) reduces them to 8,000 rows: 1,000 doctors × 8 input partitions.
3. The `Exchange` shuffles only those 8,000 rows (37.6 KB).
4. The second `HashAggregate` merges the partial sums.

`repartition` cannot do this, so all 4 million rows cross the shuffle (46.8 MB).

![Spark UI Stages tab: each shuffle starts a new stage, with Shuffle Read and Shuffle Write columns](images/pyspark/ui-stages.png)

> **Teaching point:** Count the `Exchange` nodes in `explain()`: each is a shuffle and a stage boundary. Reduce shuffles by filtering and selecting columns *before* wide operations, by preferring aggregations (which combine before shuffling) and by broadcasting small tables (lesson 17). `spark.sql.shuffle.partitions` (default **200**) sets how many reduce tasks run. With AQE on (the default in Glue 5), Spark merges small partitions at run time: 50 became 1 here.

**✅ Checkpoint:** the `narrow` plan has no `Exchange`, and the `groupBy` plan has one. `groupBy` shuffles about 38 KB, while `repartition` shuffles about 47 MB. With AQE, the reduce stage runs 1 task instead of 50.

## Lesson 17: Data skew

**Goal:** see one hot key make one task do almost all the work, then fix it three ways: salting, AQE skew join and a broadcast join.

**Skew** means the rows are spread unevenly over the shuffle partitions. Every row of one key must go to the *same* task, so if one doctor has 90% of the encounters, one task gets 90% of the rows. The stage then waits for that one task while the other cores sit idle. This is the most common reason a Glue job "hangs at 99%".

```bash
docker exec -it -e HOLD_UI=600 tini-glue spark-submit lessons/17_skew.py
```

@code 17_skew
@output 17_skew

Step 1 counts the rows each shuffle partition receives. On the left, hashing on `doctor_id` sends 7.3 million of the 8 million rows to partition 3. On the right, salting spreads doctor 1 over 32 sub-keys:

![Rows per shuffle partition: one partition holds 7.30M rows with hash on doctor_id; the largest holds 1.45M after salting](images/pyspark/skew-partitions.svg)

In the Spark UI, open **Stages** and click the join stage of the skewed join (the one with ~95 MB shuffle read). The **Summary Metrics** table is where skew shows up: compare **Median** with **Max**.

![Spark UI stage detail for the skewed join: median task 0.5 s and 109K records, max task 3 s and 7.3M records, which spilled 148 MiB](images/pyspark/ui-skewed-stage.png)

The slow task read **7.3 million records (84 MiB) while the median task read 109 thousand**. It also **spilled** 148 MiB to memory and 57 MiB to disk because it did not fit. On a real cluster with gigabytes per key, this is where jobs run out of memory.

The query plan shows why: both sides are shuffled (`Exchange`), sorted (`Sort`) and merged (`SortMergeJoin`):

![Spark UI query plan for the skewed sort-merge join: Exchange and Sort on both sides, then SortMergeJoin](images/pyspark/ui-sql-sortmerge.png)

With **AQE skew join**, Spark notices at run time that partition 3 is much bigger than the others and splits it, so the stage runs 15 tasks of similar size:

![Spark UI stage detail for the AQE skew join: 15 tasks, max 0.5 s; the hot partition became pieces of about 910K records](images/pyspark/ui-aqe-stage.png)

With a **broadcast join**, the 1,000-row doctors table is copied to every task and the 8 million encounters are never shuffled at all:

![Spark UI query plan for the broadcast join: BroadcastExchange of 1,000 rows and a BroadcastHashJoin, with no Exchange on the big side](images/pyspark/ui-sql-broadcast.png)

![Total job time for the same join done four ways, from the run recorded in the expected output above](images/pyspark/skew-times.svg)

Your times will differ with your laptop. The shape will not.

| Fix | How | When to use it | Cost |
|---|---|---|---|
| **Broadcast join** | `F.broadcast(small_df)`, or automatic below `spark.sql.autoBroadcastJoinThreshold` (10 MB) | One side is small (fits in memory on every executor) | Copies the small table to every executor |
| **AQE skew join** | `spark.sql.adaptive.enabled` + `skewJoin.enabled` (both on by default in Glue 5) | Joins on two big tables | Only for joins; thresholds default to 256 MB, made for big data |
| **Salting** | Add a random `salt` to the big side, copy the other side once per salt, join on `(key, salt)` | Skewed joins and aggregations AQE cannot fix | More shuffle data (here 110 MB instead of 95 MB) and a small side 32 times bigger. The slowest task gets much faster; the total gain varies from run to run at this size |
| **Filter or split the hot key** | Handle `doctor_id = 1` separately and `union` the results | One known hot key (often `NULL` or a default value!) | More code |

> **Teaching point:** Diagnose before you fix. In the Spark UI, a stage whose **Max** task duration or shuffle read is many times the **Median** is skewed. Then find the key: `df.groupBy(key).count().orderBy(desc("count"))`. Very often the hot key is `NULL`, an empty string or a placeholder like `-1`, and the right fix is to filter those rows out before the join.

**✅ Checkpoint:** partition 3 holds about 7.3 M rows. The skewed join stage's slowest task is several times its median. The AQE join stage runs more than 8 tasks, and the broadcast join has no shuffle on the encounters.

## Lesson 18: Partitioning in memory and on disk

**Goal:** control in-memory partitions with `repartition` and `coalesce`, write folder partitions with `partitionBy`, and see partition pruning skip files.

```bash
docker exec -it tini-glue spark-submit lessons/18_partitioning.py
```

@code 18_partitioning
@output 18_partitioning

> **Teaching point:** Two different things share the name "partition":
>
> - **In memory**, a partition is a chunk of rows processed by one task. `repartition(n)` reshuffles everything evenly; `coalesce(n)` only merges partitions, with no shuffle.
> - **On disk**, `partitionBy` makes one folder per value. A filter on that column reads only the matching folders (**partition pruning**): 1 of 6 files here, and Athena does the same on S3.
>
> Repartition by the partition column before writing, or every task writes a small file into every folder.

**✅ Checkpoint:** six `encounter_month=` folders. The February filter reads **1 of 6** files. Writing gives 12 files after `repartition(8)` and 6 after `repartition("encounter_month")`.

## Lesson 19: CDC end to end (Lab 10 in PySpark)

**Goal:** apply the Lab 10 change set to the landing snapshot and get exactly the numbers the Data Lake course expects.

In the Data Lake course, DMS writes every insert, update and delete to Bronze, and the Glue job builds Silver from it. This lesson is that logic in plain PySpark:

1. Union the snapshot (as inserts at the beginning of time) with the changes.
2. Keep the newest row per key, by `ChangeTs`.
3. Drop keys whose newest operation is a delete.

```bash
docker exec -it tini-glue spark-submit lessons/19_cdc_end_to_end.py
```

@code 19_cdc_end_to_end
@output 19_cdc_end_to_end

> **Teaching point:** "Latest row per key, then drop deletes" is how every CDC pipeline works, whether it is a `row_number` window here, `MERGE INTO` on an Iceberg table, or a database replica. Encounter 4 changed twice in one file; the window picks the second change (Closed, 175), not the first. Without the window you would keep both rows and count the charge twice.

**✅ Checkpoint:** row counts **5/6/5/13/5**, total charges **1965.00** and medication cost **102.50**, the same as Lab 10 of the Data Lake course.

## From Docker to AWS Glue

The lessons run unchanged in AWS Glue once you change four things:

| In Docker (this course) | In an AWS Glue job |
|---|---|
| Files on your disk: `data/amerimed/landing/` | Files in S3: `s3://<LAKE_BUCKET>/landing/` |
| `common.glue_context()` sets `local[4]`, 4 shuffle partitions, an in-memory catalog | Glue sets the cluster (workers × DPUs); the catalog is the **Glue Data Catalog** |
| Run with `spark-submit lessons/x.py` | Run the job from the Glue console, a trigger or a workflow |
| Spark UI on localhost:4040 | Glue console → job run → **Spark UI** tab (turn on *Spark UI logs*), and CloudWatch logs |

A Glue job script has a small fixed frame around your code: it reads job parameters, and `job.init()` / `job.commit()` make job bookmarks work:

```python
import sys
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.context import SparkContext

args = getResolvedOptions(sys.argv, ["JOB_NAME", "LAKE_BUCKET"])
sc = SparkContext()
glue = GlueContext(sc)
spark = glue.spark_session
job = Job(glue)
job.init(args["JOB_NAME"], args)

encounters = spark.read.option("header", True).csv(f"s3://{args['LAKE_BUCKET']}/landing/encounters/")
# ... the same PySpark you wrote in the lessons ...

job.commit()
```

To read a crawled table instead of a path, use `glue.create_dynamic_frame.from_catalog(database="bronze_db", table_name="...")`, as in the Data Lake course's Lab 7.

## Exercises

Try these after the lessons. Each one changes one script, and your output tells you if you are right.

1. **Lesson 3.** Clean `EncounterReference` so that `ALPHA-Six` becomes `Alpha-Six` (capitalize after a hyphen too). Hint: `split`, `transform` and `array_join`, or `regexp_replace` plus `initcap`.
2. **Lesson 6.** Add `age_in_days` for each encounter as of 2025-01-15, and find the oldest open encounter.
3. **Lesson 9.** List every doctor with the number of *distinct* patients they saw, including Doctor 5 with 0.
4. **Lesson 11.** For each doctor, find the encounter with the highest charge. Ties keep the earliest date.
5. **Lesson 12.** Pivot medication cost by patient (rows) and medication (columns).
6. **Lesson 16.** Run lesson 16 with `spark.sql.shuffle.partitions=200` and AQE off. How many reduce tasks run, and how long does the median one take?
7. **Lesson 17.** Change `SALT = 32` to `SALT = 8` and explain the rows-per-partition output.
8. **Lesson 17.** Make doctor 1 have 50% of the rows instead of 90%. When does the skew stop mattering?
9. **Lesson 19.** Also quarantine encounters whose cleaned `EncounterType` is not A, B or C, and write them to `output/19_quarantine/`.

## Clean up

```bash
docker compose down                                   # stop and remove the container
docker rmi public.ecr.aws/glue/aws-glue-libs:5        # optional: free 6.8 GB
```

Delete `pyspark-course/output/` to remove the files the lessons wrote. Rerunning a lesson recreates them.
