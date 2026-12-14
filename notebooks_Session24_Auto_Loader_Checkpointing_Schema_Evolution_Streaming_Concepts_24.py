 # Auto Loader is a Databricks feature used for incremental and efficient ingestion of new data files from cloud storage into Databricks, commonly the Bronze layer of the Medallion Architecture.
#You can use Auto Loader to process billions of files to move data into a table or load historical data into a table.Auto Loader scales to support near real-time ingestion of millions of files per hour.

# Structured Streaming is an Apache Spark processing engine that enables scalable, fault-tolerant, incremental processing of streaming data using the DataFrame and SQL APIs.
# Example in Databricks: Structured Streaming processes incoming sales data continuously or in micro-batches and writes the results into a Delta table.
#- Apache Spark: A distributed data-processing engine that processes large amounts of data in parallel. It supports batch and streaming processing.
# - Structured Streaming: A stream-processing engine built on top of Apache Spark that processes streaming data incrementally.
# Remember the relationship:
# Apache  Spark is the overall processing engine, while Structured Streaming is its streaming-processing component.

# Structured Streaming: The processing engine.
# Auto Loader: A Databricks feature that uses Structured Streaming to incrementally ingest files from cloud storage.
# cloudFiles: The source format used to enable Auto Loader in PySpark.

# How does Auto Loader track ingestion progress?
# Auto Loader stores file details(metadata) in a key-value store called RocksDB at the pipeline's checkpoint location.
# This information helps Auto Loader track files and avoid processing the same files again.
# If a failure occurs, Auto Loader uses the checkpoint information to resume processing from where it stopped.
# You don't need to manage the processing state manually because Auto Loader handles fault tolerance and exactly-once semantics, which means records are processed and written to the target table only once, preventing duplicate records when the pipeline restarts, provided the pipeline and destination are configured correctly.

# Difference between Auto Loader and COPY INTO based on checkpointing
# Auto Loader: Uses a checkpoint location to store processing progress and state. If the pipeline fails, it uses the checkpoint information to resume processing from where it stopped.
# COPY INTO: Does not use a Structured Streaming checkpoint. Instead, it maintains a history of previously loaded files in the target table's metadata so that, when the command runs again, already-loaded files can generally be skipped.
# Example:
# - Auto Loader: Processes 100 files, then fails. When restarted with the same checkpoint, it uses the saved progress to continue processing the remaining files.
# - COPY INTO: Loads 100 files, then you run the command again. It checks its ingestion history and generally skips those files, loading only newly arrived files


#  Feature                                                 COPY INTO                                                 Auto Loader 
#   Type                                                  SQL command                                        Databricks ingestion feature 
#   Main purpose                            Loads files from cloud storage into a table             Incrementally ingests new files from cloud storage 
#   New files                            Run the command again to load newly arrived files          Detects and processes new files as the stream runs 
#   Best use case                            One-time loads or occasional batch ingestion          Continuous or frequent incremental ingestion at scale 


# COPY INTO sales
# FROM '/Volumes/my_catalog/my_schema/my_volume/sales/'
# FILEFORMAT = CSV
# FORMAT_OPTIONS ('header' = 'true');


# Explanation:
# - sales — target table where data is loaded.
# - FROM — source path containing CSV files.
# - FILEFORMAT = CSV — specifies the file format.
# - FORMAT_OPTIONS — specifies that the CSV files contain a header.
# Remember: When you run COPY INTO again, it generally skips files that have already been loaded and loads newly arrived files.
# Note: The target table sales must already exist, and the source path must be accessible.

%sql
SHOW CATALOGS;

%sql
SHOW SCHEMAS IN shabaul

%sql
SHOW VOLUMES IN shabaul.default

%sql
SHOW VOLUMES IN shabaul.information_schema

%sql
CREATE VOLUME shabaul.default.shabaul_vol
COMMENT 'This is a landing managed volume'

%sql
CREATE VOLUME shabaul.default.landing
COMMENT 'This is a landing managed volume'

%sql
CREATE VOLUME shabaul.default.landing1
COMMENT 'This is a landing managed volume'

#Create autoloader_input folder in Volume
dbutils.fs.mkdirs("/Volumes/shabaul/default/landing/autoloader_input/2026/10/01")
dbutils.fs.mkdirs("/Volumes/shabaul/default/landing/autoloader_input/2026/10/02")
dbutils.fs.mkdirs("/Volumes/shabaul/default/landing/autoloader_input/2026/10/03")
dbutils.fs.mkdirs("/Volumes/shabaul/default/landing/autoloader_input/2026/10/04")
dbutils.fs.mkdirs("/Volumes/shabaul/default/landing/autoloader_input/2026/10/05")
dbutils.fs.mkdirs("/Volumes/shabaul/default/landing/autoloader_input/2026/10/06")
dbutils.fs.mkdirs("/Volumes/shabaul/default/landing/autoloader_input/2026/10/07")

# #Create checkpoint location in Volume
# dbutils.fs.mkdirs("/Volumes/shabaul/default/landing/autoloader_checkpoint")
# Or
dbutils.fs.mkdirs("/Volumes/shabaul/default/landing/checkpoint/autoloader")

dbutils.fs.cp("/Volumes/shabaul/default/shabaul_vol/autoloader_work_files/retail_2026-10-01.csv", "/Volumes/shabaul/default/landing/autoloader_input/2026/10/01")
dbutils.fs.cp("/Volumes/shabaul/default/shabaul_vol/autoloader_work_files/retail_2026-10-02.csv", "/Volumes/shabaul/default/landing/autoloader_input/2026/10/02")
dbutils.fs.cp("/Volumes/shabaul/default/shabaul_vol/autoloader_work_files/retail_2026-10-03.csv", "/Volumes/shabaul/default/landing/autoloader_input/2026/10/03")


df = (
    spark
    .readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "csv")
    .option("pathGlobFilter", "*.csv")
    .option("header", "true")
    # .option("cloudFiles.useNotifications", "true")
    .option("cloudFiles.schemaHints", "Quantity int, UnitPrice double")
    .option("cloudFiles.schemaLocation","/Volumes/shabaul/default/landing/checkpoint/autoloader/schema")
    .option("cloudFiles.schemaEvolutionMode", "rescue")
    .load(
        "/Volumes/shabaul/default/landing/autoloader_input/*/*/*/"
    )
)

# The default Auto Loader schema evolution mode is addNewColumns when no schema is provided.
# Important: If you provide a schema explicitly, the default is none.


# we create two checkpoints for two different purposes:
# While reading the data:
# schemaLocation: Stores the schema information of incoming data and tracks schema changes.
# This stores schema information, such as the inferred schema and changes to the schema when new columns arrive.
# or example, Auto Loader initially detects InvoiceNo, Quantity, and UnitPrice. Later, a new column Discount arrives. The schemaLocation helps Auto Loader manage schema evolution by storing the updated schema when new columns are added.
# Note: With schemaEvolutionMode = "rescue", the new Discount column is stored in _rescued_data rather than being added to the schema.



# While writing the data:
# checkpointLocation	Stores streaming progress and processing state so that if the stream fails, Spark can resume from where it stopped.
# This stores streaming progress information, such as which files or data have already been processed and the query's recovery state.
# For example, Auto Loader processes 100 files, and the job stops. When the stream restarts using the same checkpoint, Spark can track its previous progress and avoid reprocessing already processed input data unnecessarily.

# Expression	What it returns	Example
# col("_metadata")	All available file metadata fields	Filename, path, size, modification time, etc.
# col("_metadata.file_name")	Only the filename	invoice.csv
# col("_metadata.file_path")	The full source file path	/Volumes/catalog/schema/volume/invoice.csv
# col("_metadata.file_size")	File size in bytes	628

"df.show()

# df = (
#     spark
#     .readStream
#     # Reads data continuously as a streaming DataFrame.
#     # New files can be discovered as they arrive.

#     .format("cloudFiles")
#     #What is cloudFiles?
#     # - cloudFiles is the special format name used by Databricks Auto Loader.
#     # - Auto Loader detects and processes new files as they arrive in a source directory.
#     # - It supports file formats such as CSV, JSON, and Parque
#     #.format("cloudFiles") tells Spark to use Databricks Auto Loader to read files incrementally from a storage location.

#     .option("cloudFiles.format", "csv")
#     # Specifies CSV as the format of the incoming files, Auto Loader will parse the input files as CSV data.

#     .option("pathGlobFilter", "*.csv")
#     # Filters files so that only filenames ending in .csv are considered.
#     # Files with other extensions are ignored by this filter.

#     .option("header", "true")
#     # Treats the first row of each CSV file as column headers.
#     # Column names are taken from the file instead of generated automatically.

#     # .option("cloudFiles.useNotifications", "true")
#     # Enables file-notification-based discovery when properly configured.
#     # It is commented out, so this option is not currently enabled.

#     .option("cloudFiles.schemaHints", "Quantity int, UnitPrice double")
#     # Specifies the expected data types for Quantity and UnitPrice.
#     # Other columns are inferred or handled according to the schema configuration.

#     .option(
#         "cloudFiles.schemaLocation",
#         "/Volumes/shabaul/default/landing/checkpoint/autoloader/schema"
#     )
#     # Specifies where Auto Loader stores its schema information.
#     # This is metadata storage, not the location of the actual CSV files.

#     .option("cloudFiles.schemaEvolutionMode", "rescue")
#     # Keeps unexpected or mismatched data in the rescued-data column.
#     # It does not automatically add newly discovered columns to the table schema.

#     .load(
#         "/Volumes/shabaul/default/landing/autoloader_input/*/*/*/"
#     )
#     # Specifies the input path containing your CSV files in nested folders.
#     # The three wildcards match the three directory levels beneath autoloader_input.
# )

# Auto Loader schema evolution is a feature that automatically updates the schema according to the structure of incoming data, such as when a new column is added to a CSV file.


# How does it work?
# Suppose your first CSV file contains:
# id	name
# 1	Rahul
# 2	Amit

# The next CSV file contains a new column, age:
# id	name	age
# 3	Neha	25
# 4	Ravi	28
# Auto Loader detects the new column and handles it according to the configured cloudFiles.schemaEvolutionMode.


# Mode	             What happens when a new column appears?
# 1.addNewColumns	     Adds the new column to the schema, then stops the stream. The stream must be restarted to process the new schema.
# 2.rescue	         Keeps the existing schema and stores unexpected columns in _rescued_data. The stream continues.
# 3.failOnNewColumns: If Auto Loader detects a new column in an incoming file, the streaming query fails without automatically updating the schema. You must update the schema configuration manually before restarting the stream.

# 4.none	             Does not update the schema. New columns are ignored unless rescued-data handling is configured.
# Suppose your first CSV file has these columns:
# id	name
# 1	Rahul
# 2	Amit
# Your next CSV file contains a new column, age:
# id	name	age
# 3	Neha	25
# With cloudFiles.schemaEvolutionMode = "none":
# - Schema: Auto Loader does not add age to the existing schema.
# - Data: The age column is not automatically added to the output DataFrame.
# - If rescued-data handling is enabled: The age value can be stored in _rescued_data instead.
# _rescued_data is a special column in Auto Loader that stores data that cannot be properly mapped to the defined schema, such as unexpected new columns.

# With addNewColumns:
# 1. Auto Loader detects a new column in an incoming file.
# 2. It updates the schema stored at schemaLocation.
# 3. The streaming query fails/stops because the schema has changed.
# 4. The stream must be restarted to continue processing with the updated schema.

from pyspark.sql.functions import col
(
    df
    .withColumn("__file", col("_metadata.file_name")) #This line adds a new column named __file to your DataFrame and stores the source filename in it for each row.
    Example
    # Suppose Auto Loader reads this file:
    # /Volumes/shabaul/default/landing/autoloader_input/invoice.csv
    # Your original DataFrame might look like this:
    # InvoiceNo	Quantity
    # INV001	5
    # INV002	10
    # After applying .withColumn():
    # InvoiceNo	Quantity	__file
    # INV001	5	invoice.csv
    # INV002	10	invoice.csv
    # Notice that both rows contain the same filename because both came from the same source file.
    .withColumn("Ingestion_timestamp", current_timestamp())
        .writeStream #.writeStream is a PySpark API used to write streaming data to a destination continuously or in controlled batches.
    .option("checkpointLocation", "/Volumes/shabaul/default/landing/checkpoint/autoloader/schema/_schemas/chkpnt_invoice_al_1/")#The checkpoint location stores streaming progress information (such as which input data has been processed) and recovery information, not the actual processed business data.” The actual data is stored in target table.
    .outputMode("append") #Meaning: Writes only new incoming rows to the target table without replacing the existing data.
    .option("mergeSchema", "true")  # For schema evolution(Meaning: updates the target Delta table's schema to accomodate the columns in new upcoming data)
    .trigger(availableNow=True) ## Trigger: .trigger(availableNow=True)	          
                                # What happens: Processes available data in one or more micro-batches, then stops.	    
                                # Schedule / execution: Usually scheduled to run periodically, such as every hour, if configured in a Databricks Job.
    .toTable("shabaul.default.invoice_al_1")
)  #.toTable() specifies the destination table; the table's format determines how the data is stored. We didnt mention format of table, so by default it will be a delta table.




# A micro-batch is a small group of incoming data that Spark processes together in one processing cycle instead of processing every record individually.
# Example in your Auto Loader pipeline
# Suppose 10 CSV files arrive in your source folder.
# Source folder

# 10 CSV files arrive
# Micro-batch 1
# Files 1–3
# Micro-batch 2
# Files 4–7
# Micro-batch 3
# Files 8–10

# Target Delta table
# Records from all processed batches are written here


# PySpark Structured Streaming: Trigger Options and Micro-Batch Processing:
# Trigger: .trigger(availableNow=True)	          
# What happens: Processes available data in one or more micro-batches, then stops.	    
# Schedule / execution: Usually scheduled to run periodically, such as every hour, if configured in a Databricks Job.

# Trigger:	                                                           
# .trigger(processingTime="1 minute")	 
# What happens:Keeps running and processes incoming data in micro-batches, targeting a one-minute interval.	
# Schedule / execution:No separate schedule is required; the query keeps running while active.


# Trigger:	                                                           
# .trigger(once=True)	
# What happens:Processes available data in a single micro-batch, then stops.	
# Schedule / execution:Can be run manually or through a scheduled job; deprecated in newer Spark versions.

# write data to delta table - dev.bronze.invoice_al_1
from pyspark.sql.functions import col

(
    df
    .withColumn("file_name", col("_metadata.file_name"))
    .withColumn("Ingestion_timestamp",current_timestamp())
    .writeStream
    .option("checkpointLocation", "/Volumes/shabaul/default/landing/checkpoint/autoloader/schema/_schemas/chkpnt_invoice_al_1/")
    .outputMode("append")
    .option("mergeSchema", "true")  # For schema evolution
    .trigger(availableNow=True)
    .toTable("shabaul.default.invoice_al_1")
)






# by default the output mode is append
# Append: Adds only new incoming rows to the output, keeping previously added rows unchanged.
# Update: Replaces only the rows that have changed since the last trigger.
# Complete: Replaces the result with the entire updated table. including new and previously existing rows.
# NOTES: Most of the time we use append in streaming



# we create two checkpoints for two different purposes:
# While reading the data:
# schemaLocation: Stores the schema information of incoming data and tracks schema changes.
# This stores schema information, such as the inferred schema and changes to the schema when new columns arrive.
# or example, Auto Loader initially detects InvoiceNo, Quantity, and UnitPrice. Later, a new column Discount arrives. The schemaLocation helps Auto Loader manage schema evolution by storing the updated schema when new columns are added.
# Note: With schemaEvolutionMode = "rescue", the new Discount column is stored in _rescued_data rather than being added to the schema.



# While writing the data:
# checkpointLocation	Stores streaming progress and processing state so that if the stream fails, Spark can resume from where it stopped.
# This stores streaming progress information, such as which files or data have already been processed and the query's recovery state.
# For example, Auto Loader processes 100 files, and the job stops. When the stream restarts using the same checkpoint, Spark can track its previous progress and avoid reprocessing already processed input data unnecessarily.



# Important difference
# Method                             	Purpose
# .toTable("catalog.schema.table")	Writes data to a table.
# .format("delta")	                Specifies Delta format.
# .format("parquet")	                Specifies Parquet format.
# .format("csv")	                    Specifies CSV format.
# .format("json")	                    Specifies JSON format.
# .start()	                        Starts the streaming write.

#We don't write streaming data as a DataFrame because it is already a DataFrame.

%sql
SELECT * FROM shabaul.default.invoice_al_1

-- so total number of records present in all three files is 150

%sql
SELECT __file, count(*) FROM shabaul.default.invoice_al_1 GROUP BY __file
-- group by shows its 150

%sql
SELECT __file, count(1) FROM shabaul.default.invoice_al_1 GROUP BY __file

%sql
SELECT * FROM shabaul.default.invoice_al_1

# what is kafka
# Apache Kafka is a distributed event-streaming platform used to collect, store, and process data continuously in real time.

# In simple words, Kafka transfers data from one system to another as soon as new data arrives.

# Example from real life
# Imagine an online shopping application like Amazon.

# Online Shopping App
# A customer places an order

# Online Shopping App
#         ↓
# Customer places an order
#         ↓
# Apache Kafka
# (Receives and distributes order events)
#         ↓
#  ┌──────────────┬──────────────┬────────────────┐
#  ↓              ↓              ↓
# Database      Analytics     Notification
# Stores order  Tracks sales  Sends confirmation

# #layman
# streaming means something is running continuously
# autoloader continuously track that particular checkpoint location we have provided in read and write file to check if new file has arrived, and as soon as it finds a new file, it picks it up. 
# But there is a drawback for this, the compute actually runs continously. If it finds a new file came, it will load those file and will stop its streaming.

# basically autoloader does tw types of loading, batch loading when files get loaded lets say 1 or 2 times in a day


# .trigger(processingTime='2 minutes') it will check new files after every two minutes, so compute has to remain on

# .trigger(availableNow=True)


%sql
SELECT __file, count(1) FROM shabaul.default.invoice_al_1 GROUP BY __file
-- Initially, the target table contains 150 records. When we rerun the read and write operations, the record count remains 150 because Auto Loader tracks previously processed files using the checkpoint. When new files are added to the source location, Auto Loader processes them, and the total record count increases.”
--Important: This assumes you reuse the same checkpoint location and the new files contain additional records.

dbutils.fs.cp("/Volumes/shabaul/default/shabaul_vol/autoloader_work_files/retail_2026-10-04.csv", "/Volumes/shabaul/default/landing/autoloader_input/2026/10/04")

df = (
    spark
    .readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "csv")
    .option("pathGlobFilter", "*.csv")
    .option("header", "true")
    # .option("cloudFiles.useNotifications", "true")
    .option("cloudFiles.schemaHints", "Quantity int, UnitPrice double")
    .option("cloudFiles.schemaLocation","/Volumes/shabaul/default/landing/checkpoint/autoloader/schema")
    .option("cloudFiles.schemaEvolutionMode", "rescue")
    .load(
        "/Volumes/shabaul/default/landing/autoloader_input/*/*/*/"
    )
)

from pyspark.sql.functions import *
(
    df
    .withColumn("__file", col("_metadata.file_name"))
    .writeStream
    .option("checkpointLocation", "/Volumes/shabaul/default/landing/checkpoint/autoloader/schema/_schemas/chkpnt_invoice_al_1/")
    .outputMode("append")
    .option("mergeSchema", "true")  # For schema evolution
    .trigger(availableNow=True)
    .toTable("shabaul.default.invoice_al_1")
)

%sql
SELECT * FROM shabaul.default.invoice_al_1
-- we can see two rows here

%sql
SELECT __file, count(1) FROM shabaul.default.invoice_al_1 GROUP BY __file

#What is Medallion Architecture?
# “A medallion architecture is a data design pattern used to organize data logically. Its goal is to incrementally and progressively improve the structure and quality of data as it flows through each layer of the architecture.

# - Bronze Layer: Stores raw data as received from the source, preserving its original history.(The Bronze layer stores a copy(replica )of the original source data in its raw form, preserving the data as it was received.)
# - Silver Layer: Cleans, filters, validates, and removes duplicate data to improve data quality.
# - Gold Layer: Contains highly refined, aggregated, and business-ready data for analytics, reporting, and AI/ML applications.
# Data quality and data governance are maintained across all three layers.



# Data Ingestion — Load data from sources such as CSV, JSON, databases, APIs, Kafka, or cloud storage.

# Raw Data Storage — Store the ingested data in a Bronze Delta table, preserving the original data as much as possible.

# Metadata Capture — Record information such as source file name, file path, ingestion timestamp, and source system.
# Basic Schema Handling

# 1. Duplicate Handling (when required) — Apply limited deduplication if the ingestion design requires it, while preserving raw data where possible.
# 2. Error Handling — Capture malformed or unexpected records for investigation rather than silently losing them.

#What is Delta sharing?
# Delta Sharing is an open protocol that allows organizations to securely share live data with other teams, organization, or external partners without needing to copy the data into the recipient's system.

# How Delta Sharing works in Databricks
# 1. Provider: The organization that owns the data.
# 2. Share: A logical collection of tables or other supported assets selected for sharing.
# 3. Recipient: The person or organization receiving access.
# 4. Permissions: The provider grants the recipient permission to access the shared data.
# 5. Access: The recipient uses supported tools to read the data.

#With Delta Sharing give granular level access to other organization, example: inside a catalago for a particular table only.

# Title: JDBC/ODBC Configuration in Databricks

# Use Case: To connect external applications such as Power BI, Python, or other SQL clients to Databricks compute and execute SQL queries on accessible data for analytics and reporting.

# JDBC/ODBC configuration of a Databricks compute cluster. Its purpose is to let external applications connect to Databricks and run SQL queries on data that your workspace can access.
# For example, you could connect Power BI, Python, or another BI tool to Databricks to retrieve data for analysis and reporting.

# What each setting does
# Setting	                         What it means
# Port: 443	                         The network port used for the connection. HTTPS traffic commonly uses port 443.
# Protocol:HTTPS	                 Encrypts communication between the client application and Databricks.
# HTTP Path	                         Identifies the specific compute resource that the client should connect to.
# JDBC URL	                         A complete connection string containing the server address, HTTP path, transport settings, and authentication parameters.
# JDBC/ODBC drivers	Software installed in the external application to communicate with Databricks using JDBC or ODBC.

## How It Works in Practice
# 1. **External Application:** Power BI, Python, or another SQL client initiates a connection to Databricks.
# 2. **JDBC/ODBC Driver:** Uses the connection details and authentication credentials to establish the connection.
# 3. **Databricks Compute:** Receives and executes SQL queries on the accessible data.
# 4. **Query Results:** The results are returned to the external application for analysis and reporting.

# Idempotent means performing the same operation multiple times produces the same final result as performing it once.
# In simple words: Run it once or run it 10 times — the final result stays the same.


# In data engineering (Databricks / PySpark)
# Suppose you load employee data into a Delta table.
# - Non-idempotent: Re-running the pipeline inserts the same records again, creating duplicates.
# - Idempotent: Re-running the pipeline does not create duplicates or change the intended final result.

