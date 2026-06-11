# Ride Sharing Analytics Using Spark Streaming and Spark SQL.
---
## **Prerequisites**
Before starting the assignment, ensure you have the following software installed and properly configured on your machine. The recommended way to run this project is with Docker Compose, which installs PySpark and Faker inside the image automatically — items 1–3 below are only required if you want to run the scripts locally without Docker.

1. **Python 3.x**:
   - [Download and Install Python](https://www.python.org/downloads/)
   - Verify installation:
     ```bash
     python3 --version
     ```

2. **PySpark**:
   - Install using `pip`:
     ```bash
     pip install pyspark
     ```

3. **Faker**:
   - Install using `pip`:
     ```bash
     pip install faker
     ```

4. **Docker Desktop**:
  - Install Docker Desktop and make sure Docker Compose is available.

---

## **Setup Instructions**

### **1. Project Structure**

Ensure your project directory follows the structure below:

```
ride-sharing-analytics/
├── outputs/
│   ├── task_1
│   |    └── CSV files of task 1.
|   ├── task_2
│   |    └── CSV files of task 2.
|   └── task_3
│       └── CSV files of task 3.
├── task1.py
├── task2.py
├── task3.py
├── data_generator.py
├── Dockerfile
├── docker-compose.yml
├── requirements.txt
└── README.md
```

- **data_generator.py**: generates a constant stream of input data of the schema (trip_id, driver_id, distance_km, fare_amount, timestamp). It serves each consumer (task1, task2, task3) on its own thread so every task receives the full stream concurrently.
- **outputs/**: CSV files of processed data of each task stored in respective folders.
- **Dockerfile / docker-compose.yml / requirements.txt**: container setup that builds the Python + Spark image and runs the generator and all three tasks together.
- **README.md**: Assignment instructions and guidelines.
  
---

### **2. Running the Analysis Tasks**

Run everything with Docker Compose.

1. **Build and start the pipeline**:
  ```bash
  docker compose up --build
  ```

2. **Verify the outputs**:
  Each task writes its CSV results to its own folder. Task 1 additionally prints the parsed stream to the console (visible in the `task1` container logs).
  ```bash
  ls outputs/task_1   # parsed ride events: trip_id, driver_id, distance_km, fare_amount, timestamp
  ls outputs/task_2   # driver aggregations: driver_id, total_fare, avg_distance
  ls outputs/task_3   # windowed fares: window_start, window_end, total_fare
  ```
  > The tasks stream continuously, so the number of `batch_*.csv` files grows the longer the stack runs. Task 3 windows only appear after a couple of minutes of data.

3. **Stop the stack**:
  ```bash
  docker compose down
  ```

---

## **Overview**

In this assignment, we will build a real-time analytics pipeline for a ride-sharing platform using Apache Spark Structured Streaming. we will process streaming data, perform real-time aggregations, and analyze trends over time.

## **Objectives**

By the end of this assignment, you should be able to:

1. Task 1: Ingest and parse real-time ride data.
2. Task 2: Perform real-time aggregations on driver earnings and trip distances.
3. Task 3: Analyze trends over time using a sliding time window.

---

## **Task 1: Basic Streaming Ingestion and Parsing**

1. Ingest streaming data from the provided socket using Spark Structured Streaming.
2. Parse the incoming JSON messages into a Spark DataFrame with proper columns (trip_id, driver_id, distance_km, fare_amount, timestamp).

## **Instructions:**
1. Create a Spark session.
2. Use spark.readStream.format("socket") to read from the configured stream host and port.
3. Parse the JSON payload into columns.
4. Print the parsed data to the console (using .writeStream.format("console")).

---

## **Task 2: Real-Time Aggregations (Driver-Level)**

1. Aggregate the data in real time to answer the following questions:
  • Total fare amount grouped by driver_id.
  • Average distance (distance_km) grouped by driver_id.
2. Output these aggregations to CSV files (and the console) in real time.

## **Instructions:**
1. Reuse the parsed DataFrame from Task 1.
2. Group by driver_id and compute:
3. SUM(fare_amount) as total_fare
4. AVG(distance_km) as avg_distance
5. Store the result in csv

---

## **Task 3: Windowed Time-Based Analytics**

1. Convert the timestamp column to a proper TimestampType.
2. Perform a 5-minute windowed aggregation on fare_amount (sliding by 1 minute and watermarking by 1 minute).

## **Instructions:**

1. Convert the string-based timestamp column to a TimestampType column (e.g., event_time).
2. Use Spark’s window function to aggregate over a 5-minute window, sliding by 1 minute, for the sum of fare_amount.
3. Output the windowed results to CSV.

---

## 📬 Submission Checklist

- [x] Python scripts 
- [x] Output files in the `outputs/` directory  
- [x] Completed `README.md`  
- [x] Commit everything to GitHub Classroom  
- [x] Submit your GitHub repo link on canvas

---

