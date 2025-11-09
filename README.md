# Advanced Operating Systems — Assignment 4
## Distributed Deadlock Detection using PySpark (Iterative MapReduce)

**Name:** Souradeep Das  
**Roll Number:** 2025201004  
**Institute:** IIIT Hyderabad  

---

## Objective
Implement a distributed cycle detection system in a Resource Allocation Graph (RAG) using the MapReduce paradigm in **PySpark**.  
The algorithm identifies deadlock cycles up to a maximum path length of 25 and evaluates **scalability across input sizes and CPU cores**.

---

## Input Description
Each input log file records resource allocation and waiting events, with one event per line:

```
<timestamp> <event_type> <process_id> <resource_id>
```

Where:
- **WAIT** → Process requests Resource (edge P → R)  
- **HOLD** → Resource allocated to Process (edge R → P)

Example:
```
2025-10-25 00:28:37 WAIT P105 R024
```

Datasets used:
| Dataset | Lines |
|----------|-------|
| sample_hpc_rag.log | 200 |
| test_1047.log | 1,047 |
| test_10497.log | 10,497 |
| test_52497.log | 52,497 |

---

## Execution Instructions

### On ADA Cluster (IIIT Hyderabad)
Submit using **SLURM**:

```bash
#!/bin/bash
#SBATCH --job-name=AOS_A4_2025201004
#SBATCH --nodes=1
#SBATCH --ntasks=1
#SBATCH --cpus-per-task=4
#SBATCH --time=00:10:00
#SBATCH --partition=u22

export JAVA_HOME=$HOME/apps/java11
export SPARK_HOME=$HOME/apps/spark
export PATH=$JAVA_HOME/bin:$SPARK_HOME/bin:$PATH

cd $SLURM_SUBMIT_DIR

spark-submit AOS_Assignment4.py ../test_files/test_10497.log 4
```

Submit:
```bash
sbatch run_assignment4.sh
```

Monitor:
```bash
squeue -u cs3304.007
```

---

## Output Format
Each run produces a text file named:
```
outputs.txt
```

Output fields:
1. Number of unique Processes  
2. Number of unique Resources  
3. Total edges  
4. Execution time (s)  
5. Number of cycles  
6. Cycle details  
7. Processes involved in deadlocks  
8. Deadlock formation timeline  
9. Top resources by in-degree  
10. Top processes by out-degree  

---

## Algorithm Description

### Step 1: Parsing and Edge Construction
- Parse log lines → `(timestamp, action, process, resource)`.
- WAIT → edge (P, R), HOLD → edge (R, P).
- Keep earliest timestamp per edge via `reduceByKey(min)`.

### Step 2: Graph Formation
- Build adjacency map: `(node, [neighbors])` using `groupByKey()`.

### Step 3: Iterative Path Propagation
- Initialize RDD `paths` with direct edges: `(lastNode, (startNode, [startNode, lastNode]))`.
- For up to 25 iterations:
  - Join `paths` with adjacency on `lastNode`.
  - Extend each path with neighbor nodes:
    - If `neighbor == startNode`: mark as **cycle**.
    - Else, append node if not already in path.
  - Deduplicate and canonicalize cycles.
  - Stop early if `paths` becomes empty.

### Step 4: Aggregation
- Collect distinct canonical cycles.
- Output metrics (node counts, edges, cycles, runtime).

---

## Performance Evaluation

### Experimental Setup
- Environment: **ADA Cluster, IIIT Hyderabad**
- Framework: **Apache Spark 3.4.1 (local mode)**
- Language: **Python 3.10.12**
- Java: **OpenJDK 11**

### Dataset and Core Variations
Each dataset tested with cores 1–8.

| Dataset | Cores | Time (s) | Cycles |
|:--------:|:------:|:---------:|:--------:|
| 200 | 1–8 | 10.1 → 12.6 | 3 |
| 1,047 | 1–8 | 77.9 → 125.9 | 49 |
| 10,497 | 1–8 | 86.4 → 118.4 | 499 |
| 52,497 | 1–8 | 106.7 → 121.5 | 2,499 |

---

## Observations
- Structural graph metrics (nodes, edges, cycles) are independent of core count — correctness unaffected by parallelism.  
- Execution time decreases initially (up to 5–6 cores) and plateaus or fluctuates beyond that point due to Spark overheads.  
- For small datasets, startup cost dominates.  
- For larger datasets (10k–50k lines), scaling behavior stabilizes but remains sub-linear due to communication and shuffle costs.  

---

## Key Insights
- **RAG structure** is deterministic — only timing changes with cores.  
- **Parallel overhead** outweighs benefits for small inputs.  
- **Non-linear scalability** demonstrates the Amdahl’s Law ceiling under distributed computation.  

---

## Files Included

```
2025201004_Assignment4/
│
├── AOS_Assignment4.py
├── Report.pdf
└── README.md
```

---

## References
- Apache Spark Documentation — RDD Operations and MapReduce Paradigm  

---

## Author
**Souradeep Das**  
Roll No: 2025201004  
M.Tech (CSE)  
IIIT Hyderabad
