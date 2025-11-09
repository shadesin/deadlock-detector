import sys
import os
import time
from datetime import datetime
from collections import Counter
from pyspark.sql import SparkSession

def main():
    output_path = os.path.join(os.getcwd(), "outputs.txt")
    output_file = open(output_path, "w")
    def oprint(*args, **kwargs):
        print(*args, **kwargs, file=output_file)
        output_file.flush()

    if len(sys.argv) != 3:
        oprint("Usage: spark-submit AOS_Assignment4.py <log_file_path> <num_cores>")
        output_file.close()
        sys.exit(1)

    log_path = sys.argv[1]
    num_cores = sys.argv[2]

    if not os.path.exists(log_path):
        oprint(f"Error: File '{log_path}' not found.")
        output_file.close()
        sys.exit(1)

    spark = SparkSession.builder.appName("AOS_Assignment4").master(f"local[{num_cores}]").getOrCreate()
    sc = spark.sparkContext
    sc.setLogLevel("ERROR")

    lines = sc.textFile(log_path)

    def parse_log(line):
        parts = line.strip().split()
        # Skip blank or invalid lines
        if len(parts) < 5:
            return None
        timestamp = datetime.strptime(parts[0] + " " + parts[1], "%Y-%m-%d %H:%M:%S")
        action, process, resource = parts[2], parts[3], parts[4]
        return (timestamp, action, process, resource)

    parsed = lines.map(parse_log).filter(lambda x: x is not None)

    def to_edge(rec):
        ts, action, pid, rid = rec
        if action == 'WAIT':
            return [((pid, rid), ts)]
        elif action == 'HOLD':
            return [((rid, pid), ts)]
        return []

    edges_with_ts = parsed.flatMap(to_edge)
    edges_earliest = edges_with_ts.reduceByKey(lambda a, b: a if a < b else b)
    edges = edges_earliest.map(lambda kv: kv[0]).cache()

    nodes = edges.flatMap(lambda e: [e[0], e[1]]).distinct()
    num_processes = nodes.filter(lambda n: n.startswith('P')).count()
    num_resources = nodes.filter(lambda n: n.startswith('R')).count()
    num_edges = edges.count()

    oprint(num_processes)
    oprint(num_resources)
    oprint(num_edges)

    adjacency = edges.groupByKey().mapValues(list).cache()
    edge_time_map = dict(edges_earliest.collect())

    detect_start = time.time()
    max_len = 25

    def canonical_cycle(path):
        if path[0] == path[-1]:
            path = path[:-1]
        rotations = [tuple(path[i:] + path[:i]) for i in range(len(path))]
        return min(rotations)

    paths = edges.map(lambda e: (e[1], (e[0], [e[0], e[1]])))
    cycles_rdd = sc.emptyRDD()

    for _ in range(max_len):
        joined = paths.join(adjacency)

        def extend_paths(kv):
            last, ((start, path), nexts) = kv
            results = []
            for nxt in nexts:
                if nxt == start:
                    results.append((nxt, (start, path + [nxt], True)))
                elif nxt not in path:
                    results.append((nxt, (start, path + [nxt], False)))
            return results

        extended = joined.flatMap(extend_paths)
        new_cycles = extended.filter(lambda x: x[1][2]).map(lambda x: tuple(x[1][1]))
        cycles_rdd = cycles_rdd.union(new_cycles)
        paths = extended.filter(lambda x: not x[1][2]).map(lambda x: (x[0], (x[1][0], x[1][1])))

        if paths.isEmpty():
            break

    cycles_list = cycles_rdd.map(canonical_cycle).distinct().collect()
    detect_time = time.time() - detect_start

    oprint(f"{detect_time:.6f}")
    oprint(len(cycles_list))
    for cyc in cycles_list:
        oprint(" ".join(cyc))

    processes_in_cycles = sorted({n for c in cycles_list for n in c if n.startswith('P')})
    oprint(len(processes_in_cycles))
    oprint(" ".join(processes_in_cycles) if processes_in_cycles else "")

    formation_dates = []
    for cyc in cycles_list:
        times = []
        for i in range(len(cyc)):
            u, v = cyc[i], cyc[(i + 1) % len(cyc)]
            if (u, v) in edge_time_map:
                times.append(edge_time_map[(u, v)])
        if times:
            formation_dates.append(max(times).date().isoformat())

    date_counts = Counter(formation_dates)
    for date, count in sorted(date_counts.items()):
        oprint(f"{date} {count}")

    in_deg = edges.map(lambda e: (e[1], 1)).reduceByKey(lambda a, b: a + b)
    out_deg = edges.map(lambda e: (e[0], 1)).reduceByKey(lambda a, b: a + b)

    top_resources = in_deg.filter(lambda x: x[0].startswith('R')).sortBy(lambda x: (-x[1], x[0])).take(5)
    top_processes = out_deg.filter(lambda x: x[0].startswith('P')).sortBy(lambda x: (-x[1], x[0])).take(5)

    for r, d in top_resources:
        oprint(f"{r} {d}")
    for p, d in top_processes:
        oprint(f"{p} {d}")

    sc.stop()
    output_file.close()

if __name__ == "__main__":
    main()