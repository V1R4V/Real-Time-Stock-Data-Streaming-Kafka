import os, sys, time, json
from kafka import KafkaConsumer, TopicPartition
from subprocess import check_output, run
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from pyarrow.fs import HadoopFileSystem
import report_pb2

# Required for HDFS
os.environ["CLASSPATH"] = str(
    check_output([os.environ["HADOOP_HOME"] + "/bin/hdfs", "classpath", "--glob"]),
    "utf-8"
)

broker     = "localhost:9092"
topic_name = "stock_prices"


def load_checkpoint(partition_id):
    fname = f"partition-{partition_id}.json"
    if not os.path.exists(fname):
        return None
    with open(fname, "r") as f:
        return json.load(f)


def save_checkpoint(partition_id, batch_id, offset):
    fname = f"partition-{partition_id}.json"
    tmp_name = fname + ".tmp"

    # Atomic local write using .tmp → rename
    with open(tmp_name, "w") as f:
        json.dump({"batch_id": batch_id, "offset": offset}, f)

    os.replace(tmp_name, fname)   # atomic on POSIX


def atomic_write_parquet(df, partition_id, batch_id, hdfs):
    """
    Atomically writes Parquet to HDFS using tmp → move.
    """
    filename = f"partition-{partition_id}-batch-{batch_id}.parquet"
    hdfs_path = f"/data/{filename}"
    hdfs_tmp  = hdfs_path + ".tmp"

    # Convert to Parquet in memory
    table = pa.Table.from_pandas(df)

    # Write tmp file into HDFS
    with hdfs.open_output_stream(hdfs_tmp) as out_f:
        pq.write_table(table, out_f)

    # Atomic rename tmp -> final
    hdfs.move(hdfs_tmp, hdfs_path)

    print(f"[OK] Atomically wrote {filename} → hdfs://boss:9000{hdfs_path}")


def main():
    if len(sys.argv) != 2:
        print("Usage: python consumer.py <partition_number>")
        sys.exit(1)

    partition_id = int(sys.argv[1])
    tp = TopicPartition(topic_name, partition_id)

    # --------------------------
    # Connect to HDFS
    # --------------------------
    hdfs = HadoopFileSystem("boss", 9000)

    # --------------------------
    # Kafka Consumer (manual assign)
    # --------------------------
    consumer = KafkaConsumer(
        bootstrap_servers=broker,
        group_id=None,                 # NO consumer group
        enable_auto_commit=False,
        auto_offset_reset="earliest"   # we manually override with checkpoint
    )

    consumer.assign([tp])

    print(f"[START] Consumer assigned to partition {partition_id}")

    # --------------------------
    # Crash Recovery
    # --------------------------
    checkpoint = load_checkpoint(partition_id)

    if checkpoint:
        batch_id = checkpoint["batch_id"]
        offset   = checkpoint["offset"]
        print(f"[RECOVERY] Found checkpoint → batch={batch_id}, offset={offset}")
        consumer.seek(tp, offset)
    else:
        print("[RECOVERY] No checkpoint found → starting at offset 0")
        batch_id = 0
        consumer.seek(tp, 0)

    # --------------------------
    # Buffers
    # --------------------------
    batch_size = 500
    buffer = {"date": [], "price": [], "ticker": []}

    # --------------------------
    # Main consume loop
    # --------------------------
    while True:
        msg_pack = consumer.poll(timeout_ms=1000)

        if not msg_pack:
            continue

        for tp, messages in msg_pack.items():
            for msg in messages:

                # Decode protobuf
                pb = report_pb2.Report()
                pb.ParseFromString(msg.value)

                buffer["date"].append(pb.date)
                buffer["price"].append(pb.price)
                buffer["ticker"].append(pb.ticker)

                # When full → write Parquet + checkpoint
                if len(buffer["date"]) == batch_size:

                    df = pd.DataFrame(buffer)

                    # ---------- Atomic Parquet Write ----------
                    atomic_write_parquet(df, partition_id, batch_id, hdfs)

                    # ---------- Save Checkpoint (atomic local write) ----------
                    new_offset = msg.offset + 1   # next unread position
                    save_checkpoint(partition_id, batch_id, new_offset)
                    print(f"[CHECKPOINT] batch={batch_id}, offset={new_offset}")

                    # Reset batch
                    batch_id += 1
                    buffer = {"date": [], "price": [], "ticker": []}


if __name__ == "__main__":
    main()
