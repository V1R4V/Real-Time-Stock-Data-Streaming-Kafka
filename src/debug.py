import time
from kafka import KafkaConsumer
import report_pb2


def main():

    # ---------------------------------------------------
    # 1. Create Kafka consumer in group_id "debug"
    # ---------------------------------------------------
    consumer = KafkaConsumer(
        "stock_prices",
        bootstrap_servers="localhost:9092",
        group_id="debug",
        auto_offset_reset="latest",     # DO NOT seek to earliest
        enable_auto_commit=True,
        consumer_timeout_ms=1000,       # so the loop doesn’t lock up
    )

    print("Debug consumer started. Waiting for messages...\n")

    # ---------------------------------------------------
    # 2. Loop forever reading messages
    # ---------------------------------------------------
    while True:
        for msg in consumer:

            # msg.key is ticker in bytes
            ticker = msg.key.decode("utf-8")

            # msg.value is protobuf bytes
            pb = report_pb2.Report()
            pb.ParseFromString(msg.value)

            # dictionary in required format
            out = {
                "ticker": ticker,
                "date": pb.date,
                "price": f"{pb.price:.4f}",
                "partition": msg.partition
            }

            print(out)

        # give up control briefly
        time.sleep(0.1)


if __name__ == "__main__":
    main()
