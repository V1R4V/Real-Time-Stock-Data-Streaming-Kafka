import os
import time
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import UnknownTopicOrPartitionError
from kafka import KafkaProducer
from sqlalchemy import create_engine, text
import report_pb2


def main():

    # ---------------------------------------------------
    # 1. Delete and recreate Kafka topic
    # ---------------------------------------------------
    admin = KafkaAdminClient(bootstrap_servers="localhost:9092")

    try:
        admin.delete_topics(["stock_prices"])
        time.sleep(3)
    except UnknownTopicOrPartitionError:
        pass  # topic didn't exist, ignore

    admin.create_topics([
        NewTopic(
            name="stock_prices",
            num_partitions=4,
            replication_factor=1
        )
    ])

    # ---------------------------------------------------
    # 2. Connect to MySQL using PROJECT env variable
    # ---------------------------------------------------
    project = os.environ["PROJECT"]
    mysql_host = f"{project}-mysql-1"

    engine = create_engine(
        f"mysql+pymysql://root:abc@{mysql_host}/CS544",
        pool_pre_ping=True
    )

    # ---------------------------------------------------
    # 3. Create Kafka Producer with required settings
    # ---------------------------------------------------
    producer = KafkaProducer(
        bootstrap_servers="localhost:9092",
        retries=10,
        acks="all"
    )

    last_id = 0

    # ---------------------------------------------------
    # 4. Infinite loop: read new rows → send protobuf
    # ---------------------------------------------------
    while True:

        # SQLAlchemy 2.0 compliant query using engine.connect()
        with engine.connect() as conn:
            result = conn.execute(
                text(
                    "SELECT id, ticker, date, price "
                    "FROM stock_prices "
                    "WHERE id > :x "
                    "ORDER BY id ASC LIMIT 500"
                ),
                {"x": last_id}
            )
            rows = result.fetchall()

        if not rows:
            time.sleep(0.5)
            continue

        # Send each DB row as a protobuf Kafka message
        for row in rows:
            msg = report_pb2.Report()

            # Convert date to proper string
            date_val = row.date
            if hasattr(date_val, "strftime"):
                msg.date = date_val.strftime("%Y-%m-%d")
            else:
                msg.date = str(date_val)

            msg.price = float(row.price)
            msg.ticker = row.ticker

            key_bytes = row.ticker.encode("utf-8")
            val_bytes = msg.SerializeToString()

            producer.send(
                "stock_prices",
                key=key_bytes,
                value=val_bytes
            )

            last_id = row.id  # advance our read pointer

        producer.flush()


if __name__ == "__main__":
    main()
