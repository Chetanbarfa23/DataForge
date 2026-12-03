
import json
import time
import random
import logging
from datetime import datetime, timezone

from kafka import KafkaProducer
from kafka.errors import KafkaError


# ==========================================
# STEP 1: Logging setup
# Terminal par program ki information dikhane ke liye
# ==========================================
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)


# ==========================================
# STEP 2: Kafka ka address aur topic set karo
# ==========================================

# Kafka broker mere local computer par chal raha hai
BOOTSTRAP_SERVERS = "localhost:9092"

# Product ka data is topic mein bhejna hai
TOPIC_NAME = "products"


# ==========================================
# STEP 3: Random product event banao
# Har baar function call hoga, naya event banega
# ==========================================
def create_product_event() -> dict:

    return {
        # Har event ko ek random ID do
        "event_id": f"evt-{random.randint(100000, 999999)}",

        # Batao ki customer ne product dekha hai
        "event_type": "product_view",

        # Random product ID generate karo
        "product_id": random.randint(1, 1000),

        # List mein se koi ek product choose karo
        "product_name": random.choice(
            [
                "Laptop",
                "Smartphone",
                "Headphones",
                "Keyboard",
                "Monitor",
            ]
        ),

        # 100 se 50000 ke beech random price banao
        "price": round(random.uniform(100, 50000), 2),

        # Event kab bana, uska current UTC time save karo
        "event_timestamp": datetime.now(timezone.utc).isoformat(),
    }


# ==========================================
# STEP 4: Main function start karo
# Yahin se Kafka Producer ka main kaam shuru hoga
# ==========================================
def main() -> None:

    # Kafka ko data bhejne ke liye Producer banao
    producer = KafkaProducer(

        # Kafka server ka address batao
        bootstrap_servers=BOOTSTRAP_SERVERS,

        # Python dictionary ko JSON bytes mein convert karo
        # Kyunki Kafka ko message bytes ke form mein bhejte hain
        value_serializer=lambda event: json.dumps(event).encode("utf-8"),

        # Required in-sync replicas se acknowledgement maango
        acks="all",

        # Retryable failure aaye toh maximum 3 baar retry karo
        retries=3,
    )

    # Terminal par batao ki producer ready hai
    logging.info("Producer initialized for Kafka at %s", BOOTSTRAP_SERVERS)

    # Batao ki data kis topic mein bhejna hai
    logging.info("Sending product events to topic '%s'", TOPIC_NAME)

    try:
        # Jab tak program stop nahi hota, kaam repeat karo
        while True:

            # STEP 5: Ek naya product event banao
            event = create_product_event()

            # STEP 6: Product event Kafka ke topic mein bhejo
            future = producer.send(
                TOPIC_NAME,
                value=event,
            )

            # STEP 7: Kafka se send ka result aane ka wait karo
            # Maximum 10 seconds tak wait karega
            metadata = future.get(timeout=10)

            # STEP 8: Successful send ki details terminal par dikhao
            logging.info(
                "Event sent | topic=%s | partition=%s | offset=%s | event=%s",
                metadata.topic,       # Message kis topic mein gaya
                metadata.partition,   # Kis partition mein store hua
                metadata.offset,      # Partition mein message ka position
                event,                # Kaunsa product event bheja
            )

            # STEP 9: Do second ruk jao, phir naya event banao
            time.sleep(2)

    # Agar main Ctrl + C dabata hoon toh program ko stop karo
    except KeyboardInterrupt:
        logging.info("Producer stopped by user.")

    # Agar Kafka se related error aaye toh usko log karo
    except KafkaError:
        logging.exception("Kafka error while sending product events.")
        raise

    finally:
        # Program band hote waqt Producer ko close karo
        producer.close()
        logging.info("Kafka producer closed.")


# ==========================================
# STEP 10: Program ko start karne ka point
# File directly run hogi toh main() chalega
# ==========================================
if __name__ == "__main__":
    main()
