# Kafka Producer/Consumer Sample

This project demonstrates a complete Apache Kafka setup with Python producers and consumers, using Docker Compose for local development and `uv` for Python package management.

## 🏗️ Project Structure

```
kafka_sample/
├── docker-compose.yml      # Kafka infrastructure setup
├── pyproject.toml         # Python dependencies with uv
├── producer.py            # Kafka message producer
├── consumer.py            # Kafka message consumer
└── README.md              # This file
```

## 🚀 Quick Start

### 1. Prerequisites

- Docker and Docker Compose installed
- Python 3.8+ installed  
- uv package manager installed (`pip install uv`)

### 2. Install Python Dependencies

```bash
# Install dependencies using uv
uv sync

# Or if you prefer to create a virtual environment first:
uv venv
source .venv/bin/activate  # On Windows: .venv\Scripts\activate
uv sync
```

### 3. Start Kafka Infrastructure

```bash
# Start all services (Kafka, Zookeeper, Kafka UI)
docker compose up -d

# Check if services are running
docker compose ps
```

This will start:
- **Zookeeper** on port `2181` (coordination service for Kafka)
- **Kafka** on port `9092` (message broker)
- **Kafka UI** on port `8080` (web interface for managing Kafka)

### 4. Run the Examples

Open two terminal windows:

**Terminal 1 - Consumer:**
```bash
python consumer.py
```

**Terminal 2 - Producer:**
```bash
python producer.py
```

### 5. Monitor with Kafka UI

Open your browser and go to `http://localhost:8080` to see:
- Topics and their messages
- Consumer groups and their offsets
- Broker information
- Message throughput metrics

## 🔍 What's Happening?

### Apache Kafka Concepts

**Kafka** is a distributed event streaming platform. Here's what each component does:

1. **Zookeeper**: Manages Kafka cluster metadata and leader election
2. **Kafka Broker**: Stores and serves messages
3. **Topics**: Categories for organizing messages (like database tables)
4. **Partitions**: Subdivisions of topics for scalability
5. **Producers**: Applications that send messages to topics
6. **Consumers**: Applications that read messages from topics
7. **Consumer Groups**: Multiple consumers working together for load balancing

### Message Flow

```
Producer → Kafka Topic → Consumer
```

1. **Producer** (`producer.py`) sends messages to the `user-events` topic
2. **Kafka** stores these messages in partitions
3. **Consumer** (`consumer.py`) reads and processes these messages

### Example Messages

The producer sends various types of user events:

```json
{
  "user_id": 12345,
  "action": "login",
  "ip_address": "192.168.1.100",
  "timestamp": "2023-12-07T10:30:00"
}
```

## 🛠️ Code Deep Dive

### Producer Features

- **JSON Serialization**: Automatically converts Python objects to JSON
- **Message Keys**: For partitioning and ordering
- **Batch Processing**: Sends multiple messages efficiently  
- **Error Handling**: Retries failed sends
- **Timestamps**: Adds timestamps to messages

Key producer configurations:
- `acks='all'`: Ensures message durability
- `retries=3`: Retry failed sends
- `batch_size=16384`: Optimize throughput

### Consumer Features

- **JSON Deserialization**: Converts JSON back to Python objects
- **Consumer Groups**: For horizontal scaling
- **Offset Management**: Tracks which messages have been processed
- **Business Logic**: Processes different message types
- **Error Handling**: Gracefully handles processing errors

Key consumer configurations:
- `auto_offset_reset='earliest'`: Start from beginning
- `enable_auto_commit=True`: Automatically commit offsets
- `group_id`: Enables load balancing between multiple consumers

### Docker Compose Services

**Zookeeper:**
- Manages Kafka cluster state
- Required for Kafka to operate

**Kafka:**
- Message broker with persistent storage
- Exposed on `localhost:9092` for client connections
- Auto-creates topics when first message is sent

**Kafka UI:**
- Web-based management interface
- Monitor topics, messages, and consumer lag
- Great for debugging and visualization

## 🧪 Testing Scenarios

### 1. Basic Message Flow
```bash
# Terminal 1: Start consumer
python consumer.py

# Terminal 2: Send messages
python producer.py
```

### 2. Multiple Consumers (Load Balancing)
```bash
# Terminal 1: Consumer 1
python consumer.py

# Terminal 2: Consumer 2 (same group)
python consumer.py

# Terminal 3: Send messages
python producer.py
```

### 3. Custom Messages
Modify `producer.py` to send your own message types:

```python
custom_message = {
    "event_type": "order_placed",
    "order_id": "ORD-001",
    "amount": 299.99,
    "customer_id": "CUST-456"
}
producer.send_message(custom_message, key="order-001")
```

## 🔧 Configuration Options

### Environment Variables

Create a `.env` file for custom configurations:

```bash
KAFKA_BOOTSTRAP_SERVERS=localhost:9092
KAFKA_TOPIC=user-events
CONSUMER_GROUP_ID=my-app-group
```

### Scaling Considerations

- **Multiple Partitions**: Increase parallelism by creating topics with multiple partitions
- **Consumer Groups**: Run multiple consumer instances for load balancing
- **Batch Size**: Tune producer batch size for throughput vs latency

## 🛡️ Production Considerations

This setup is for development. For production:

1. **Security**: Enable SSL/SASL authentication
2. **Persistence**: Configure proper data retention policies
3. **Monitoring**: Set up metrics and alerting
4. **High Availability**: Run multiple Kafka brokers
5. **Resource Limits**: Set appropriate memory/CPU limits

## 🚪 Cleanup

```bash
# Stop all services
docker compose down

# Remove volumes (deletes all data)
docker compose down -v

# Remove virtual environment
rm -rf .venv
```

## 📚 Learn More

- [Apache Kafka Documentation](https://kafka.apache.org/documentation/)
- [kafka-python Library](https://kafka-python.readthedocs.io/)
- [Docker Compose Reference](https://docs.docker.com/compose/)
- [uv Package Manager](https://github.com/astral-sh/uv)

## 🎯 Next Steps

1. Explore Kafka Streams for real-time processing
2. Add schema validation with Avro or JSON Schema  
3. Implement error handling and dead letter queues
4. Add monitoring with Prometheus and Grafana
5. Try different serialization formats (Avro, Protobuf)

Happy streaming! 🚀
