# Asynchronous Communication with Kafka and Spring Boot

Practical implementation of an event-driven order management
system using Apache Kafka and Spring Boot.

The project demonstrates asynchronous communication,
message serialization, topic partitioning, consumer groups,
publish/subscribe, load balancing and offset persistence.

## Architecture

![Kafka Architecture](docs/architecture.svg)

The application exposes a REST API for publishing orders
to Kafka. Orders are processed asynchronously by two
independent consumer groups:

- **stock-group:** distributes order processing between
  two stock consumers.
- **mail-group:** independently receives all orders
  and simulates email notifications.

## Technology Stack

| Technology | Version |
|---|---|
| Java | 17 |
| Spring Boot | 4.2.0 |
| Confluent Kafka | 7.5.0 |
| Confluent ZooKeeper | 7.5.0 |
| Maven | Maven Wrapper |
| Lombok | Spring Boot managed |
| Docker | Container runtime |
| curl | REST API testing |

## Project Structure

```text
tp-kafka/
├── docs/
│   └── architecture.svg
├── screenshots/
├── src/
│   ├── main/
│   │   ├── java/com/example/kafka/
│   │   │   ├── config/
│   │   │   │   └── KafkaProducerConfig.java
│   │   │   ├── consumer1/
│   │   │   │   └── StockConsumer.java
│   │   │   ├── consumer2/
│   │   │   │   └── StockConsumer2.java
│   │   │   ├── controller/
│   │   │   │   └── CommandeController.java
│   │   │   ├── mailconsumer/
│   │   │   │   └── MailConsumer.java
│   │   │   ├── model/
│   │   │   │   └── Commande.java
│   │   │   ├── producer/
│   │   │   │   └── CommandeProducer.java
│   │   │   └── TpKafkaApplication.java
│   │   └── resources/
│   │       └── application.properties
│   └── test/
├── pom.xml
├── mvnw
├── mvnw.cmd
└── README.md
```

## Getting Started

### 1. Prerequisites

- JDK 17
- Docker Desktop
- Git
- Internet connection

### 2. Clone the repository

```powershell
git clone https://github.com/Mouad45-bit/spring-cloud-tp-kafka.git
cd spring-cloud-tp-kafka
```

### 3. Start ZooKeeper

```powershell
docker run -d `
    --name zookeeper `
    -p 2181:2181 `
    -e ZOOKEEPER_CLIENT_PORT=2181 `
    confluentinc/cp-zookeeper:7.5.0
```

### 4. Start Kafka

```powershell
docker run -d `
    --name kafka `
    -p 9092:9092 `
    -e KAFKA_BROKER_ID=1 `
    -e KAFKA_ZOOKEEPER_CONNECT=host.docker.internal:2181 `
    -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://localhost:9092 `
    -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 `
    confluentinc/cp-kafka:7.5.0
```

If the containers already exist, restart them instead:

```powershell
docker start zookeeper
docker start kafka
```

Verify the infrastructure:

```powershell
docker ps --filter "name=zookeeper" --filter "name=kafka"

docker exec kafka kafka-topics --bootstrap-server localhost:9092 --list
```

### 5. Start the Spring Boot application

```powershell
.\mvnw.cmd spring-boot:run
```

The application is available at:

`http://localhost:8080`

## Kafka Configuration

| Parameter | Value |
|---|---|
| Bootstrap server | localhost:9092 |
| Topic | commandes |
| Partitions | 3 |
| Replication factor | 1 |
| Stock consumer group | stock-group |
| Mail consumer group | mail-group |
| Message key | Order ID |
| Message value | JSON |
| Auto offset reset | earliest |

The topic is automatically created when the Spring Boot
application starts.

## REST API

### Publish an order

**POST /commandes**

Request body:

```json
{
    "id": "1",
    "produit": "PC Portable",
    "quantite": 10
}
```

Test using curl from PowerShell:

```powershell
'{"id":"1","produit":"PC Portable","quantite":10}' | curl.exe -i -X POST "http://localhost:8080/commandes" `
    -H "Content-Type: application/json" `
    --data-binary "@-"
```

Expected HTTP response:

```text
HTTP/1.1 200

Commande envoyée
```

The API returns without waiting for consumer processing
or broker acknowledgement.

## Kafka Inspection

### List topics

```powershell
docker exec kafka kafka-topics --bootstrap-server localhost:9092 --list
```

### Inspect topic partitions

```powershell
docker exec kafka kafka-topics --bootstrap-server localhost:9092 --describe --topic commandes
```

### Inspect consumer groups

```powershell
docker exec kafka kafka-consumer-groups --bootstrap-server localhost:9092 --describe --group stock-group --group mail-group
```

### Inspect partition assignment

```powershell
docker exec kafka kafka-consumer-groups --bootstrap-server localhost:9092 --describe --group stock-group --members --verbose
```

### Read stored messages

```powershell
docker exec kafka kafka-console-consumer `
    --bootstrap-server localhost:9092 `
    --topic commandes `
    --from-beginning `
    --property print.key=true `
    --property print.partition=true `
    --property print.offset=true
```

Press `Ctrl+C` to stop the console consumer.

## Testing and Validation

The following integration scenarios were performed:

| # | Test | Evidence |
|---|---|---|
| 01 | Kafka and ZooKeeper connectivity | [Screenshot](screenshots/01-kafka-connectivity.png) |
| 02 | Topic creation and partition configuration | [Screenshot](screenshots/02-kafka-topic-configuration.png) |
| 03 | REST API and message publication | [Screenshot](screenshots/03-kafka-command-publication.png) |
| 04 | Stock message consumption | [Screenshot](screenshots/04-stock-consumer.png) |
| 05 | Consumer group and offset inspection | [Screenshot](screenshots/05-stock-consumer-group.png) |
| 06 | Publish/Subscribe | [Screenshot](screenshots/06-kafka-publish-subscribe.png) |
| 07 | Independent consumer groups | [Screenshot](screenshots/07-kafka-independent-consumer-groups.png) |
| 08 | Partition assignment and rebalancing | [Screenshot](screenshots/08-kafka-partition-assignment.png) |
| 09 | Load balancing | [Screenshot](screenshots/09-kafka-load-balancing.png) |
| 10 | Key-based partitioning and message retention | [Screenshot](screenshots/10-kafka-key-partitioning.png) |
| 11 | Offset persistence | [Screenshot](screenshots/11-kafka-offset-persistence.png) |

## Key Concepts Demonstrated

| Concept | Description |
|---|---|
| Asynchronous communication | Producers and consumers operate independently. |
| Serialization | Java objects are converted into JSON messages. |
| Partitioning | Messages are distributed across topic partitions. |
| Key-based ordering | Identical keys are routed to the same partition under a stable partitioning configuration. |
| Publish/Subscribe | Different consumer groups independently receive the same messages. |
| Load balancing | Consumers within the same group share partitions. |
| Rebalancing | Partitions are reassigned when group membership changes. |
| Message retention | Messages remain available after consumption, subject to retention policies. |
| Offset persistence | Consumer groups resume from their committed offsets. |
| Consumer lag | Difference between the log-end offset and the committed offset. |

## Stop the Infrastructure

Stop the Spring Boot application using `Ctrl+C`, then run:

```powershell
docker stop kafka zookeeper
```

To remove the containers:

```powershell
docker rm kafka zookeeper
```

## Scope and Limitations

This project is an educational implementation.

- Stock processing and email notifications are simulated
  through application logs.
- All producers and consumers run within the same
  Spring Boot application.
- A single Kafka broker is used without high availability.
- Broker acknowledgements and advanced failure-handling
  mechanisms are outside the scope of this practical work.

## Author

Mouad FEKKAK

EMSI — Software Engineering

Microservices Architecture and Asynchronous Communication