# Distributed Message Broker System (Python/Flask)

## Project Overview
Designed and implemented a fault-tolerant, distributed message broker system inspired by Apache Kafka. The system supports multiple producers, consumers, and brokers, facilitating reliable real-time data streaming and topic-based messaging.

## Key Technical Contributions

*   **Distributed Architecture:** Engineered a 3-node broker cluster using **Flask** for RESTful internal and external communication. The system is designed to handle distributed data storage and retrieval.
*   **Custom Leader Election:** Implemented a Zookeeper-like service using raw **Socket Programming** to monitor broker health and perform automatic leader election, ensuring high availability in case of node failures.
*   **Data Persistence & Partitioning:** Developed a file-based storage engine that manages data in partitioned JSON files, allowing for scalable data retention and efficient retrieval.
*   **Replication & Consistency:** Built a replication mechanism that synchronously replicates data across available brokers to prevent data loss and ensure consistency across the cluster.
*   **Producer/Consumer Ecosystem:** Created client-side libraries for Producers and Consumers that support dynamic registration, topic subscription (including "read from beginning"), and real-time message pushing via HTTP webhooks.
*   **REST API Design:** Designed a comprehensive API for topic management (create, delete), message publishing, and consumer group management.

## Technologies Used
*   **Languages:** Python
*   **Frameworks:** Flask
*   **Networking:** Socket Programming, HTTP/REST
*   **Concepts:** Distributed Systems, Leader Election, Replication, Partitioning, Pub/Sub Pattern
