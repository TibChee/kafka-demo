# Kafka Spring Producer Demo

## Kafka container preparation

Set up the Kafka container 

### Start Kafka container

    docker compose up -d

### Check if the kafka container are up and running

    docker ps

### To shut down and remove the setup, execute this command in the same directory

    docker compose down

## Manage the necessary topic

The `kafka.learning.orders` topic is needed for this demo

### Logging into the Kafka Container

    docker exec -it kafka-broker /bin/bash

### Navigate to the Kafka Scripts directory

    cd /opt/bitnami/kafka/bin

### Creating new Topics

	./kafka-topics.sh \
        --bootstrap-server localhost:29092 \
        --create \
        --topic kafka.learning.orders \
        --partitions 3 \
        --replication-factor 1

### Listing Topics

    ./kafka-topics.sh \
        --bootstrap-server localhost:29092 \
        --list

### Getting details about a Topic

    ./kafka-topics.sh \
        --bootstrap-server localhost:29092 \
        --describe

### Publishing Messages to Topics

    ./kafka-console-producer.sh \
        --bootstrap-server localhost:29092 \
        --topic kafka.learning.orders

### Consuming Messages from Topics

    ./kafka-console-consumer.sh \
        --bootstrap-server localhost:29092 \
        --topic kafka.learning.orders \
        --from-beginning

### Deleting Topics

    ./kafka-topics.sh \
        --bootstrap-server localhost:29092 \
        --delete \
        --topic kafka.learning.orders

## Compile

    mvn clean install

## Run the Produced

    mvn spring-boot:run
 
