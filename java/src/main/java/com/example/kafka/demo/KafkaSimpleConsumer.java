package com.example.kafka.demo;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.List;
import java.util.Properties;

public class KafkaSimpleConsumer {

    private static final Logger LOGGER = LoggerFactory.getLogger(KafkaSimpleConsumer.class);
    private static final String TOPIC = "kafka.learning.orders";
    private static final String CONSUMER_GROUP_ID = "kafka-java-consumer";
    private static final String STRING_DESERIALIZER = "org.apache.kafka.common.serialization.StringDeserializer";
    private static final String KAFKA_ENDPOINT = "localhost:9092";
    private static final long POLL_TIMEOUT = 100L;

    public static void main(String[] args) {
        KafkaConsumer<String, String> consumer = getKafkaConsumer();
        consumer.subscribe(List.of(TOPIC));
        consumeMessages(consumer);
    }

    private static void consumeMessages(KafkaConsumer<String, String> consumer) {

        while (true) {
            ConsumerRecords<String, String> messages = consumer.poll(Duration.ofMillis(POLL_TIMEOUT));

            for (ConsumerRecord<String, String> message : messages)
                LOGGER.info("Message fetched: partition={}; offset={}; key={}; value={}",
                        message.partition(), message.offset(), message.key(), message.value());
        }
    }

    private static KafkaConsumer<String, String> getKafkaConsumer() {
        Properties kafkaProperties = new Properties();
        kafkaProperties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA_ENDPOINT);
        kafkaProperties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, STRING_DESERIALIZER);
        kafkaProperties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, STRING_DESERIALIZER);
        kafkaProperties.put(ConsumerConfig.GROUP_ID_CONFIG, CONSUMER_GROUP_ID);
        kafkaProperties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        return new KafkaConsumer<>(kafkaProperties);
    }
}
