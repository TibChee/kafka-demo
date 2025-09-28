package com.example.kafka.demo;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;
import java.util.Random;
import java.util.stream.IntStream;

public class KafkaSimpleProducer {

    private static final Logger LOGGER = LoggerFactory.getLogger(KafkaSimpleProducer.class);
    private static final String TOPIC = "kafka.learning.orders";
    private static final String STRING_SERIALIZER = "org.apache.kafka.common.serialization.StringSerializer";
    private static final String KAFKA_ENDPOINT = "localhost:9092";
    private static final int ORDER_RANGE = 10;
    private static final int MESSAGE_COUNT = 100;
    private static final int DELAY = 1000;


    public static void main(String[] args) {
        KafkaProducer<String, String> producer = getKafkaProducer();
        var producerId = getProducerId(args);
        produceMessage(producer, producerId);
    }

    private static KafkaProducer<String, String> getKafkaProducer() {
        Properties kafkaProperties = new Properties();
        kafkaProperties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA_ENDPOINT);
        kafkaProperties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, STRING_SERIALIZER);
        kafkaProperties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, STRING_SERIALIZER);
        return new KafkaProducer<>(kafkaProperties);
    }

    private static int getProducerId(String[] args) {
        try {
            return Integer.parseInt(args[0]);
        } catch (Exception e) {
            return  1;
        }
    }

    private static void produceMessage(KafkaProducer<String, String> producer, int producerId) {
        try (producer) {
            IntStream
                    .range(0, MESSAGE_COUNT)
                    .forEach(i -> {
                        var orderId = (new Random()).nextInt(ORDER_RANGE);
                        var key = String.format("OrderId_%d", orderId);
                        var value = String.format("This is order #%d, from Producer #%d, message #%d", orderId, producerId, i);
                        ProducerRecord<String, String> kafkaRecord = new ProducerRecord<>(TOPIC, key, value);
                        LOGGER.info("Sending Message: key={}; value={}", kafkaRecord.key(), kafkaRecord.value());
                        producer.send(kafkaRecord);
                        delay();
                    });
        } catch (Exception e) {
            System.err.println("Huston, we have a problem: " + e.getMessage());
        }
    }

    private static void delay() {
        try {
            Thread.sleep(DELAY);
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        }
    }
}
