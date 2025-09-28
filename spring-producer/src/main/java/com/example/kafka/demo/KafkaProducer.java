package com.example.kafka.demo;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.CommandLineRunner;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.util.Random;
import java.util.stream.IntStream;

@Component
public class KafkaProducer implements CommandLineRunner {

    private static final Logger LOGGER = LoggerFactory.getLogger(KafkaProducer.class);
    private static final int ORDER_RANGE = 10;
    private static final int MESSAGE_COUNT = 100;
    private static final int DELAY = 1000;

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Override
    public void run(String... args) {
        var producerId = getProducerId(args);
        IntStream
                .range(0, MESSAGE_COUNT)
                .forEach(i -> {
                    var orderId = (new Random()).nextInt(ORDER_RANGE);
                    var key = String.format("OrderId_%d", orderId);
                    var value = String.format("This is order #%d, from Producer #%d, message #%d", orderId, producerId, i);
                    LOGGER.info("Sending Message: key={}; value={}", key, value);
                    kafkaTemplate.send(KafkaConfig.TOPIC, key, value);
                    delay();
                });
    }

    private static int getProducerId(String[] args) {
        try {
            return Integer.parseInt(args[0]);
        } catch (Exception e) {
            return  1;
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
