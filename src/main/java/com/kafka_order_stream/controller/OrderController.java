package com.kafka_order_stream.controller;

import com.kafka_order_stream.avro.Order;
import com.kafka_order_stream.kafka.OrderProducer;
import lombok.RequiredArgsConstructor;
import java.util.Random;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.UUID;
import java.util.stream.IntStream;

@RestController
@RequiredArgsConstructor
@RequestMapping("/api/order")
public class OrderController {

    private final OrderProducer producer;
    private final Random random = new Random();

    @PostMapping
    public ResponseEntity<String> createOrder(@RequestBody Order order) {
        producer.sendOrder(order);
        return ResponseEntity.ok("Order sent to Kafka!");
    }

    @PostMapping("/generate-random")
    public ResponseEntity<String> generateRandomOrders() {

        IntStream.range(0, 50).forEach(i -> {
            Order order = Order.newBuilder()
                    .setOrderId(UUID.randomUUID().toString())
                    .setProduct("Item" + (random.nextInt(5) + 1))
                    .setPrice(random.nextFloat() * 200 - 100)
                    .build();

            producer.sendOrder(order);
        });

        return ResponseEntity.ok("50 random orders sent to Kafka!");
    }

}
