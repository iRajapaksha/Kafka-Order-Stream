package com.kafka_order_stream.controller;

import com.kafka_order_stream.avro.Order;
import com.kafka_order_stream.kafka.OrderProducer;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.state.QueryableStoreTypes;
import org.apache.kafka.streams.state.ReadOnlyKeyValueStore;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
@RequiredArgsConstructor
@RequestMapping("/api/order")
public class OrderController {

    private final OrderProducer producer;

    @PostMapping
    public ResponseEntity<String> createOrder(@RequestBody Order order) {
        producer.sendOrder(order);
        return ResponseEntity.ok("Order sent to Kafka!");
    }

//    private final KafkaStreams kafkaStreams;
//
//    @GetMapping("/averages/{product}")
//    public Double getAverage(@PathVariable String product) {
//        ReadOnlyKeyValueStore<String, Double> store =
//                kafkaStreams.store("product-avg-store", QueryableStoreTypes.keyValueStore());
//        return store.get(product);
//    }
}
