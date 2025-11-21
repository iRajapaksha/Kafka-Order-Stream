package com.kafka_order_stream.kafka;

import com.kafka_order_stream.avro.Order;
import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import io.confluent.kafka.serializers.KafkaAvroDeserializerConfig;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.serialization.DoubleDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.annotation.DltHandler;
import org.springframework.kafka.annotation.KafkaListener;

import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.retry.annotation.Backoff;
import org.springframework.stereotype.Component;
import org.springframework.stereotype.Service;
import org.springframework.util.backoff.FixedBackOff;

import java.util.HashMap;
import java.util.Map;

@Service
@Slf4j
public class OrderConsumer {
    @RetryableTopic(
            attempts = "3",
            backoff = @Backoff(delay = 2000),
            include = RuntimeException.class
    )
    @KafkaListener(
            topics = "order-topic",
            groupId = "order-group",
            containerFactory = "orderKafkaListenerContainerFactory")
    public void listen(Order order) throws Exception {
        if (order.getPrice() < 0) throw new RuntimeException("Invalid price");
        log.info("Consumed Order: {}", order);
    }

    @KafkaListener(
            topics = "order-aggregated",
            groupId = "agg-group",
            containerFactory = "aggregatedKafkaListenerContainerFactory")
    public void listenAggregated(ConsumerRecord<String, Double> record) {
        log.info("Aggregated - Product: {}, Average Price: {}", record.key(), record.value());
    }


@DltHandler
public void listenDLT(Order order) {
    log.info("DLT Received : Item {} price {}", order.getProduct().toString(), order.getPrice());
}

}

