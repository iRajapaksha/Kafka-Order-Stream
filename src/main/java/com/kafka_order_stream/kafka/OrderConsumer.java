package com.kafka_order_stream.kafka;

import com.kafka_order_stream.avro.Order;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.DltHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.retry.annotation.Backoff;
import org.springframework.stereotype.Service;

@Service
@Slf4j
public class OrderConsumer {
    private static final Logger FAILED_ORDER_LOGGER =
            LoggerFactory.getLogger("FAILED_ORDER_LOGGER");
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
        log.info("Aggregated product stream result received. Product: {}, Average Price: {}", record.key(), record.value());
    }

    @DltHandler
    public void listenDLT(Order order, @Header(KafkaHeaders.ORIGINAL_TOPIC) String topic,
                          @Header(KafkaHeaders.EXCEPTION_MESSAGE) String errorMessage) {
        log.error("Message moved to DLQ from topic {} | Reason: {} | Order: {}",
                topic, errorMessage, order);
        FAILED_ORDER_LOGGER.info("DLQ Order Received | Product: {} | Price: {} | OrderId: {}",
                order.getProduct(), order.getPrice(), order.getOrderId());
    }


}

