package com.kafka_order_stream.kafka;

import com.kafka_order_stream.avro.Order;
import com.kafka_order_stream.config.DoubleArraySerde;
import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig;
import io.confluent.kafka.serializers.KafkaAvroDeserializerConfig;
import io.confluent.kafka.streams.serdes.avro.SpecificAvroSerde;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.kstream.*;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafkaStreams;
import org.springframework.kafka.annotation.KafkaStreamsDefaultConfiguration;
import org.springframework.kafka.config.KafkaStreamsConfiguration;
import org.springframework.kafka.support.serializer.JsonSerde;

import java.util.HashMap;
import java.util.Map;

@Slf4j
@Configuration
@EnableKafkaStreams
public class OrderStreamConfig {

    @Bean(name = KafkaStreamsDefaultConfiguration.DEFAULT_STREAMS_CONFIG_BEAN_NAME)
    public KafkaStreamsConfiguration kStreamsConfig() {
        Map<String, Object> props = new HashMap<>();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "orders-streams-app");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, "http://localhost:8081");
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, SpecificAvroSerde.class);
        props.put(KafkaAvroDeserializerConfig.SPECIFIC_AVRO_READER_CONFIG, true);
        return new KafkaStreamsConfiguration(props);
    }

    @Bean
    public KStream<String, Order> kStream(StreamsBuilder builder) {

        Map<String, String> serdeConfig = Map.of(
                AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, "http://localhost:8081",
                KafkaAvroDeserializerConfig.SPECIFIC_AVRO_READER_CONFIG, "true"
        );

        SpecificAvroSerde<Order> orderSerde = new SpecificAvroSerde<>();
        orderSerde.configure(serdeConfig, false);

        KStream<String, Order> stream = builder.stream("order-topic", Consumed.with(Serdes.String(), orderSerde));

        stream.filter((key, order) -> order.getPrice() >= 0)
                .groupBy(
                        (key, order) -> order.getProduct().toString(),
                        Grouped.with(Serdes.String(), orderSerde)
                )
                .aggregate(
                        () -> new double[]{0, 0},
                        (key, order, agg) -> new double[]{agg[0] + order.getPrice(), agg[1] + 1},
                        Materialized.with(Serdes.String(), new DoubleArraySerde())
                )
                .mapValues(agg -> agg[0] / agg[1])
                .toStream()
                .peek((product, avg) -> log.info("Aggregated Avg - {} = {}", product, avg))
                .to("order-aggregated", Produced.with(Serdes.String(), Serdes.Double()));

        return stream;
    }


}


