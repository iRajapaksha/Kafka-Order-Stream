package com.kafka_order_stream;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.kafka.annotation.EnableKafkaStreams;

@SpringBootApplication

public class KafkaOrderStreamApplication {

	public static void main(String[] args) {
		SpringApplication.run(KafkaOrderStreamApplication.class, args);
	}

}
