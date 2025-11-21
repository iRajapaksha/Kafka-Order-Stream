package com.kafka_order_stream.config;

import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serializer;
import org.apache.kafka.common.serialization.Serdes;

import java.nio.ByteBuffer;
import java.util.Map;

public class DoubleArraySerde implements Serde<double[]> {

    @Override
    public void configure(Map<String, ?> configs, boolean isKey) { }

    @Override
    public void close() { }

    @Override
    public Serializer<double[]> serializer() {
        return (topic, data) -> {
            ByteBuffer buffer = ByteBuffer.allocate(8 * data.length);
            for (double d : data) buffer.putDouble(d);
            return buffer.array();
        };
    }

    @Override
    public Deserializer<double[]> deserializer() {
        return (topic, bytes) -> {
            double[] arr = new double[bytes.length / 8];
            ByteBuffer buffer = ByteBuffer.wrap(bytes);
            for (int i = 0; i < arr.length; i++) arr[i] = buffer.getDouble();
            return arr;
        };
    }
}
