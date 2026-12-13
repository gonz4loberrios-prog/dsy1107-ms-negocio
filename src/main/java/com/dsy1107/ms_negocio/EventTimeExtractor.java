package com.dsy1107.ms_negocio;

import java.time.Instant;
import java.util.Map;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.streams.processor.TimestampExtractor;

import tools.jackson.databind.json.JsonMapper;

/**
 * Usa el eventTime del propio evento como tiempo de la ventana,
 * en lugar de la hora de llegada a Kafka.
 */
public class EventTimeExtractor implements TimestampExtractor {

    private static final JsonMapper JSON = JsonMapper.builder().build();

    @Override
    public long extract(ConsumerRecord<Object, Object> record, long partitionTime) {
        try {
            Map<?, ?> m = JSON.readValue((String) record.value(), Map.class);
            return Instant.parse(String.valueOf(m.get("eventTime"))).toEpochMilli();
        } catch (Exception e) {
            return record.timestamp();
        }
    }
}
