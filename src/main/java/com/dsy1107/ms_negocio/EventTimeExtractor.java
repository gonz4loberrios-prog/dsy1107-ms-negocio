package com.dsy1107.ms_negocio;

import java.time.Instant;
import java.util.Map;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.streams.processor.TimestampExtractor;

import tools.jackson.databind.json.JsonMapper;

/**
 * Usa el eventTime del propio evento como tiempo de la ventana.
 * Si no se puede extraer, cae al timestamp del registro (o al tiempo de partición).
 */
public class EventTimeExtractor implements TimestampExtractor {

    private static final JsonMapper JSON = JsonMapper.builder().build();

    @Override
    public long extract(ConsumerRecord<Object, Object> record, long partitionTime) {
        Object valor = record.value();
        if (valor instanceof String texto) {
            try {
                Map<?, ?> m = JSON.readValue(texto, Map.class);
                Object eventTime = m.get("eventTime");
                if (eventTime != null) {
                    return Instant.parse(eventTime.toString()).toEpochMilli();
                }
            } catch (Exception ignorado) {
                // Si no se puede extraer, se usa el timestamp del registro.
            }
        }
        return record.timestamp() >= 0 ? record.timestamp() : partitionTime;
    }
}
