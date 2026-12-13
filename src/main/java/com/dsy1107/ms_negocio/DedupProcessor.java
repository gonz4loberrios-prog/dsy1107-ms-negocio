package com.dsy1107.ms_negocio;

import java.time.Instant;
import java.util.Map;

import org.apache.kafka.streams.processor.api.FixedKeyProcessor;
import org.apache.kafka.streams.processor.api.FixedKeyProcessorContext;
import org.apache.kafka.streams.processor.api.FixedKeyRecord;
import org.apache.kafka.streams.state.WindowStore;

import tools.jackson.databind.json.JsonMapper;

/**
 * Deduplicación por eventId en un state store persistente con changelog.
 * El store es una ventana de 7 días (retención configurable), así un duplicado
 * más viejo que ese alcance ya no se detecta y pasaría.
 */
public class DedupProcessor implements FixedKeyProcessor<String, String, String> {

    private final JsonMapper json;
    private final String storeName;

    private FixedKeyProcessorContext<String, String> context;
    private WindowStore<String, String> store;

    public DedupProcessor(JsonMapper json, String storeName) {
        this.json = json;
        this.storeName = storeName;
    }

    @Override
    public void init(FixedKeyProcessorContext<String, String> context) {
        this.context = context;
        this.store = context.getStateStore(storeName);
    }

    @Override
    @SuppressWarnings("unchecked")
    public void process(FixedKeyRecord<String, String> record) {
        String valor = record.value();
        if (valor == null) {
            return;
        }

        Map<String, Object> m;
        try {
            m = json.readValue(valor, Map.class);
        } catch (Exception e) {
            return; // defensivo: el evento ya pasó por validación
        }
        if (m == null) {
            return;
        }

        String eventId = texto(m.get("eventId"));
        if (eventId == null) {
            // Sin eventId no se puede deduplicar; se deja pasar.
            context.forward(record);
            return;
        }

        long ts = timestampDeEvento(m, record.timestamp());

        boolean duplicado = store.fetch(eventId, ts) != null;
        if (duplicado) {
            return; // se descarta el duplicado
        }

        store.put(eventId, eventId, ts);
        context.forward(record);
    }

    private static long timestampDeEvento(Map<String, Object> m, long fallback) {
        Object eventTime = m.get("eventTime");
        if (eventTime != null) {
            try {
                return Instant.parse(eventTime.toString()).toEpochMilli();
            } catch (Exception ignorado) {
                // se usa el timestamp del registro
            }
        }
        return fallback;
    }

    private static String texto(Object o) {
        if (o instanceof String s && !s.isBlank()) {
            return s.trim();
        }
        return null;
    }
}
