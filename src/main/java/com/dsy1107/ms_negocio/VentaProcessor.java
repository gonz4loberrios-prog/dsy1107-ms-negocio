package com.dsy1107.ms_negocio;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.apache.kafka.streams.processor.PunctuationType;
import org.apache.kafka.streams.processor.api.FixedKeyProcessor;
import org.apache.kafka.streams.processor.api.FixedKeyProcessorContext;
import org.apache.kafka.streams.processor.api.FixedKeyRecord;
import org.apache.kafka.streams.state.KeyValueIterator;
import org.apache.kafka.streams.state.KeyValueStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import tools.jackson.databind.json.JsonMapper;

/**
 * Deduplica por eventId y calcula subtotal, descuento y total de cada venta.
 * La idempotencia vive en un state store persistente con changelog.
 */
public class VentaProcessor implements FixedKeyProcessor<String, String, String> {

    public static final String STORE = "idempotencia-store";
    private static final Logger log = LoggerFactory.getLogger(VentaProcessor.class);

    private final JsonMapper json;
    private final MeterRegistry metrics;
    private final BigDecimal umbral;
    private final BigDecimal porcentaje;
    private final long retencionMs;

    private FixedKeyProcessorContext<String, String> context;
    private KeyValueStore<String, Long> store;

    public VentaProcessor(JsonMapper json, MeterRegistry metrics,
                          BigDecimal umbral, BigDecimal porcentaje, long retencionMs) {
        this.json = json;
        this.metrics = metrics;
        this.umbral = umbral;
        this.porcentaje = porcentaje;
        this.retencionMs = retencionMs;
    }

    @Override
    public void init(FixedKeyProcessorContext<String, String> context) {
        this.context = context;
        this.store = context.getStateStore(STORE);
        // Limpieza periódica del store de idempotencia (acota su crecimiento)
        context.schedule(Duration.ofMinutes(10), PunctuationType.WALL_CLOCK_TIME, this::purgar);
    }

    @Override
    @SuppressWarnings("unchecked")
    public void process(FixedKeyRecord<String, String> record) {
        Map<String, Object> m;
        try {
            m = json.readValue(record.value(), Map.class);
        } catch (Exception e) {
            log.error("Evento ilegible en ventas-validadas; se descarta", e);
            return;
        }

        String eventId = String.valueOf(m.get("eventId"));
        if (store.get(eventId) != null) {
            metrics.counter("ventas.duplicadas").increment();
            log.info("DUPLICADO eventId={} (ignorado)", eventId);
            return;
        }
        store.put(eventId, System.currentTimeMillis());

        BigDecimal subtotal = BigDecimal.ZERO;
        for (Object o : (List<Object>) m.get("items")) {
            Map<String, Object> it = (Map<String, Object>) o;
            BigDecimal precio = new BigDecimal(String.valueOf(it.get("unitPrice")));
            BigDecimal cantidad = new BigDecimal(String.valueOf(it.get("quantity")));
            subtotal = subtotal.add(precio.multiply(cantidad));
        }
        subtotal = subtotal.setScale(2, RoundingMode.HALF_UP);
        BigDecimal descuento = subtotal.compareTo(umbral) >= 0
                ? subtotal.multiply(porcentaje).setScale(2, RoundingMode.HALF_UP)
                : BigDecimal.ZERO.setScale(2);
        BigDecimal total = subtotal.subtract(descuento);

        Map<String, Object> out = new LinkedHashMap<>();
        out.put("schemaVersion", 1);
        out.put("eventId", eventId);
        out.put("correlationId", m.get("correlationId"));
        out.put("eventTime", m.get("eventTime"));
        out.put("storeId", m.get("storeId"));
        out.put("customerId", m.get("customerId"));
        out.put("subtotal", subtotal);
        out.put("descuento", descuento);
        out.put("total", total);
        out.put("status", "PROCESSED");
        out.put("processedAt", Instant.now().toString());

        try {
            Duration latencia = Duration.between(Instant.parse(String.valueOf(m.get("eventTime"))), Instant.now());
            if (!latencia.isNegative()) {
                Timer.builder("ventas.latencia.e2e")
                        .description("Desde eventTime hasta que la venta queda procesada")
                        .publishPercentileHistogram()
                        .register(metrics)
                        .record(latencia);
            }
        } catch (Exception ignorada) {
            // un eventTime ilegible ya lo habría rechazado el validador
        }
        metrics.counter("ventas.procesadas").increment();
        context.forward(record.withValue(json.writeValueAsString(out)));
    }

    private void purgar(long ahora) {
        long limite = ahora - retencionMs;
        try (KeyValueIterator<String, Long> it = store.all()) {
            while (it.hasNext()) {
                var e = it.next();
                if (e.value < limite) {
                    store.delete(e.key);
                }
            }
        }
    }
}
