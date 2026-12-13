package com.dsy1107.ms_negocio;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.KTable;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.kstream.Suppressed;
import org.apache.kafka.streams.kstream.TimeWindows;
import org.apache.kafka.streams.kstream.Windowed;
import org.apache.kafka.streams.state.StoreBuilder;
import org.apache.kafka.streams.state.Stores;
import org.apache.kafka.streams.state.WindowStore;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafkaStreams;

import io.micrometer.core.instrument.MeterRegistry;
import tools.jackson.databind.json.JsonMapper;

@Configuration
@EnableKafkaStreams
public class StreamsTopology {

    @Bean
    public KStream<String, String> topologiaVentas(
            StreamsBuilder builder,
            JsonMapper json,
            MeterRegistry metrics,
            @Value("${app.topics.validadas}") String topicValidadas,
            @Value("${app.topics.procesadas}") String topicProcesadas,
            @Value("${app.topics.agregadas}") String topicAgregadas,
            @Value("${app.negocio.descuento-umbral:50000}") BigDecimal umbral,
            @Value("${app.negocio.descuento-porcentaje:0.10}") BigDecimal porcentaje,
            @Value("${app.idempotencia.retencion-horas:168}") long retencionHoras,
            @Value("${app.ventana.tamano-segundos:60}") long tamanoSegundos,
            @Value("${app.ventana.gracia-segundos:120}") long graciaSegundos) {

        long retencionMs = Duration.ofHours(retencionHoras).toMillis();

        // Idempotencia: state store persistente con changelog (RF=2 por configuración de Streams).
        StoreBuilder<?> idempotencia = Stores.keyValueStoreBuilder(
                Stores.persistentKeyValueStore(VentaProcessor.STORE),
                Serdes.String(), Serdes.Long());
        builder.addStateStore(idempotencia);

        KStream<String, String> validadas = builder.stream(
                topicValidadas, Consumed.with(Serdes.String(), Serdes.String()));

        KStream<String, String> procesadas = validadas.processValues(
                () -> new VentaProcessor(json, metrics, umbral, porcentaje, retencionMs),
                VentaProcessor.STORE);

        // Salida 1: una venta final por evento, con clave correlationId.
        procesadas
                .map((k, v) -> KeyValue.pair(correlationId(json, v), v))
                .to(topicProcesadas, Produced.with(Serdes.String(), Serdes.String()));

        // Salida 2: total y cantidad por tienda en ventanas de eventTime.
        KTable<Windowed<String>, String> agregados = procesadas
                .mapValues(v -> total(json, v).toPlainString())
                .groupByKey(Grouped.with(Serdes.String(), Serdes.String()))
                .windowedBy(TimeWindows.ofSizeAndGrace(
                        Duration.ofSeconds(tamanoSegundos), Duration.ofSeconds(graciaSegundos)))
                .aggregate(
                        () -> "{\"cantidad\":0,\"total\":0}",
                        (k, totalVenta, acc) -> acumular(json, acc, totalVenta),
                        Materialized.<String, String, WindowStore<Bytes, byte[]>>as("agregados-por-tienda")
                                .withKeySerde(Serdes.String())
                                .withValueSerde(Serdes.String()))
                .suppress(Suppressed.untilWindowCloses(Suppressed.BufferConfig.unbounded()));

        agregados.toStream()
                .map((wk, v) -> KeyValue.pair(wk.key(), aJsonAgregado(json, wk, v)))
                .to(topicAgregadas, Produced.with(Serdes.String(), Serdes.String()));

        return procesadas;
    }

    private static String correlationId(JsonMapper json, String valor) {
        Map<?, ?> m = json.readValue(valor, Map.class);
        return String.valueOf(m.get("correlationId"));
    }

    private static BigDecimal total(JsonMapper json, String valor) {
        Map<?, ?> m = json.readValue(valor, Map.class);
        return new BigDecimal(String.valueOf(m.get("total")));
    }

    @SuppressWarnings("unchecked")
    private static String acumular(JsonMapper json, String acc, String totalVenta) {
        Map<String, Object> a = json.readValue(acc, Map.class);
        int cantidad = ((Number) a.get("cantidad")).intValue() + 1;
        BigDecimal total = new BigDecimal(String.valueOf(a.get("total")))
                .add(new BigDecimal(totalVenta))
                .setScale(2, RoundingMode.HALF_UP);

        Map<String, Object> out = new LinkedHashMap<>();
        out.put("cantidad", cantidad);
        out.put("total", total);
        return json.writeValueAsString(out);
    }

    @SuppressWarnings("unchecked")
    private static String aJsonAgregado(JsonMapper json, Windowed<String> wk, String valor) {
        Map<String, Object> agg = json.readValue(valor, Map.class);

        Map<String, Object> out = new LinkedHashMap<>();
        out.put("storeId", wk.key());
        out.put("windowStart", Instant.ofEpochMilli(wk.window().start()).toString());
        out.put("windowEnd", Instant.ofEpochMilli(wk.window().end()).toString());
        out.put("cantidad", agg.get("cantidad"));
        out.put("total", agg.get("total"));
        return json.writeValueAsString(out);
    }
}
