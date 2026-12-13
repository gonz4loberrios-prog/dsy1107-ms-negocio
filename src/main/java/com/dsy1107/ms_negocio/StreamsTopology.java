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
import org.apache.kafka.streams.state.WindowStore;
import org.apache.kafka.streams.state.Stores;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafkaStreams;

import tools.jackson.databind.json.JsonMapper;

@Configuration
@EnableKafkaStreams
public class StreamsTopology {

    @Bean
    public KStream<String, String> topologiaVentas(
            StreamsBuilder builder,
            VentaNegocio negocio,
            JsonMapper json,
            @Value("${app.topics.validadas}") String topicValidadas,
            @Value("${app.topics.procesadas}") String topicProcesadas,
            @Value("${app.topics.agregadas}") String topicAgregadas,
            @Value("${app.idempotencia.retencion-horas:168}") long retencionHoras,
            @Value("${app.ventana.tamano-segundos:60}") long tamanoSegundos,
            @Value("${app.ventana.gracia-segundos:120}") long graciaSegundos) {

        // Deduplicación: state store persistente (changelog replicado con RF=2),
        // con alcance de 7 días (retención configurable).
        builder.addStateStore(Stores.windowStoreBuilder(
                Stores.persistentWindowStore("dedup-eventos",
                        Duration.ofHours(retencionHoras), Duration.ofHours(1), false),
                Serdes.String(), Serdes.String()));

        KStream<String, String> validadas = builder.stream(
                topicValidadas, Consumed.with(Serdes.String(), Serdes.String()));

        KStream<String, String> unicas = validadas.processValues(
                () -> new DedupProcessor(json, "dedup-eventos"), "dedup-eventos");

        // Salida 1: una venta final por evento, con clave correlationId.
        unicas
                .map((k, v) -> {
                    VentaNegocio.Procesada p = negocio.procesar(v);
                    return KeyValue.pair(p.correlationId(), negocio.aJson(p));
                })
                .to(topicProcesadas, Produced.with(Serdes.String(), Serdes.String()));

        // Salida 2: total y cantidad por tienda en ventanas de eventTime.
        KTable<Windowed<String>, String> agregados = unicas
                .mapValues(v -> negocio.procesar(v).total().toPlainString())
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

        return unicas;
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
