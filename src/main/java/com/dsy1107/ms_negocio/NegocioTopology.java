package com.dsy1107.ms_negocio;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.kstream.Suppressed;
import org.apache.kafka.streams.kstream.TimeWindows;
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
public class NegocioTopology {

    @Bean
    public KStream<String, String> topologia(
            StreamsBuilder builder, JsonMapper json, MeterRegistry metrics,
            @Value("${app.topics.validadas}") String topicValidadas,
            @Value("${app.topics.procesadas}") String topicProcesadas,
            @Value("${app.topics.agregadas}") String topicAgregadas,
            @Value("${app.negocio.descuento-umbral}") BigDecimal umbral,
            @Value("${app.negocio.descuento-porcentaje}") BigDecimal porcentaje,
            @Value("${app.idempotencia.retencion-horas}") long retencionHoras,
            @Value("${app.ventana.tamano-segundos}") long tamanoSeg,
            @Value("${app.ventana.gracia-segundos}") long graciaSeg) {

        // Store persistente de idempotencia (con changelog => estado recuperable)
        builder.addStateStore(Stores.keyValueStoreBuilder(
                Stores.persistentKeyValueStore(VentaProcessor.STORE), Serdes.String(), Serdes.Long()));

        KStream<String, String> validadas = builder.stream(topicValidadas,
                Consumed.with(Serdes.String(), Serdes.String())
                        .withTimestampExtractor(new EventTimeExtractor()));

        long retencionMs = Duration.ofHours(retencionHoras).toMillis();
        KStream<String, String> procesadas = validadas.processValues(
                () -> new VentaProcessor(json, metrics, umbral, porcentaje, retencionMs),
                VentaProcessor.STORE);

        // Salida 1: venta final, clave = correlationId
        procesadas
                .selectKey((k, v) -> campo(json, v, "correlationId"))
                .to(topicProcesadas, Produced.with(Serdes.String(), Serdes.String()));

        // Salida 2: agregado por tienda y ventana de eventTime (un resultado por ventana cerrada)
        procesadas
                .groupByKey(Grouped.with(Serdes.String(), Serdes.String()))
                .windowedBy(TimeWindows.ofSizeAndGrace(
                        Duration.ofSeconds(tamanoSeg), Duration.ofSeconds(graciaSeg)))
                .aggregate(
                        () -> "0;0",
                        (tienda, venta, acc) -> sumar(json, venta, acc),
                        Materialized.<String, String, WindowStore<Bytes, byte[]>>as("agregados-store")
                                .withKeySerde(Serdes.String())
                                .withValueSerde(Serdes.String()))
                .suppress(Suppressed.untilWindowCloses(Suppressed.BufferConfig.unbounded()))
                .toStream()
                .map((wk, acc) -> {
                    String[] p = acc.split(";");
                    Map<String, Object> out = new LinkedHashMap<>();
                    out.put("schemaVersion", 1);
                    out.put("storeId", wk.key());
                    out.put("windowStart", wk.window().startTime().toString());
                    out.put("windowEnd", wk.window().endTime().toString());
                    out.put("count", Long.parseLong(p[0]));
                    out.put("totalAmount", new BigDecimal(p[1]).setScale(2, RoundingMode.HALF_UP));
                    return KeyValue.pair(wk.key(), json.writeValueAsString(out));
                })
                .to(topicAgregadas, Produced.with(Serdes.String(), Serdes.String()));

        return procesadas;
    }

    @SuppressWarnings("unchecked")
    private static String campo(JsonMapper json, String v, String nombre) {
        Map<String, Object> m = json.readValue(v, Map.class);
        return String.valueOf(m.get(nombre));
    }

    // Acumulador "cantidad;total" como texto, para no depender de un serde propio
    @SuppressWarnings("unchecked")
    private static String sumar(JsonMapper json, String venta, String acc) {
        Map<String, Object> m = json.readValue(venta, Map.class);
        BigDecimal total = new BigDecimal(String.valueOf(m.get("total")));
        String[] p = acc.split(";");
        long cantidad = Long.parseLong(p[0]) + 1;
        return cantidad + ";" + new BigDecimal(p[1]).add(total).toPlainString();
    }
}
