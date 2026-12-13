package com.dsy1107.ms_negocio;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.util.Map;
import java.util.Properties;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.TopologyTestDriver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import tools.jackson.databind.json.JsonMapper;

class VentaTopologyTest {

    private static final String VALIDADAS = "ventas-validadas";
    private static final String PROCESADAS = "ventas-procesadas";
    private static final String AGREGADAS = "ventas-agregadas";

    private final JsonMapper json = JsonMapper.builder().build();
    private final SimpleMeterRegistry metrics = new SimpleMeterRegistry();

    private TopologyTestDriver driver;
    private TestInputTopic<String, String> entrada;
    private TestOutputTopic<String, String> procesadas;
    private TestOutputTopic<String, String> agregadas;

    @BeforeEach
    void setUp() {
        StreamsBuilder builder = new StreamsBuilder();
        new NegocioTopology().topologia(builder, json, metrics,
                VALIDADAS, PROCESADAS, AGREGADAS,
                new BigDecimal("50000"), new BigDecimal("0.10"),
                168, 5, 5);

        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "ms-negocio-test");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:9092");
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);

        driver = new TopologyTestDriver(builder.build(), props);
        entrada = driver.createInputTopic(VALIDADAS,
                Serdes.String().serializer(), Serdes.String().serializer());
        procesadas = driver.createOutputTopic(PROCESADAS, Serdes.String().deserializer(), Serdes.String().deserializer());
        agregadas = driver.createOutputTopic(AGREGADAS, Serdes.String().deserializer(), Serdes.String().deserializer());
    }

    @AfterEach
    void tearDown() {
        driver.close();
    }

    @Test
    void procesaCalculaTotalYPublicaConClaveCorrelationId() {
        entrada.pipeInput("tienda-01", evento("e1", "c1", "2026-12-13T18:00:00Z", 1, "60000"));

        KeyValue<String, String> salida = procesadas.readKeyValue();
        assertEquals("c1", salida.key);

        Map<?, ?> p = json.readValue(salida.value, Map.class);
        assertImporte("60000.00", p.get("subtotal"));
        assertImporte("6000.00", p.get("descuento"));
        assertImporte("54000.00", p.get("total"));
        assertEquals("PROCESSED", p.get("status"));
        assertFalse(p.containsKey("items"), "la salida procesada no arrastra los ítems");

        assertTrue(procesadas.isEmpty());
    }

    @Test
    void descartaDuplicadosPorEventId() {
        String e1 = evento("e1", "c1", "2026-12-13T18:00:00Z", 1, "60000");
        entrada.pipeInput("tienda-01", e1);
        entrada.pipeInput("tienda-01", e1);

        assertEquals("c1", procesadas.readKeyValue().key);
        assertTrue(procesadas.isEmpty(), "el duplicado no debe volver a salir");
        assertEquals(1.0, metrics.counter("ventas.duplicadas").count());
        assertEquals(1.0, metrics.counter("ventas.procesadas").count());
    }

    @Test
    void agregaPorTiendaCuandoCierraLaVentana() {
        entrada.pipeInput("tienda-01", evento("e1", "c1", "2026-12-13T18:00:00Z", 1, "60000"));
        procesadas.readKeyValue();
        assertTrue(agregadas.isEmpty(), "la ventana sigue abierta");

        // Un evento posterior avanza el stream time y cierra la ventana anterior.
        entrada.pipeInput("tienda-01", evento("e2", "c2", "2026-12-13T18:01:00Z", 1, "1000"));
        assertEquals("c2", procesadas.readKeyValue().key);

        KeyValue<String, String> agg = agregadas.readKeyValue();
        assertEquals("tienda-01", agg.key);
        Map<?, ?> a = json.readValue(agg.value, Map.class);
        assertEquals(1, ((Number) a.get("schemaVersion")).intValue());
        assertEquals("2026-12-13T18:00:00Z", a.get("windowStart"));
        assertEquals("2026-12-13T18:00:05Z", a.get("windowEnd"));
        assertEquals(1, ((Number) a.get("count")).intValue());
        assertImporte("54000.00", a.get("totalAmount"));
        assertTrue(agg.value.contains("\"totalAmount\":54000.00"), "el total debe conservar 2 decimales");
        assertTrue(agregadas.isEmpty());
    }

    @Test
    void tardioFueraDeGraciaSeProcesaPeroNoAlteraElAgregado() {
        entrada.pipeInput("tienda-01", evento("e1", "c1", "2026-12-13T18:00:00Z", 1, "60000"));
        procesadas.readKeyValue();
        entrada.pipeInput("tienda-01", evento("e2", "c2", "2026-12-13T18:01:00Z", 1, "1000"));
        procesadas.readKeyValue();
        agregadas.readKeyValue();

        // Evento muy anterior al stream time actual: la ventana ya expiró.
        entrada.pipeInput("tienda-01", evento("e3", "c3", "2026-12-13T17:00:00Z", 1, "90000"));

        assertEquals("c3", procesadas.readKeyValue().key, "la venta tardía igual se procesa");
        assertTrue(agregadas.isEmpty(), "el agregado de una ventana expirada no se reemite");
    }

    private String evento(String eventId, String correlationId, String eventTime,
                          int cantidad, String precio) {
        return """
                {"schemaVersion":1,"eventId":"%s","correlationId":"%s","eventTime":"%s",
                 "storeId":"tienda-01","customerId":"demo-user",
                 "items":[{"sku":"SKU-100","quantity":%d,"unitPrice":%s}]}"""
                .formatted(eventId, correlationId, eventTime, cantidad, precio);
    }

    private static void assertImporte(String esperado, Object obtenido) {
        assertEquals(0, new BigDecimal(esperado).compareTo(new BigDecimal(String.valueOf(obtenido))));
    }
}
