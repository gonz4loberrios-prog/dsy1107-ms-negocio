package com.dsy1107.ms_negocio;

import static org.junit.jupiter.api.Assertions.*;

import java.math.BigDecimal;
import java.nio.file.Files;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;

import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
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

class NegocioTopologyTest {

    private final JsonMapper json = JsonMapper.builder().build();
    private SimpleMeterRegistry metricas;
    private TopologyTestDriver driver;
    private TestInputTopic<String, String> entrada;
    private TestOutputTopic<String, String> procesadas;
    private TestOutputTopic<String, String> agregadas;

    @BeforeEach
    void preparar() throws Exception {
        metricas = new SimpleMeterRegistry();
        StreamsBuilder builder = new StreamsBuilder();
        new NegocioTopology().topologia(builder, json, metricas,
                "ventas-validadas", "ventas-procesadas", "ventas-agregadas",
                new BigDecimal("50000"), new BigDecimal("0.10"), 168, 60, 120);

        Properties p = new Properties();
        p.put(StreamsConfig.APPLICATION_ID_CONFIG, "test-negocio");
        p.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:9092");
        p.put(StreamsConfig.STATE_DIR_CONFIG, Files.createTempDirectory("ttd-").toString());

        driver = new TopologyTestDriver(builder.build(), p);
        entrada = driver.createInputTopic("ventas-validadas", new StringSerializer(), new StringSerializer());
        procesadas = driver.createOutputTopic("ventas-procesadas", new StringDeserializer(), new StringDeserializer());
        agregadas = driver.createOutputTopic("ventas-agregadas", new StringDeserializer(), new StringDeserializer());
    }

    @AfterEach
    void cerrar() {
        driver.close();
    }

    private void enviar(String eventId, String eventTime, int cantidad, String precio) {
        String correlationId = UUID.nameUUIDFromBytes(eventId.getBytes()).toString();
        String evento = """
            {"schemaVersion":1,"eventId":"%s","correlationId":"%s","eventTime":"%s",
             "storeId":"tienda-01","customerId":"u1",
             "items":[{"sku":"SKU-100","quantity":%d,"unitPrice":%s}]}"""
            .formatted(eventId, correlationId, eventTime, cantidad, precio);
        entrada.pipeInput("tienda-01", evento);
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> mapa(String jsonTexto) {
        return json.readValue(jsonTexto, Map.class);
    }

    private static void assertMonto(String esperado, Object real) {
        assertEquals(0, new BigDecimal(esperado).compareTo(new BigDecimal(String.valueOf(real))),
                "esperado " + esperado + " pero fue " + real);
    }

    @Test
    void aplicaDescuentoSobreElUmbral() {
        enviar("e1", "2026-12-01T12:00:10Z", 3, "19990.0");     // subtotal 59970
        List<String> salida = procesadas.readValuesToList();
        assertEquals(1, salida.size());
        Map<String, Object> v = mapa(salida.get(0));
        assertMonto("59970", v.get("subtotal"));
        assertMonto("5997", v.get("descuento"));
        assertMonto("53973", v.get("total"));
        assertEquals("PROCESSED", v.get("status"));
    }

    @Test
    void sinDescuentoBajoElUmbral() {
        enviar("e1", "2026-12-01T12:00:10Z", 2, "4990.0");
        Map<String, Object> v = mapa(procesadas.readValuesToList().get(0));
        assertMonto("9980", v.get("total"));
        assertMonto("0", v.get("descuento"));
    }

    @Test
    void duplicadoPorEventIdNoGeneraSegundaVentaNiCuentaDoble() {
        enviar("e1", "2026-12-01T12:00:10Z", 2, "4990.0");
        enviar("e1", "2026-12-01T12:00:10Z", 2, "4990.0");      // mismo eventId
        assertEquals(1, procesadas.readValuesToList().size());
        assertEquals(1.0, metricas.counter("ventas.duplicadas").count());
        assertEquals(1.0, metricas.counter("ventas.procesadas").count());
    }

    @Test
    void ventanaConGraciaAceptaTardioDentroYDescartaFueraDeGracia() {
        enviar("a", "2026-12-01T12:00:10Z", 2, "4990.0");       // A  -> 9980
        enviar("b", "2026-12-01T12:00:40Z", 1, "39990.0");      // B  -> 39990
        enviar("a", "2026-12-01T12:00:10Z", 2, "4990.0");       // duplicado de A
        enviar("c", "2026-12-01T12:02:00Z", 1, "4990.0");       // C  avanza el tiempo (ventana 12:00 sigue abierta)
        enviar("d", "2026-12-01T12:00:20Z", 1, "4990.0");       // D  tardío DENTRO de la gracia -> cuenta
        assertEquals(0, agregadas.readValuesToList().size(), "la ventana aún no cierra");

        enviar("e", "2026-12-01T12:03:30Z", 1, "4990.0");       // E  cierra la ventana 12:00
        enviar("f", "2026-12-01T12:00:30Z", 1, "4990.0");       // F  tardío FUERA de la gracia -> no cuenta

        List<String> ventas = procesadas.readValuesToList();
        assertEquals(6, ventas.size(), "A,B,C,D,E,F procesadas; el duplicado no");

        List<String> agregados = agregadas.readValuesToList();
        assertEquals(1, agregados.size(), "un único agregado para la ventana cerrada");
        Map<String, Object> g = mapa(agregados.get(0));
        assertEquals("tienda-01", g.get("storeId"));
        assertEquals("2026-12-01T12:00:00Z", g.get("windowStart"));
        assertEquals(3, ((Number) g.get("count")).intValue(), "A, B y D; F quedó fuera");
        assertMonto("54960", g.get("totalAmount"));
    }
}
