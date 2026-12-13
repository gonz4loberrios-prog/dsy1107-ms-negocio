package com.dsy1107.ms_negocio;

import static org.junit.jupiter.api.Assertions.*;

import java.math.BigDecimal;

import org.junit.jupiter.api.Test;

import tools.jackson.databind.json.JsonMapper;

class VentaNegocioTest {

    private final VentaNegocio negocio = new VentaNegocio(
            JsonMapper.builder().build(), new BigDecimal("50000"), new BigDecimal("0.10"));

    private static String evento(String eventId, String correlationId, String storeId, String items) {
        return """
            {"schemaVersion":1,"eventId":"%s","correlationId":"%s",
             "eventTime":"2026-12-13T18:00:00Z","storeId":"%s","customerId":"demo-user",
             "items":[%s]}"""
                .formatted(eventId, correlationId, storeId, items);
    }

    private static String item(String sku, int cantidad, String precio) {
        return """
            {"sku":"%s","quantity":%d,"unitPrice":%s}""".formatted(sku, cantidad, precio);
    }

    @Test
    void sinDescuentoBajoElUmbral() {
        var p = negocio.procesar(evento("e1", "c1", "tienda-01", item("SKU-100", 2, "10000")));
        assertEquals(0, new BigDecimal("20000.00").compareTo(p.subtotal()));
        assertEquals(0, BigDecimal.ZERO.compareTo(p.descuento()));
        assertEquals(0, new BigDecimal("20000.00").compareTo(p.total()));
    }

    @Test
    void aplicaDescuentoJustoEnElUmbral() {
        var p = negocio.procesar(evento("e2", "c2", "tienda-01", item("SKU-200", 1, "50000")));
        assertEquals(0, new BigDecimal("5000.00").compareTo(p.descuento()));
        assertEquals(0, new BigDecimal("45000.00").compareTo(p.total()));
    }

    @Test
    void sumaVariosItemsAntesDelDescuento() {
        String items = item("SKU-100", 2, "30000") + "," + item("SKU-200", 1, "10000");
        var p = negocio.procesar(evento("e3", "c3", "tienda-02", items));
        assertEquals(0, new BigDecimal("70000.00").compareTo(p.subtotal()));
        assertEquals(0, new BigDecimal("7000.00").compareTo(p.descuento()));
        assertEquals(0, new BigDecimal("63000.00").compareTo(p.total()));
    }

    @Test
    void respetaDecimalesDelPrecio() {
        var p = negocio.procesar(evento("e4", "c4", "tienda-03", item("SKU-300", 3, "4990.50")));
        assertEquals(0, new BigDecimal("14971.50").compareTo(p.total()));
        assertEquals("c4", p.correlationId());
        assertEquals("tienda-03", p.storeId());
    }

    @Test
    void elJsonProcesadLlevaEstadoYTotal() {
        var p = negocio.procesar(evento("e5", "c5", "tienda-04", item("SKU-100", 1, "60000")));
        String json = negocio.aJson(p);
        assertTrue(json.contains("\"status\":\"PROCESSED\""));
        assertTrue(json.contains("\"correlationId\":\"c5\""));
        assertTrue(json.contains("\"total\":54000.00"));
    }
}
