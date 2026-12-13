package com.dsy1107.ms_negocio;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import tools.jackson.databind.json.JsonMapper;

/**
 * Lógica de negocio pura (sin Kafka): calcula subtotal, descuento y total de una venta.
 * Es fácil de testear de forma unitaria.
 */
@Component
public class VentaNegocio {

    public record Procesada(String eventId, String correlationId, String storeId, String customerId,
                            String eventTime, BigDecimal subtotal, BigDecimal descuento, BigDecimal total,
                            List<Map<String, Object>> items) {
    }

    private final JsonMapper json;
    private final BigDecimal umbral;
    private final BigDecimal porcentaje;

    public VentaNegocio(JsonMapper json,
                        @Value("${app.negocio.descuento-umbral:50000}") BigDecimal umbral,
                        @Value("${app.negocio.descuento-porcentaje:0.10}") BigDecimal porcentaje) {
        this.json = json;
        this.umbral = umbral;
        this.porcentaje = porcentaje;
    }

    @SuppressWarnings("unchecked")
    public Procesada procesar(String valor) {
        Map<String, Object> m = json.readValue(valor, Map.class);
        List<Map<String, Object>> items = (List<Map<String, Object>>) m.get("items");

        BigDecimal subtotal = BigDecimal.ZERO;
        for (Map<String, Object> item : items) {
            int cantidad = ((Number) item.get("quantity")).intValue();
            BigDecimal precio = new BigDecimal(String.valueOf(item.get("unitPrice")));
            subtotal = subtotal.add(precio.multiply(BigDecimal.valueOf(cantidad)));
        }
        subtotal = subtotal.setScale(2, RoundingMode.HALF_UP);

        // Regla de ejemplo: 10 % de descuento si el subtotal es >= 50.000.
        BigDecimal descuento = subtotal.compareTo(umbral) >= 0
                ? subtotal.multiply(porcentaje).setScale(2, RoundingMode.HALF_UP)
                : BigDecimal.ZERO.setScale(2, RoundingMode.HALF_UP);
        BigDecimal total = subtotal.subtract(descuento).setScale(2, RoundingMode.HALF_UP);

        return new Procesada(
                (String) m.get("eventId"),
                (String) m.get("correlationId"),
                (String) m.get("storeId"),
                (String) m.get("customerId"),
                (String) m.get("eventTime"),
                subtotal, descuento, total, items);
    }

    public String aJson(Procesada p) {
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("schemaVersion", 1);
        out.put("eventId", p.eventId());
        out.put("correlationId", p.correlationId());
        out.put("storeId", p.storeId());
        out.put("customerId", p.customerId());
        out.put("eventTime", p.eventTime());
        out.put("subtotal", p.subtotal());
        out.put("descuento", p.descuento());
        out.put("total", p.total());
        out.put("items", p.items());
        out.put("status", "PROCESSED");
        out.put("processedAt", Instant.now().toString());
        return json.writeValueAsString(out);
    }
}
