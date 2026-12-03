## 12. Verificar el funcionamiento

Comprobar en las ventanas que los Gateways generan y entregan mediciones al servidor, que los peers aparecen disponibles en modo RESILIENT y que PostgreSQL recibe los eventos.

Desde la conexión **Smart Agriculture**, ejecutar:

```sql
SELECT *
FROM processed_events
WHERE run_id = 'demo-001' AND mode = 'RESILIENT'
ORDER BY processed_at DESC
LIMIT 20;
```

```sql
SELECT a.*, e.event_id, e.sensor_id
FROM event_alerts a
JOIN processed_events e USING (processing_id)
WHERE e.run_id = 'demo-001' AND e.mode = 'RESILIENT'
ORDER BY a.created_at DESC
LIMIT 20;
```

Los datos deben aparecer a medida que se procesen eventos y se generen alertas.

## 13. Detener la aplicación

Para cerrar los procesos, presionar `Ctrl + C` en cada terminal. Es recomendable detener primero los Gateways y después el servidor.

[Volver al README general](README.md)