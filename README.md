# ms-rutaexpress-kafka-admin

Administrador REST de Kafka (puerto 8086): brokers, tópicos, configuraciones, particiones y consumer groups con offsets y lag. Spring Boot 3.3.5, Java 17.

| Método | Ruta | Cuerpo |
|---|---|---|
| GET | `/api/kafka/cluster` | |
| GET / POST | `/api/kafka/topics` | `{ "name", "partitions", "replicas", "configs" }` |
| GET / DELETE | `/api/kafka/topics/{topic}` | |
| PUT | `/api/kafka/topics/{topic}/configs` | `{ "retention.ms": "86400000" }` |
| PUT | `/api/kafka/topics/{topic}/partitions` | `{ "partitions": 6 }` |
| GET | `/api/kafka/groups` | |
| GET / DELETE | `/api/kafka/groups/{group}` | |
| POST | `/api/kafka/groups/{group}/reset` | `{ "topic", "to": "earliest" }` |

## Ejecutar

```
./mvnw test                  # incluye broker Kafka embebido
./mvnw spring-boot:run       # sin seguridad, Kafka en localhost:9092
```

Variables: `KAFKA_BOOTSTRAP`; con perfil `secure` (por defecto en Docker): `AZURE_TENANT_ID`, `AZURE_API_AUDIENCE`, rol `Admin`.
Clúster: `infra/kafka/compose.yml`.
