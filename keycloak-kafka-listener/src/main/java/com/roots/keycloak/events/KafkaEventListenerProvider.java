package com.roots.keycloak.events;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.keycloak.events.admin.AdminEvent;
import org.keycloak.events.Event;
import org.keycloak.events.EventListenerProvider;
import org.keycloak.events.EventListenerTransaction;
import org.keycloak.events.EventType;
import org.keycloak.models.KeycloakSession;

import java.util.EnumSet;
import java.util.Set;
import java.util.UUID;

public class KafkaEventListenerProvider implements EventListenerProvider {
    private static final Set<EventType> ALLOWED_EVENTS = EnumSet.of(
            EventType.LOGIN,
            EventType.LOGOUT,
            EventType.REGISTER,
            EventType.LOGIN_ERROR
    );

    private final KafkaProducer<String, String> producer;
    private final String topic;
    private final ObjectMapper mapper = new ObjectMapper();
    private final EventListenerTransaction transaction;

    public KafkaEventListenerProvider(
            KeycloakSession session,
            KafkaProducer<String, String> producer,
            String topic
    ) {
        this.producer = producer;
        this.topic = topic;

        this.transaction = new EventListenerTransaction(
                this::handleAdminEvent,
                this::handleUserEvent
        );

        session.getTransactionManager().enlistAfterCompletion(this.transaction);
    }

    @Override
    public void onEvent(Event event) {
        if (event == null || event.getType() == null) {
            return;
        }

        if (!ALLOWED_EVENTS.contains(event.getType())) {
            return;
        }

        transaction.addEvent(event);
    }

    @Override
    public void onEvent(AdminEvent event, boolean includeRepresentation) {
        // For this POC, we ignore admin events.
    }

    private void handleAdminEvent(AdminEvent event, boolean includeRepresentation) {
        // For this POC, we ignore admin events.
    }

    private void handleUserEvent(Event event) {
        try {
            String eventId = buildEventId(event);
            String message = buildKafkaConnectJson(event, eventId);

            producer.send(
                    new ProducerRecord<>(topic, eventId, message),
                    (metadata, exception) -> {
                        if (exception != null) {
                            System.err.println("### Failed to publish Keycloak event to Kafka: " + exception.getMessage());
                            exception.printStackTrace();
                        } else {
                            System.out.println("### Published Keycloak event to Kafka: "
                                    + event.getType().name()
                                    + ", event_id=" + eventId
                                    + ", topic=" + topic);
                        }
                    }
            );

        } catch (Exception exception) {
            System.err.println("### Failed to build/publish Keycloak event: " + exception.getMessage());
            exception.printStackTrace();
        }
    }

    private String buildEventId(Event event) {
        if (event.getId() != null && !event.getId().isBlank()) {
            return event.getId();
        }

        return String.join(
                "-",
                safe(event.getRealmId()),
                event.getType().name(),
                safe(event.getUserId()),
                String.valueOf(event.getTime()),
                UUID.randomUUID().toString()
        );
    }

    private String buildKafkaConnectJson(Event event, String eventId) throws Exception {
        ObjectNode root = mapper.createObjectNode();

        ObjectNode schema = mapper.createObjectNode();
        schema.put("type", "struct");
        schema.put("optional", false);
        schema.put("name", "keycloak_auth_event");

        ArrayNode fields = mapper.createArrayNode();
        addField(fields, "event_id", "string", false);
        addField(fields, "event_type", "string", false);
        addField(fields, "realm_id", "string", true);
        addField(fields, "client_id", "string", true);
        addField(fields, "user_id", "string", true);
        addField(fields, "session_id", "string", true);
        addField(fields, "ip_address", "string", true);
        addField(fields, "error", "string", true);
        addField(fields, "details_json", "string", true);
        addField(fields, "event_time_ms", "int64", true);
        addField(fields, "source_service", "string", false);

        schema.set("fields", fields);

        ObjectNode payload = mapper.createObjectNode();
        payload.put("event_id", eventId);
        payload.put("event_type", event.getType().name());
        putNullable(payload, "realm_id", event.getRealmId());
        putNullable(payload, "client_id", event.getClientId());
        putNullable(payload, "user_id", event.getUserId());
        putNullable(payload, "session_id", event.getSessionId());
        putNullable(payload, "ip_address", event.getIpAddress());
        putNullable(payload, "error", event.getError());

        if (event.getDetails() == null) {
            payload.putNull("details_json");
        } else {
            payload.put("details_json", mapper.writeValueAsString(event.getDetails()));
        }

        payload.put("event_time_ms", event.getTime());
        payload.put("source_service", "keycloak");

        root.set("schema", schema);
        root.set("payload", payload);

        return mapper.writeValueAsString(root);
    }

    private void addField(ArrayNode fields, String fieldName, String type, boolean optional) {
        ObjectNode field = mapper.createObjectNode();
        field.put("type", type);
        field.put("optional", optional);
        field.put("field", fieldName);
        fields.add(field);
    }

    private void putNullable(ObjectNode node, String fieldName, String value) {
        if (value == null || value.isBlank()) {
            node.putNull(fieldName);
        } else {
            node.put(fieldName, value);
        }
    }

    private String safe(String value) {
        return value == null ? "null" : value;
    }

    @Override
    public void close() {
        // Producer is owned by the factory.
    }
}
