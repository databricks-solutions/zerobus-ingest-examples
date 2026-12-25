package com.databricks.zerobus.kafka;

import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringSerializer;

/** Sends a few JSON records to a Zerobus table through the Kafka-compatible endpoint. */
public class ProducerExample {

    public static void main(String[] args) throws Exception {
        String table = env("ZEROBUS_TABLE");
        env("ZEROBUS_CLIENT_SECRET"); // read by the handler, so it stays out of sasl.jaas.config

        Properties props = new Properties();
        props.put("bootstrap.servers", env("ZEROBUS_ENDPOINT"));
        props.put("key.serializer", StringSerializer.class.getName());
        props.put("value.serializer", StringSerializer.class.getName());
        props.put("security.protocol", "SASL_SSL");
        props.put("sasl.mechanism", "OAUTHBEARER");
        props.put("sasl.login.callback.handler.class",
                ZerobusOAuthLoginCallbackHandler.class.getName());
        props.put("sasl.jaas.config",
                "org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule required"
                        + " clientId=\"" + env("ZEROBUS_CLIENT_ID") + "\""
                        + " workspaceUrl=\"" + env("ZEROBUS_WORKSPACE_URL") + "\""
                        + " workspaceId=\"" + env("ZEROBUS_WORKSPACE_ID") + "\""
                        + " tables=\"" + table + "\";");
        // Zerobus requirements: no idempotent producer, no compression, durable acks.
        props.put("enable.idempotence", "false");
        props.put("compression.type", "none");
        props.put("acks", "all");
        props.put("max.block.ms", System.getenv().getOrDefault("MAX_BLOCK_MS", "60000"));

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            List<Future<RecordMetadata>> futures = new ArrayList<>();
            for (int i = 0; i < 5; i++) {
                String json = String.format(
                        "{\"device_name\": \"sensor-%d\", \"temp\": %d, \"humidity\": %d}",
                        i, 20 + i, 50 + i);
                futures.add(producer.send(new ProducerRecord<>(table, json)));
            }
            producer.flush();
            for (Future<RecordMetadata> f : futures) {
                f.get(30, TimeUnit.SECONDS);
            }
            System.out.println("All " + futures.size() + " records acknowledged");
        }
    }

    private static String env(String name) {
        String value = System.getenv(name);
        if (value == null || value.isBlank()) {
            throw new IllegalStateException("Set environment variable " + name);
        }
        return value;
    }
}
