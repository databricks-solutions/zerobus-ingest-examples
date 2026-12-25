package com.databricks.zerobus.kafka;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CopyOnWriteArrayList;
import javax.security.auth.login.AppConfigurationEntry;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.security.auth.SaslExtensionsCallback;
import org.apache.kafka.common.security.oauthbearer.OAuthBearerToken;
import org.apache.kafka.common.security.oauthbearer.OAuthBearerTokenCallback;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class ZerobusOAuthLoginCallbackHandlerTest {

    private record Captured(String authorization, String contentType, Map<String, String> form) {}

    private HttpServer server;
    private final List<Captured> requests = new CopyOnWriteArrayList<>();
    private volatile int status = 200;
    private volatile String body = "{\"access_token\":\"tok\\u0041en\",\"expires_in\":3600,\"token_type\":\"Bearer\"}";

    @BeforeEach
    void startServer() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/oidc/v1/token", exchange -> {
            String raw = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
            Map<String, String> form = new LinkedHashMap<>();
            for (String pair : raw.split("&")) {
                String[] kv = pair.split("=", 2);
                form.put(kv[0], URLDecoder.decode(kv[1], StandardCharsets.UTF_8));
            }
            requests.add(new Captured(exchange.getRequestHeaders().getFirst("Authorization"),
                    exchange.getRequestHeaders().getFirst("Content-Type"), form));
            byte[] out = body.getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(status, out.length);
            exchange.getResponseBody().write(out);
            exchange.close();
        });
        server.start();
    }

    @AfterEach
    void stopServer() {
        server.stop(0);
    }

    private String url() {
        return "http://127.0.0.1:" + server.getAddress().getPort() + "/";
    }

    private Map<String, Object> options(String tables) {
        Map<String, Object> o = new LinkedHashMap<>();
        o.put("clientId", "my-client");
        o.put("clientSecret", "my-secret");
        o.put("workspaceUrl", url());
        o.put("workspaceId", "1234567890123456");
        o.put("tables", tables);
        return o;
    }

    private ZerobusOAuthLoginCallbackHandler handler(Map<String, Object> options) {
        ZerobusOAuthLoginCallbackHandler h = new ZerobusOAuthLoginCallbackHandler();
        h.configure(Map.of(), "OAUTHBEARER", List.of(new AppConfigurationEntry(
                "org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule",
                AppConfigurationEntry.LoginModuleControlFlag.REQUIRED, options)));
        return h;
    }

    @Test
    void sendsExpectedTokenRequest() throws Exception {
        var h = handler(options("main.default.logs, main.other.events"));
        var callback = new OAuthBearerTokenCallback();
        long before = System.currentTimeMillis();
        h.handle(new javax.security.auth.callback.Callback[] {callback});

        Captured r = requests.get(0);
        assertEquals("Basic " + Base64.getEncoder().encodeToString("my-client:my-secret".getBytes()),
                r.authorization());
        assertEquals("application/x-www-form-urlencoded", r.contentType());
        assertEquals("client_credentials", r.form().get("grant_type"));
        assertEquals("zerobus", r.form().get("scope"));
        assertEquals("api://databricks/workspaces/1234567890123456/zerobusDirectWriteApi",
                r.form().get("resource"));
        String expectedDetails = "["
                + "{\"type\": \"unity_catalog_privileges\", \"privileges\": [\"USE CATALOG\"], \"object_type\": \"CATALOG\", \"object_full_path\": \"main\"}, "
                + "{\"type\": \"unity_catalog_privileges\", \"privileges\": [\"USE SCHEMA\"], \"object_type\": \"SCHEMA\", \"object_full_path\": \"main.default\"}, "
                + "{\"type\": \"unity_catalog_privileges\", \"privileges\": [\"USE SCHEMA\"], \"object_type\": \"SCHEMA\", \"object_full_path\": \"main.other\"}, "
                + "{\"type\": \"unity_catalog_privileges\", \"privileges\": [\"SELECT\", \"MODIFY\"], \"object_type\": \"TABLE\", \"object_full_path\": \"main.default.logs\"}, "
                + "{\"type\": \"unity_catalog_privileges\", \"privileges\": [\"SELECT\", \"MODIFY\"], \"object_type\": \"TABLE\", \"object_full_path\": \"main.other.events\"}]";
        assertEquals(expectedDetails, r.form().get("authorization_details"));

        OAuthBearerToken token = callback.token();
        assertEquals("tokAen", token.value());
        long lifetime = token.lifetimeMs() - before;
        assertTrue(lifetime >= 3_599_000 && lifetime <= 3_602_000, "lifetime " + lifetime);
    }

    @Test
    void ignoresSaslExtensionsCallback() throws Exception {
        handler(options("main.default.logs")).handle(
                new javax.security.auth.callback.Callback[] {new SaslExtensionsCallback()});
        assertTrue(requests.isEmpty());
    }

    @Test
    void reportsHttpFailureWithoutLeakingSecret() {
        status = 401;
        body = "{\"error\":\"invalid_client\"}";
        var h = handler(options("main.default.logs"));
        IOException e = assertThrows(IOException.class,
                () -> h.handle(new javax.security.auth.callback.Callback[] {new OAuthBearerTokenCallback()}));
        assertTrue(e.getMessage().contains("HTTP 401"));
        assertTrue(e.getMessage().contains("invalid_client"));
        assertFalse(e.getMessage().contains("my-secret"));
    }

    @Test
    void rejectsMissingOrInvalidOptions() {
        for (String key : List.of("clientId", "workspaceUrl", "workspaceId", "tables")) {
            Map<String, Object> o = options("main.default.logs");
            o.remove(key);
            var e = assertThrows(IllegalArgumentException.class, () -> handler(o));
            assertTrue(e.getMessage().contains(key));
        }
        assertThrows(IllegalArgumentException.class, () -> handler(options("main.logs")));
        assertThrows(IllegalArgumentException.class, () -> handler(options("a.b.c,d.e")));
    }

    @Test
    void resolvesClientSecretFromOptionThenEnvironment() {
        Map<String, String> env = Map.of(ZerobusOAuthLoginCallbackHandler.CLIENT_SECRET_ENV, "env-secret");
        assertEquals("opt-secret",
                ZerobusOAuthLoginCallbackHandler.clientSecret(Map.of("clientSecret", "opt-secret"), env));
        assertEquals("env-secret", ZerobusOAuthLoginCallbackHandler.clientSecret(Map.of(), env));
        assertEquals("env-secret",
                ZerobusOAuthLoginCallbackHandler.clientSecret(Map.of("clientSecret", "  "), env));
        var e = assertThrows(IllegalArgumentException.class,
                () -> ZerobusOAuthLoginCallbackHandler.clientSecret(Map.of(), Map.of()));
        assertTrue(e.getMessage().contains("clientSecret"));
        assertTrue(e.getMessage().contains(ZerobusOAuthLoginCallbackHandler.CLIENT_SECRET_ENV));
    }

    @Test
    void escapesQuotesInTablePaths() {
        String json = ZerobusOAuthLoginCallbackHandler.authorizationDetails(List.of("c.s.\"t\""));
        assertTrue(json.contains("c.s.\\\"t\\\""));
    }

    /** Proves the class loads by name and the JAAS string is parsed by a real producer. */
    @Test
    void realProducerInvokesHandlerAtLogin() {
        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "127.0.0.1:1");
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
                "org.apache.kafka.common.serialization.ByteArraySerializer");
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
                "org.apache.kafka.common.serialization.ByteArraySerializer");
        p.put("security.protocol", "SASL_SSL");
        p.put("sasl.mechanism", "OAUTHBEARER");
        p.put("sasl.login.callback.handler.class", ZerobusOAuthLoginCallbackHandler.class.getName());
        p.put("sasl.jaas.config",
                "org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule required"
                        + " clientId=\"my-client\" clientSecret=\"my-secret\" workspaceUrl=\"" + url()
                        + "\" workspaceId=\"1234567890123456\" tables=\"main.default.logs\";");
        try (KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(p)) {
            assertEquals(1, requests.size());
            assertEquals("zerobus", requests.get(0).form().get("scope"));
        }
    }
}
