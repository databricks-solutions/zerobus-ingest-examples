package com.databricks.zerobus.kafka;

import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.security.auth.callback.Callback;
import javax.security.auth.callback.UnsupportedCallbackException;
import javax.security.auth.login.AppConfigurationEntry;
import org.apache.kafka.common.security.auth.AuthenticateCallbackHandler;
import org.apache.kafka.common.security.auth.SaslExtensionsCallback;
import org.apache.kafka.common.security.oauthbearer.OAuthBearerToken;
import org.apache.kafka.common.security.oauthbearer.OAuthBearerTokenCallback;

/**
 * SASL/OAUTHBEARER login callback handler that fetches a table-scoped Zerobus token from the
 * workspace OIDC endpoint. Kafka's stock handler cannot send the {@code resource} and
 * {@code authorization_details} form fields that Zerobus requires.
 *
 * <p>JAAS options: {@code clientId}, {@code clientSecret}, {@code workspaceUrl},
 * {@code workspaceId}, {@code tables} (comma-separated {@code catalog.schema.table}). When
 * {@code clientSecret} is omitted, the {@value #CLIENT_SECRET_ENV} environment variable is used.
 * Depends only on the JDK and kafka-clients.
 */
public class ZerobusOAuthLoginCallbackHandler implements AuthenticateCallbackHandler {

    static final String CLIENT_SECRET_ENV = "ZEROBUS_CLIENT_SECRET";

    private static final Pattern ACCESS_TOKEN =
            Pattern.compile("\"access_token\"\\s*:\\s*\"((?:[^\"\\\\]|\\\\.)*)\"");
    private static final Pattern EXPIRES_IN = Pattern.compile("\"expires_in\"\\s*:\\s*(\\d+)");
    private static final Duration HTTP_TIMEOUT = Duration.ofSeconds(30);

    private final HttpClient http = HttpClient.newBuilder().connectTimeout(HTTP_TIMEOUT).build();

    private String clientId;
    private String clientSecret;
    private String tokenUrl;
    private String workspaceId;
    private List<String> tables;

    @Override
    public void configure(Map<String, ?> configs, String saslMechanism,
                          List<AppConfigurationEntry> jaasConfigEntries) {
        if (!"OAUTHBEARER".equals(saslMechanism)) {
            throw new IllegalArgumentException("Unsupported SASL mechanism: " + saslMechanism);
        }
        if (jaasConfigEntries == null || jaasConfigEntries.isEmpty()) {
            throw new IllegalArgumentException("sasl.jaas.config is required");
        }
        Map<String, ?> options = jaasConfigEntries.get(0).getOptions();
        clientId = required(options, "clientId");
        clientSecret = clientSecret(options, System.getenv());
        workspaceId = required(options, "workspaceId");
        String workspaceUrl = required(options, "workspaceUrl");
        tokenUrl = workspaceUrl.replaceAll("/+$", "") + "/oidc/v1/token";
        tables = new ArrayList<>();
        for (String t : required(options, "tables").split(",")) {
            String table = t.trim();
            if (table.split("\\.", -1).length != 3 || table.contains(" ") || table.startsWith(".")
                    || table.endsWith(".") || table.contains("..")) {
                throw new IllegalArgumentException(
                        "Invalid table '" + table + "', expected catalog.schema.table");
            }
            tables.add(table);
        }
    }

    private static String required(Map<String, ?> options, String key) {
        Object value = options.get(key);
        if (value == null || value.toString().isBlank()) {
            throw new IllegalArgumentException("Missing required JAAS option '" + key + "'");
        }
        return value.toString().trim();
    }

    // Some tools print client configs in error messages (Log4j's Kafka appender does), so the
    // secret can come from the environment instead of sasl.jaas.config.
    static String clientSecret(Map<String, ?> options, Map<String, String> env) {
        Object value = options.get("clientSecret");
        if (value == null || value.toString().isBlank()) {
            value = env.get(CLIENT_SECRET_ENV);
        }
        if (value == null || value.toString().isBlank()) {
            throw new IllegalArgumentException("Missing JAAS option 'clientSecret' and environment"
                    + " variable " + CLIENT_SECRET_ENV);
        }
        return value.toString().trim();
    }

    @Override
    public void handle(Callback[] callbacks) throws IOException, UnsupportedCallbackException {
        for (Callback callback : callbacks) {
            if (callback instanceof OAuthBearerTokenCallback tokenCallback) {
                tokenCallback.token(fetchToken());
            } else if (!(callback instanceof SaslExtensionsCallback)) {
                throw new UnsupportedCallbackException(callback);
            }
        }
    }

    private OAuthBearerToken fetchToken() throws IOException {
        String form = String.join("&",
                "grant_type=client_credentials",
                "scope=zerobus",
                "resource=" + enc("api://databricks/workspaces/" + workspaceId
                        + "/zerobusDirectWriteApi"),
                "authorization_details=" + enc(authorizationDetails(tables)));
        String basic = Base64.getEncoder().encodeToString(
                (clientId + ":" + clientSecret).getBytes(StandardCharsets.UTF_8));
        HttpRequest request = HttpRequest.newBuilder(URI.create(tokenUrl))
                .timeout(HTTP_TIMEOUT)
                .header("Authorization", "Basic " + basic)
                .header("Content-Type", "application/x-www-form-urlencoded")
                .POST(HttpRequest.BodyPublishers.ofString(form))
                .build();

        HttpResponse<String> response;
        try {
            response = http.send(request, HttpResponse.BodyHandlers.ofString());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted while requesting Zerobus token", e);
        }
        if (response.statusCode() != 200) {
            throw new IOException("Zerobus token request to " + tokenUrl + " failed: HTTP "
                    + response.statusCode() + " " + response.body());
        }
        Matcher token = ACCESS_TOKEN.matcher(response.body());
        Matcher expires = EXPIRES_IN.matcher(response.body());
        if (!token.find() || !expires.find()) {
            throw new IOException("Zerobus token response is missing access_token or expires_in");
        }
        long now = System.currentTimeMillis();
        return new ZerobusToken(unescape(token.group(1)),
                now + Long.parseLong(expires.group(1)) * 1000, clientId, now);
    }

    static String authorizationDetails(List<String> tables) {
        List<String> entries = new ArrayList<>();
        Set<String> catalogs = new LinkedHashSet<>();
        Set<String> schemas = new LinkedHashSet<>();
        for (String table : tables) {
            String[] parts = table.split("\\.");
            catalogs.add(parts[0]);
            schemas.add(parts[0] + "." + parts[1]);
        }
        for (String catalog : catalogs) {
            entries.add(entry("\"USE CATALOG\"", "CATALOG", catalog));
        }
        for (String schema : schemas) {
            entries.add(entry("\"USE SCHEMA\"", "SCHEMA", schema));
        }
        for (String table : tables) {
            entries.add(entry("\"SELECT\", \"MODIFY\"", "TABLE", table));
        }
        return "[" + String.join(", ", entries) + "]";
    }

    private static String entry(String privileges, String objectType, String path) {
        return "{\"type\": \"unity_catalog_privileges\", \"privileges\": [" + privileges
                + "], \"object_type\": \"" + objectType + "\", \"object_full_path\": \""
                + jsonEscape(path) + "\"}";
    }

    private static String jsonEscape(String s) {
        StringBuilder sb = new StringBuilder();
        for (char c : s.toCharArray()) {
            switch (c) {
                case '"' -> sb.append("\\\"");
                case '\\' -> sb.append("\\\\");
                default -> {
                    if (c < 0x20) {
                        sb.append(String.format("\\u%04x", (int) c));
                    } else {
                        sb.append(c);
                    }
                }
            }
        }
        return sb.toString();
    }

    private static String unescape(String s) {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (c != '\\') {
                sb.append(c);
                continue;
            }
            char n = s.charAt(++i);
            switch (n) {
                case 'n' -> sb.append('\n');
                case 't' -> sb.append('\t');
                case 'r' -> sb.append('\r');
                case 'b' -> sb.append('\b');
                case 'f' -> sb.append('\f');
                case 'u' -> {
                    sb.append((char) Integer.parseInt(s.substring(i + 1, i + 5), 16));
                    i += 4;
                }
                default -> sb.append(n);
            }
        }
        return sb.toString();
    }

    private static String enc(String s) {
        return URLEncoder.encode(s, StandardCharsets.UTF_8);
    }

    @Override
    public void close() {
    }

    private record ZerobusToken(String value, long lifetimeMs, String principalName,
                                Long startTimeMs) implements OAuthBearerToken {
        @Override
        public Set<String> scope() {
            return Set.of();
        }

        @Override
        public String toString() {
            return "ZerobusToken[principal=" + principalName + "]";
        }
    }
}
