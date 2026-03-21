package io.github.massimilianopili.mcp.http;

import io.github.massimilianopili.ai.reactive.annotation.ReactiveTool;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.ai.tool.annotation.ToolParam;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Service;
import org.springframework.web.reactive.function.client.ExchangeStrategies;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;
import reactor.util.retry.Retry;

import java.net.URI;
import java.time.Duration;
import java.util.*;

@Service
@ConditionalOnProperty(name = "mcp.http.enabled", havingValue = "true")
public class HttpTools {

    private static final Logger log = LoggerFactory.getLogger(HttpTools.class);

    private final HttpProperties props;
    private final WebClient webClient;

    public HttpTools(HttpProperties props) {
        this.props = props;
        this.webClient = WebClient.builder()
                .exchangeStrategies(ExchangeStrategies.builder()
                        .codecs(c -> c.defaultCodecs().maxInMemorySize(props.getMaxResponseSize()))
                        .build())
                .build();
    }

    @ReactiveTool(name = "http_get",
          description = "Performs an HTTP GET request. Returns status code, headers, and response body.",
          timeoutMs = 120000)
    public Mono<Map<String, Object>> get(
            @ToolParam(description = "URL to request") String url,
            @ToolParam(description = "Custom headers as JSON object (e.g. {\"Accept\": \"application/json\"})", required = false) Map<String, String> headers,
            @ToolParam(description = "Auth type: bearer, basic, api_key (header name:value)", required = false) String auth,
            @ToolParam(description = "Timeout in seconds (default: from config)", required = false) Integer timeout,
            @ToolParam(description = "Number of retries on failure (default: 0)", required = false) Integer retries) {
        return executeRequest(HttpMethod.GET, url, headers, null, auth, timeout, retries);
    }

    @ReactiveTool(name = "http_post",
          description = "Performs an HTTP POST request with optional JSON body.",
          timeoutMs = 120000)
    public Mono<Map<String, Object>> post(
            @ToolParam(description = "URL to request") String url,
            @ToolParam(description = "Request body (JSON string or plain text)", required = false) String body,
            @ToolParam(description = "Custom headers as JSON object", required = false) Map<String, String> headers,
            @ToolParam(description = "Auth type: bearer, basic, api_key", required = false) String auth,
            @ToolParam(description = "Timeout in seconds", required = false) Integer timeout,
            @ToolParam(description = "Number of retries on failure", required = false) Integer retries) {
        return executeRequest(HttpMethod.POST, url, headers, body, auth, timeout, retries);
    }

    @ReactiveTool(name = "http_put",
          description = "Performs an HTTP PUT request with optional JSON body.",
          timeoutMs = 120000)
    public Mono<Map<String, Object>> put(
            @ToolParam(description = "URL to request") String url,
            @ToolParam(description = "Request body") String body,
            @ToolParam(description = "Custom headers", required = false) Map<String, String> headers,
            @ToolParam(description = "Auth type: bearer, basic, api_key", required = false) String auth,
            @ToolParam(description = "Timeout in seconds", required = false) Integer timeout) {
        return executeRequest(HttpMethod.PUT, url, headers, body, auth, timeout, null);
    }

    @ReactiveTool(name = "http_delete",
          description = "Performs an HTTP DELETE request.",
          timeoutMs = 120000)
    public Mono<Map<String, Object>> delete(
            @ToolParam(description = "URL to request") String url,
            @ToolParam(description = "Custom headers", required = false) Map<String, String> headers,
            @ToolParam(description = "Auth type: bearer, basic, api_key", required = false) String auth,
            @ToolParam(description = "Timeout in seconds", required = false) Integer timeout) {
        return executeRequest(HttpMethod.DELETE, url, headers, null, auth, timeout, null);
    }

    @ReactiveTool(name = "http_patch",
          description = "Performs an HTTP PATCH request with JSON body.",
          timeoutMs = 120000)
    public Mono<Map<String, Object>> patch(
            @ToolParam(description = "URL to request") String url,
            @ToolParam(description = "Request body") String body,
            @ToolParam(description = "Custom headers", required = false) Map<String, String> headers,
            @ToolParam(description = "Auth type: bearer, basic, api_key", required = false) String auth,
            @ToolParam(description = "Timeout in seconds", required = false) Integer timeout) {
        return executeRequest(HttpMethod.PATCH, url, headers, body, auth, timeout, null);
    }

    @ReactiveTool(name = "http_head",
          description = "Performs an HTTP HEAD request. Returns only status code and response headers (no body).")
    public Mono<Map<String, Object>> head(
            @ToolParam(description = "URL to request") String url,
            @ToolParam(description = "Custom headers", required = false) Map<String, String> headers,
            @ToolParam(description = "Auth type: bearer, basic, api_key", required = false) String auth) {
        return executeRequest(HttpMethod.HEAD, url, headers, null, auth, null, null);
    }

    private Mono<Map<String, Object>> executeRequest(HttpMethod method, String url,
                                                      Map<String, String> headers, String body,
                                                      String auth, Integer timeout, Integer retries) {
        return Mono.defer(() -> {
            // Validate host
            try {
                String host = URI.create(url).getHost();
                if (host == null) return Mono.just(errorMap("Invalid URL: " + url));
                if (!props.getBlockedHosts().isEmpty() && props.getBlockedHosts().contains(host)) {
                    return Mono.just(errorMap("Host is blocked: " + host));
                }
                if (!props.getAllowedHosts().isEmpty() && !props.getAllowedHosts().contains(host)) {
                    return Mono.just(errorMap("Host not in allowlist: " + host));
                }
            } catch (Exception e) {
                return Mono.just(errorMap("Invalid URL: " + e.getMessage()));
            }

            int timeoutSec = (timeout != null && timeout > 0) ? Math.min(timeout, 120) : props.getTimeoutSeconds();

            var spec = webClient.method(method).uri(url);

            // Apply auth
            if (auth != null && !auth.isBlank()) {
                applyAuth(spec, auth);
            }

            // Apply custom headers
            if (headers != null) {
                for (var entry : headers.entrySet()) {
                    spec = spec.header(entry.getKey(), entry.getValue());
                }
            }

            // Apply body
            Mono<Map<String, Object>> responseMono;
            if (body != null && !body.isBlank()) {
                responseMono = spec.contentType(MediaType.APPLICATION_JSON)
                        .bodyValue(body)
                        .exchangeToMono(response -> buildResult(method, url, response));
            } else {
                responseMono = spec.exchangeToMono(response -> buildResult(method, url, response));
            }

            responseMono = responseMono.timeout(Duration.ofSeconds(timeoutSec));

            // Apply retries
            int retryCount = (retries != null && retries > 0) ? Math.min(retries, props.getMaxRetries()) : 0;
            if (retryCount > 0) {
                responseMono = responseMono.retryWhen(Retry.backoff(retryCount, Duration.ofSeconds(1)).maxBackoff(Duration.ofSeconds(10)));
            }

            return responseMono;
        }).onErrorResume(e -> {
            Map<String, Object> err = new LinkedHashMap<>();
            err.put("error", method + " " + url + " failed: " + e.getMessage());
            return Mono.just(err);
        });
    }

    @SuppressWarnings("unchecked")
    private Mono<Map<String, Object>> buildResult(HttpMethod method, String url,
                                                   org.springframework.web.reactive.function.client.ClientResponse response) {
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("method", method.name());
        result.put("url", url);
        result.put("status", response.statusCode().value());

        // Collect relevant headers
        Map<String, String> respHeaders = new LinkedHashMap<>();
        HttpHeaders h = response.headers().asHttpHeaders();
        for (String key : List.of("Content-Type", "Content-Length", "Location", "ETag",
                "Cache-Control", "Last-Modified", "X-Request-Id", "X-RateLimit-Remaining")) {
            String val = h.getFirst(key);
            if (val != null) respHeaders.put(key, val);
        }
        result.put("headers", respHeaders);

        if (method == HttpMethod.HEAD) {
            return Mono.just(result);
        }

        return response.bodyToMono(String.class)
                .defaultIfEmpty("")
                .map(responseBody -> {
                    if (responseBody.length() > props.getMaxResponseSize()) {
                        result.put("body", responseBody.substring(0, props.getMaxResponseSize()));
                        result.put("truncated", true);
                    } else {
                        result.put("body", responseBody);
                    }
                    result.put("bodyLength", responseBody.length());
                    return result;
                });
    }

    private void applyAuth(WebClient.RequestBodySpec spec, String auth) {
        if (auth.toLowerCase().startsWith("bearer ")) {
            spec.header("Authorization", "Bearer " + auth.substring(7).trim());
        } else if (auth.toLowerCase().startsWith("basic ")) {
            spec.header("Authorization", "Basic " + auth.substring(6).trim());
        } else if (auth.contains(":")) {
            String[] parts = auth.split(":", 2);
            spec.header(parts[0].trim(), parts[1].trim());
        } else {
            spec.header("Authorization", "Bearer " + auth);
        }
    }

    private Map<String, Object> errorMap(String message) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("error", message);
        return m;
    }
}
