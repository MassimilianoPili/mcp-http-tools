package io.github.massimilianopili.mcp.http;

import io.github.massimilianopili.ai.reactive.annotation.ReactiveTool;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.ai.tool.annotation.ToolParam;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Service;
import org.springframework.web.reactive.function.client.ExchangeStrategies;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.*;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

@Service
@ConditionalOnProperty(name = "mcp.http.enabled", havingValue = "true")
public class SoapTools {

    private static final Logger log = LoggerFactory.getLogger(SoapTools.class);
    private static final String SOAP11_NS = "http://schemas.xmlsoap.org/soap/envelope/";
    private static final String SOAP12_NS = "http://www.w3.org/2003/05/soap-envelope";

    private final HttpProperties props;
    private final WebClient webClient;

    public SoapTools(HttpProperties props) {
        this.props = props;
        this.webClient = WebClient.builder()
                .exchangeStrategies(ExchangeStrategies.builder()
                        .codecs(c -> c.defaultCodecs().maxInMemorySize(props.getMaxResponseSize()))
                        .build())
                .build();
    }

    @ReactiveTool(name = "http_soap",
          description = "Sends a SOAP request. Wraps the body XML in a SOAP Envelope automatically. Supports SOAP 1.1 and 1.2.",
          timeoutMs = 120000)
    public Mono<Map<String, Object>> soapRequest(
            @ToolParam(description = "SOAP endpoint URL") String url,
            @ToolParam(description = "SOAP Action header value (required for SOAP 1.1)") String soapAction,
            @ToolParam(description = "XML body content (will be wrapped in <soap:Body>)") String body,
            @ToolParam(description = "SOAP version: 1.1 or 1.2 (default: 1.1)", required = false) String soapVersion,
            @ToolParam(description = "Custom XML namespaces as 'prefix=uri' comma-separated (e.g. 'ns1=http://example.com/ws')", required = false) String namespaces,
            @ToolParam(description = "Timeout in seconds", required = false) Integer timeout) {

        boolean is12 = "1.2".equals(soapVersion);
        String ns = is12 ? SOAP12_NS : SOAP11_NS;
        String contentType = is12 ? "application/soap+xml; charset=utf-8; action=\"" + soapAction + "\""
                                  : "text/xml; charset=utf-8";

        StringBuilder envelope = new StringBuilder();
        envelope.append("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n");
        envelope.append("<soap:Envelope xmlns:soap=\"").append(ns).append("\"");

        if (namespaces != null && !namespaces.isBlank()) {
            for (String nsDef : namespaces.split(",")) {
                String[] parts = nsDef.trim().split("=", 2);
                if (parts.length == 2) {
                    envelope.append(" xmlns:").append(parts[0].trim()).append("=\"").append(parts[1].trim()).append("\"");
                }
            }
        }

        envelope.append(">\n<soap:Body>\n");
        envelope.append(body);
        envelope.append("\n</soap:Body>\n</soap:Envelope>");

        String soapEnvelope = envelope.toString();
        int timeoutSec = (timeout != null && timeout > 0) ? Math.min(timeout, 120) : props.getTimeoutSeconds();

        var spec = webClient.post().uri(url)
                .header("Content-Type", contentType);

        if (!is12 && soapAction != null) {
            spec = spec.header("SOAPAction", "\"" + soapAction + "\"");
        }

        return spec.bodyValue(soapEnvelope)
                .exchangeToMono(response -> response.bodyToMono(String.class)
                        .defaultIfEmpty("")
                        .map(responseBody -> {
                            Map<String, Object> result = new LinkedHashMap<>();
                            result.put("status", response.statusCode().value());
                            result.put("soapVersion", is12 ? "1.2" : "1.1");
                            result.put("response", responseBody);
                            result.put("hasFault", responseBody.contains(":Fault") || responseBody.contains("<Fault"));
                            result.put("requestEnvelope", soapEnvelope);
                            return result;
                        }))
                .timeout(Duration.ofSeconds(timeoutSec))
                .onErrorResume(e -> Mono.just(Map.of("error", "SOAP request failed: " + e.getMessage())));
    }

    @ReactiveTool(name = "http_soap_wsdl",
          description = "Fetches and analyzes a WSDL document, returning available operations, ports, and bindings.",
          timeoutMs = 60000)
    public Mono<Map<String, Object>> analyzeWsdl(
            @ToolParam(description = "WSDL URL (usually ending with ?wsdl)") String wsdlUrl) {
        return webClient.get().uri(wsdlUrl)
                .retrieve()
                .bodyToMono(String.class)
                .map(wsdl -> {
                    Map<String, Object> result = new LinkedHashMap<>();
                    result.put("url", wsdlUrl);

                    // Extract target namespace
                    Matcher tns = Pattern.compile("targetNamespace=\"([^\"]+)\"").matcher(wsdl);
                    if (tns.find()) result.put("targetNamespace", tns.group(1));

                    // Extract service name
                    Matcher svc = Pattern.compile("<(?:\\w+:)?service\\s+name=\"([^\"]+)\"").matcher(wsdl);
                    if (svc.find()) result.put("serviceName", svc.group(1));

                    // Extract operations
                    List<String> operations = new ArrayList<>();
                    Matcher op = Pattern.compile("<(?:\\w+:)?operation\\s+name=\"([^\"]+)\"").matcher(wsdl);
                    while (op.find()) {
                        String name = op.group(1);
                        if (!operations.contains(name)) operations.add(name);
                    }
                    result.put("operations", operations);
                    result.put("operationCount", operations.size());

                    // Extract port types
                    List<String> portTypes = new ArrayList<>();
                    Matcher pt = Pattern.compile("<(?:\\w+:)?portType\\s+name=\"([^\"]+)\"").matcher(wsdl);
                    while (pt.find()) portTypes.add(pt.group(1));
                    result.put("portTypes", portTypes);

                    // Extract bindings
                    List<String> bindings = new ArrayList<>();
                    Matcher b = Pattern.compile("<(?:\\w+:)?binding\\s+name=\"([^\"]+)\"").matcher(wsdl);
                    while (b.find()) bindings.add(b.group(1));
                    result.put("bindings", bindings);

                    // Detect SOAP version
                    result.put("soapVersion", wsdl.contains("soap12:") ? "1.2" : "1.1");

                    result.put("wsdlSize", wsdl.length());
                    return result;
                })
                .onErrorResume(e -> Mono.just(Map.of("error", "WSDL analysis failed: " + e.getMessage())));
    }
}
