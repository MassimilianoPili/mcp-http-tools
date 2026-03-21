package io.github.massimilianopili.mcp.http;

import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Import;

@AutoConfiguration
@ConditionalOnProperty(name = "mcp.http.enabled", havingValue = "true")
@EnableConfigurationProperties(HttpProperties.class)
@Import({HttpTools.class, SoapTools.class})
public class HttpToolsAutoConfiguration {
}
