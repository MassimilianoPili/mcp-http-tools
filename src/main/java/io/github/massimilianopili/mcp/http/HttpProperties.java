package io.github.massimilianopili.mcp.http;

import org.springframework.boot.context.properties.ConfigurationProperties;
import java.util.List;

@ConfigurationProperties(prefix = "mcp.http")
public class HttpProperties {

    private boolean enabled = false;
    private int timeoutSeconds = 30;
    private int maxResponseSize = 5 * 1024 * 1024; // 5 MB
    private int maxRetries = 3;
    private List<String> allowedHosts = List.of(); // empty = allow all
    private List<String> blockedHosts = List.of("localhost", "127.0.0.1", "169.254.169.254");

    public boolean isEnabled() { return enabled; }
    public void setEnabled(boolean enabled) { this.enabled = enabled; }

    public int getTimeoutSeconds() { return timeoutSeconds; }
    public void setTimeoutSeconds(int timeoutSeconds) { this.timeoutSeconds = timeoutSeconds; }

    public int getMaxResponseSize() { return maxResponseSize; }
    public void setMaxResponseSize(int maxResponseSize) { this.maxResponseSize = maxResponseSize; }

    public int getMaxRetries() { return maxRetries; }
    public void setMaxRetries(int maxRetries) { this.maxRetries = maxRetries; }

    public List<String> getAllowedHosts() { return allowedHosts; }
    public void setAllowedHosts(List<String> allowedHosts) { this.allowedHosts = allowedHosts; }

    public List<String> getBlockedHosts() { return blockedHosts; }
    public void setBlockedHosts(List<String> blockedHosts) { this.blockedHosts = blockedHosts; }
}
