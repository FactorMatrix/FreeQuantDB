package org.freequantdb.interfaces.http;

import jakarta.servlet.DispatcherType;
import jakarta.servlet.Filter;
import org.springframework.boot.web.embedded.tomcat.TomcatServletWebServerFactory;
import org.springframework.boot.web.server.WebServer;
import org.springframework.security.web.DefaultSecurityFilterChain;
import org.springframework.security.web.FilterChainProxy;
import org.springframework.security.web.util.matcher.AnyRequestMatcher;
import org.springframework.web.context.support.AnnotationConfigWebApplicationContext;
import org.springframework.web.servlet.DispatcherServlet;
import org.springframework.web.servlet.config.annotation.EnableWebMvc;

import java.io.IOException;
import java.net.InetAddress;
import java.util.EnumSet;

/** Only the resident owner creates a servlet context. SDK, CLI and MCP stay non-web. */
final class WorkbenchServer {
    @EnableWebMvc
    static class Mvc {}

    static WebServer start(int port, boolean container, GatewayHttp controller, Filter access) throws IOException {
        var factory = new TomcatServletWebServerFactory(port);
        factory.setAddress(InetAddress.getByName(container ? "0.0.0.0" : "127.0.0.1"));
        factory.addConnectorCustomizers(connector -> {
            connector.setProperty("maxThreads", "64");
            connector.setProperty("connectionTimeout", "15000");
            connector.setProperty("maxConnections", "256");
        });
        var context = new AnnotationConfigWebApplicationContext();
        context.register(Mvc.class);
        context.addBeanFactoryPostProcessor(factoryBean -> factoryBean.registerSingleton("gatewayHttp", controller));
        var security = new FilterChainProxy(new DefaultSecurityFilterChain(AnyRequestMatcher.INSTANCE, access));
        var server = factory.getWebServer(servlet -> {
            var filter = servlet.addFilter("gatewaySecurity", security);
            filter.setAsyncSupported(true);
            filter.addMappingForUrlPatterns(EnumSet.of(DispatcherType.REQUEST), false, "/*");
            var dispatcher = servlet.addServlet("workbench", new DispatcherServlet(context));
            dispatcher.setAsyncSupported(true);
            dispatcher.setLoadOnStartup(1);
            dispatcher.addMapping("/");
        });
        try {
            server.start();
            return server;
        } catch (RuntimeException error) {
            server.stop();
            server.destroy();
            throw error;
        }
    }
}
