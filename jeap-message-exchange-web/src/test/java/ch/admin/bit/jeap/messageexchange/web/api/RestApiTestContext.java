package ch.admin.bit.jeap.messageexchange.web.api;

import ch.admin.bit.jeap.security.test.resource.configuration.ServletJeapAuthorizationConfig;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.ApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.ComponentScan;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.security.config.annotation.web.configuration.EnableWebSecurity;

@Profile("controller-test") // prevent other tests using class path scanning picking up this configuration
@Configuration
@ComponentScan
@EnableWebSecurity
@EnableConfigurationProperties({MessageExchangeApiProperties.class})
public class RestApiTestContext extends ServletJeapAuthorizationConfig {

    // You have to provide the system name and the application context to the test support base class.
    RestApiTestContext(ApplicationContext applicationContext) {
        super("junit", applicationContext);
    }

    // the controllers' DownloadMonitor needs a MeterRegistry, which the @WebMvcTest slice does not provide
    @Bean
    MeterRegistry meterRegistry() {
        return new SimpleMeterRegistry();
    }
}
