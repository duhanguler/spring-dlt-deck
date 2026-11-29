package io.github.duhanguler.dltdeck.schemaregistry.autoconfigure;

import io.github.duhanguler.dltdeck.core.spi.SchemaRegistryInspector;
import io.github.duhanguler.dltdeck.schemaregistry.DefaultSchemaRegistryInspector;
import io.github.duhanguler.dltdeck.schemaregistry.SchemaRegistryHttpClient;
import io.github.duhanguler.dltdeck.schemaregistry.SchemaRegistryProperties;
import java.time.Clock;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import tools.jackson.databind.json.JsonMapper;

/**
 * Opt-in Spring Boot 4.2 auto-configuration for {@code dlt-deck-schema-registry}.
 * Activates strictly when {@code dlt.deck.schema-registry.enabled=true}.
 */
@AutoConfiguration(beforeName = "io.github.duhanguler.dltdeck.starter.autoconfigure.DltDeckCoreAutoConfiguration")
@EnableConfigurationProperties(SchemaRegistryProperties.class)
@ConditionalOnProperty(prefix = "dlt.deck.schema-registry", name = "enabled", havingValue = "true")
public class DltDeckSchemaRegistryAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean
    public SchemaRegistryHttpClient dltDeckSchemaRegistryHttpClient(
            SchemaRegistryProperties properties, ObjectProvider<Clock> clockProvider) {
        Clock clock = clockProvider.getIfAvailable(Clock::systemUTC);
        return new SchemaRegistryHttpClient(properties, JsonMapper.builder().build(), clock);
    }

    @Bean
    @ConditionalOnMissingBean(SchemaRegistryInspector.class)
    public SchemaRegistryInspector dltDeckSchemaRegistryInspector(
            SchemaRegistryHttpClient httpClient, SchemaRegistryProperties properties) {
        return new DefaultSchemaRegistryInspector(httpClient, properties, JsonMapper.builder().build());
    }
}
