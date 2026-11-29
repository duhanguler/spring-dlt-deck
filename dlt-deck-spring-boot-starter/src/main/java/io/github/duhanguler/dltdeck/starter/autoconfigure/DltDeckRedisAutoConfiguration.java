package io.github.duhanguler.dltdeck.starter.autoconfigure;

import io.github.duhanguler.dltdeck.core.spi.BlastRadiusCoordinator;
import io.github.duhanguler.dltdeck.core.spi.IdempotencyKeyStore;
import io.github.duhanguler.dltdeck.core.spi.ReplayRateLimitCoordinator;
import io.github.duhanguler.dltdeck.starter.config.DltDeckProperties;
import io.github.duhanguler.dltdeck.storage.redis.RedisIdempotencyKeyStore;
import io.github.duhanguler.dltdeck.storage.redis.RedisLuaBlastRadiusCoordinator;
import io.github.duhanguler.dltdeck.storage.redis.RedisLuaRateLimitCoordinator;
import java.time.Clock;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.data.redis.core.StringRedisTemplate;

@AutoConfiguration(
        before = DltDeckCoreAutoConfiguration.class,
        afterName = {
            "org.springframework.boot.data.redis.autoconfigure.DataRedisAutoConfiguration",
            "org.springframework.boot.autoconfigure.data.redis.RedisAutoConfiguration"
        })
@EnableConfigurationProperties(DltDeckProperties.class)
@ConditionalOnProperty(prefix = "dlt.deck.redis", name = "enabled", havingValue = "true")
@ConditionalOnClass({StringRedisTemplate.class, RedisLuaRateLimitCoordinator.class})
@ConditionalOnBean(StringRedisTemplate.class)
public class DltDeckRedisAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean(ReplayRateLimitCoordinator.class)
    public ReplayRateLimitCoordinator dltDeckRedisRateLimitCoordinator(
            StringRedisTemplate redisTemplate,
            @Qualifier("dltDeckInternal") ObjectProvider<Clock> clockProvider) {
        Clock clock = clockProvider.getIfAvailable(Clock::systemUTC);
        return new RedisLuaRateLimitCoordinator(redisTemplate, clock);
    }

    @Bean
    @ConditionalOnMissingBean(BlastRadiusCoordinator.class)
    public BlastRadiusCoordinator dltDeckRedisBlastRadiusCoordinator(
            StringRedisTemplate redisTemplate,
            DltDeckProperties properties,
            @Qualifier("dltDeckInternal") ObjectProvider<Clock> clockProvider) {
        Clock clock = clockProvider.getIfAvailable(Clock::systemUTC);
        var r = properties.getReplay();
        return new RedisLuaBlastRadiusCoordinator(
                redisTemplate,
                clock,
                r.getBlastRadiusWindowSize(),
                r.getBlastRadiusMaxReDltRatio(),
                r.getBlastRadiusRetentionWindow());
    }

    @Bean
    @ConditionalOnMissingBean(IdempotencyKeyStore.class)
    public IdempotencyKeyStore dltDeckRedisIdempotencyKeyStore(
            StringRedisTemplate redisTemplate, DltDeckProperties properties) {
        return new RedisIdempotencyKeyStore(redisTemplate, properties.getStorage().getIdempotencyKeyTtl());
    }
}
