package com.relaygate.it;

import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.data.redis.connection.RedisStandaloneConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;

/**
 * Redis 集成测试基类。
 * 默认跳过；设置 RELAY_IT_REDIS=1 并配 RELAY_IT_REDIS_HOST/PORT/PASSWORD 后启用：
 * <pre>
 * RELAY_IT_REDIS=1 RELAY_IT_REDIS_HOST=183.230.9.103 RELAY_IT_REDIS_PORT=20323 \
 * RELAY_IT_REDIS_PASSWORD=... mvn test -Dtest='*IT'
 * </pre>
 * 纯单测严禁继承本类。
 */
@EnabledIfEnvironmentVariable(named = "RELAY_IT_REDIS", matches = "1")
public abstract class AbstractRedisIntegrationTest {

    /** 测试 Redis 模板（懒建） */
    private volatile StringRedisTemplate redisTemplate;

    /** 远程测试实例模板（键统一加 it: 前缀防污染） */
    protected StringRedisTemplate redis() {
        if (redisTemplate == null) {
            synchronized (this) {
                if (redisTemplate == null) {
                    RedisStandaloneConfiguration config = new RedisStandaloneConfiguration(
                            env("RELAY_IT_REDIS_HOST", "183.230.9.103"),
                            Integer.parseInt(env("RELAY_IT_REDIS_PORT", "20323")));
                    String password = System.getenv("RELAY_IT_REDIS_PASSWORD");
                    if (password != null && !password.isBlank()) {
                        config.setPassword(password);
                    }
                    LettuceConnectionFactory factory = new LettuceConnectionFactory(config);
                    factory.afterPropertiesSet();
                    StringRedisTemplate template = new StringRedisTemplate(factory);
                    template.afterPropertiesSet();
                    redisTemplate = template;
                }
            }
        }
        return redisTemplate;
    }

    /** 集成测试键前缀（清理只删本前缀） */
    protected static String itKey(String suffix) {
        return "it:relay:" + suffix;
    }

    private static String env(String key, String defaultValue) {
        String v = System.getenv(key);
        return v == null || v.isBlank() ? defaultValue : v;
    }
}
