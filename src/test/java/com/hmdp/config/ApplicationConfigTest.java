package com.hmdp.config;

import org.apache.rocketmq.spring.autoconfigure.RocketMQProperties;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.env.YamlPropertySourceLoader;
import org.springframework.core.env.PropertySource;
import org.springframework.core.env.StandardEnvironment;
import org.springframework.core.io.ClassPathResource;
import org.yaml.snakeyaml.Yaml;

import java.io.InputStream;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * 校验 application.yaml 顶层配置结构：
 * rocketmq / mybatis-plus / logging 必须是根级配置，否则 Spring Boot 与 RocketMQ Starter 绑定不到（曾因缩进在 spring 下导致 MQ 配置失效）。
 */
class ApplicationConfigTest {

    @SuppressWarnings("unchecked")
    private Map<String, Object> loadYaml() throws Exception {
        try (InputStream in = new ClassPathResource("application.yaml").getInputStream()) {
            return new Yaml().load(in);
        }
    }

    @Test
    @DisplayName("RocketMQ 配置在根级并能被 RocketMQProperties 正确绑定")
    void rocketmqConfig_isTopLevelAndBindable() throws Exception {
        Map<String, Object> root = loadYaml();

        assertTrue(root.containsKey("rocketmq"), "rocketmq 必须是根级配置");
        @SuppressWarnings("unchecked")
        Map<String, Object> spring = (Map<String, Object>) root.get("spring");
        assertFalse(spring.containsKey("rocketmq"), "rocketmq 不应缩进在 spring 下");

        // 用 Spring Boot 真实绑定流程验证：YamlPropertySourceLoader -> Binder -> RocketMQProperties
        List<PropertySource<?>> sources = new YamlPropertySourceLoader()
                .load("application.yaml", new ClassPathResource("application.yaml"));
        StandardEnvironment env = new StandardEnvironment();
        sources.forEach(source -> env.getPropertySources().addLast(source));
        RocketMQProperties properties = Binder.get(env)
                .bind("rocketmq", RocketMQProperties.class)
                .orElseThrow(() -> new AssertionError("rocketmq 配置绑定失败"));

        assertEquals("127.0.0.1:9876", properties.getNameServer());
        assertNotNull(properties.getProducer());
        assertEquals("seckill-order-producer", properties.getProducer().getGroup());
    }

    @Test
    @DisplayName("mybatis-plus 与 logging 为根级配置，不被错误缩进到 spring 下")
    void mybatisPlusAndLogging_areTopLevel() throws Exception {
        Map<String, Object> root = loadYaml();
        @SuppressWarnings("unchecked")
        Map<String, Object> spring = (Map<String, Object>) root.get("spring");

        assertTrue(root.containsKey("mybatis-plus"));
        assertFalse(spring.containsKey("mybatis-plus"));
        @SuppressWarnings("unchecked")
        Map<String, Object> mybatisPlus = (Map<String, Object>) root.get("mybatis-plus");
        assertEquals("com.hmdp.entity", mybatisPlus.get("type-aliases-package"));

        assertTrue(root.containsKey("logging"));
        assertFalse(spring.containsKey("logging"));
        @SuppressWarnings("unchecked")
        Map<String, Object> logging = (Map<String, Object>) root.get("logging");
        @SuppressWarnings("unchecked")
        Map<String, Object> level = (Map<String, Object>) logging.get("level");
        assertEquals("debug", level.get("com.hmdp"));
    }
}
