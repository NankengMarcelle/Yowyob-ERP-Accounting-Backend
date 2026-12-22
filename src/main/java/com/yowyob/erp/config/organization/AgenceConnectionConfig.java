package com.yowyob.erp.config.organization;

import io.r2dbc.spi.ConnectionFactory;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/** Enveloppe la source de connexions de Spring Boot (réserve comprise) avec {@link AgenceConnectionFactory}. */
@Configuration
public class AgenceConnectionConfig {

    @Bean
    static BeanPostProcessor agenceConnectionFactoryPostProcessor() {
        return new BeanPostProcessor() {
            @Override
            public Object postProcessAfterInitialization(Object bean, String nom) {
                return bean instanceof ConnectionFactory origine && !(bean instanceof AgenceConnectionFactory)
                        ? new AgenceConnectionFactory(origine)
                        : bean;
            }
        };
    }
}
