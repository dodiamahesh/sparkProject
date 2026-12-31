package com.tcs.uts.security;

import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.condition.ConditionalOnWebApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.web.servlet.FilterRegistrationBean;
import org.springframework.context.annotation.Bean;

// [NEW FILE] dependency ઉમેરતાં જ service માં filter લાગી જાય
@AutoConfiguration
@ConditionalOnWebApplication(type = ConditionalOnWebApplication.Type.SERVLET)
@ConditionalOnProperty(prefix = "uts.security.xss", name = "enabled", matchIfMissing = true)
@EnableConfigurationProperties(XssProperties.class)
public class XssAutoConfiguration {

    @Bean
    public FilterRegistrationBean<XSSFilter> utsXssFilter(XssProperties props) {
        FilterRegistrationBean<XSSFilter> bean = new FilterRegistrationBean<>(new XSSFilter(props));
        bean.addUrlPatterns("/*");
        bean.setOrder(0);   // Spring Security (-100) પછી
        return bean;
    }
}
