package com.tcs.uts.reporting.config;

import com.tcs.uts.reporting.filter.XSSFilter;
import org.springframework.boot.web.servlet.FilterRegistrationBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.Ordered;

@Configuration
public class SecurityFilterConfig {

    @Bean
    public FilterRegistrationBean<XSSFilter> xssSecurityFilterRegistration() {
        FilterRegistrationBean<XSSFilter> bean = new FilterRegistrationBean<>();
        bean.setFilter(new XSSFilter());
        bean.addUrlPatterns("/*");
        bean.setOrder(Ordered.HIGHEST_PRECEDENCE + 20);
        return bean;
    }
}
