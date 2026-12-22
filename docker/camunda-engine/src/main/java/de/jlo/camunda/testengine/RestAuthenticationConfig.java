package de.jlo.camunda.testengine;

import org.camunda.bpm.engine.rest.security.auth.ProcessEngineAuthenticationFilter;
import org.camunda.bpm.engine.rest.security.auth.impl.HttpBasicAuthenticationProvider;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.web.servlet.FilterRegistrationBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * HTTP Basic authentication for the REST API (/engine-rest/*), checked against the users
 * of the engine (demo/demo). Switched off with testengine.rest-auth.enabled=false
 * (environment variable TESTENGINE_REST_AUTH_ENABLED=false).
 */
@Configuration
@ConditionalOnProperty(name = "testengine.rest-auth.enabled", havingValue = "true", matchIfMissing = true)
public class RestAuthenticationConfig {

	@Bean
	public FilterRegistrationBean<ProcessEngineAuthenticationFilter> restAuthenticationFilter() {
		FilterRegistrationBean<ProcessEngineAuthenticationFilter> registration = new FilterRegistrationBean<>();
		registration.setName("camunda-auth");
		registration.setFilter(new ProcessEngineAuthenticationFilter());
		registration.addInitParameter("authentication-provider", HttpBasicAuthenticationProvider.class.getName());
		registration.addUrlPatterns("/engine-rest/*");
		return registration;
	}

}
