package com.rutaexpress.kafkaadmin.web;

import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.jwt;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;

@SpringBootTest(properties = {"AZURE_TENANT_ID=test-tenant", "AZURE_API_AUDIENCE=test"})
@AutoConfigureMockMvc
@ActiveProfiles("secure")
class KafkaAdminSecurityTest {

    @Autowired
    MockMvc mvc;

    @Test
    void sinTokenRetorna401() throws Exception {
        mvc.perform(get("/api/kafka/topics")).andExpect(status().isUnauthorized());
    }

    @Test
    void otroRolRetorna403() throws Exception {
        mvc.perform(get("/api/kafka/topics").with(jwt().authorities(new SimpleGrantedAuthority("ROLE_Operador"))))
                .andExpect(status().isForbidden());
    }
}
