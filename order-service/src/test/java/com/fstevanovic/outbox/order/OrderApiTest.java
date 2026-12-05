package com.fstevanovic.outbox.order;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.context.WebApplicationContext;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.hasItem;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

class OrderApiTest extends IntegrationTestBase {

    @Autowired
    private WebApplicationContext context;

    private MockMvc mvc;

    @BeforeEach
    void setUp() {
        mvc = MockMvcBuilders.webAppContextSetup(context).build();
    }

    private String placeOrder() throws Exception {
        String body = mvc.perform(post("/orders").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"customerId\":\"c-1\",\"amount\":19.99}"))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.status").value("PLACED"))
                .andReturn().getResponse().getContentAsString();
        return body.replaceAll(".*\"id\":\"([^\"]+)\".*", "$1");
    }

    @Test
    void placeThenGetThenCancel() throws Exception {
        String id = placeOrder();

        mvc.perform(get("/orders/" + id)).andExpect(status().isOk()).andExpect(jsonPath("$.customerId").value("c-1"));
        mvc.perform(post("/orders/" + id + "/cancel")).andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("CANCELLED"));
    }

    @Test
    void invalidOrderIsA400WithFieldDetails() throws Exception {
        mvc.perform(post("/orders").contentType(MediaType.APPLICATION_JSON).content("{\"customerId\":\"\",\"amount\":-5}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.message").value("Validation failed"))
                .andExpect(jsonPath("$.details", hasItem(containsString("customerId:"))))
                .andExpect(jsonPath("$.details", hasItem(containsString("amount:"))));
    }

    @Test
    void unknownOrderIsA404() throws Exception {
        mvc.perform(get("/orders/" + java.util.UUID.randomUUID())).andExpect(status().isNotFound());
        mvc.perform(post("/orders/" + java.util.UUID.randomUUID() + "/cancel")).andExpect(status().isNotFound());
    }

    @Test
    void malformedJsonIsA400() throws Exception {
        mvc.perform(post("/orders").contentType(MediaType.APPLICATION_JSON).content("{nope"))
                .andExpect(status().isBadRequest());
    }

    @Test
    void notAUuidIsA400() throws Exception {
        mvc.perform(get("/orders/not-a-uuid")).andExpect(status().isBadRequest());
    }
}
