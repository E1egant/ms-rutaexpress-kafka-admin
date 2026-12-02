package com.rutaexpress.kafkaadmin.web;

import static org.hamcrest.Matchers.hasItem;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.web.servlet.MockMvc;

/** API completa contra un broker embebido. */
@SpringBootTest(properties = "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}")
@AutoConfigureMockMvc
@EmbeddedKafka
class KafkaAdminApiTest {

    @Autowired
    MockMvc mvc;

    @Autowired
    EmbeddedKafkaBroker broker;

    @Test
    void cicloDeVidaDeUnTopico() throws Exception {
        String body = "{\"name\":\"demo.topic\",\"partitions\":3,\"replicas\":1,\"configs\":{\"retention.ms\":\"60000\"}}";
        mvc.perform(post("/api/kafka/topics").contentType(MediaType.APPLICATION_JSON).content(body))
                .andExpect(status().isCreated());
        Thread.sleep(1000);
        mvc.perform(post("/api/kafka/topics").contentType(MediaType.APPLICATION_JSON).content(body))
                .andExpect(status().isConflict());
        mvc.perform(get("/api/kafka/topics")).andExpect(jsonPath("$", hasItem("demo.topic")));

        mvc.perform(put("/api/kafka/topics/demo.topic/configs").contentType(MediaType.APPLICATION_JSON)
                .content("{\"cleanup.policy\":\"compact\"}")).andExpect(status().isNoContent());
        mvc.perform(put("/api/kafka/topics/demo.topic/partitions").contentType(MediaType.APPLICATION_JSON)
                .content("{\"partitions\":4}")).andExpect(status().isNoContent());
        Thread.sleep(1000);
        mvc.perform(get("/api/kafka/topics/demo.topic"))
                .andExpect(jsonPath("$.partitions.length()").value(4))
                .andExpect(jsonPath("$.configs['cleanup.policy']").value("compact"))
                .andExpect(jsonPath("$.configs['retention.ms']").value("60000"));

        mvc.perform(delete("/api/kafka/topics/demo.topic")).andExpect(status().isNoContent());
    }

    @Test
    void rechazaDatosInvalidos() throws Exception {
        mvc.perform(post("/api/kafka/topics").contentType(MediaType.APPLICATION_JSON)
                .content("{\"name\":\"__interno\",\"partitions\":0,\"replicas\":1}"))
                .andExpect(status().isBadRequest());
        mvc.perform(post("/api/kafka/topics").contentType(MediaType.APPLICATION_JSON)
                .content("{\"name\":\"x\",\"partitions\":1,\"replicas\":1,\"configs\":{\"otra\":\"1\"}}"))
                .andExpect(status().isBadRequest());
        mvc.perform(get("/api/kafka/topics/no-existe")).andExpect(status().isNotFound());
        mvc.perform(get("/api/kafka/groups/no-existe")).andExpect(status().isNotFound());
    }

    @Test
    void inspeccionaYReseteaUnConsumerGroup() throws Exception {
        broker.addTopics("grupo.topic");
        Map<String, Object> props = KafkaTestUtils.consumerProps("grupo-demo", "false", broker);
        try (Consumer<String, String> consumer = new DefaultKafkaConsumerFactory<>(props,
                new StringDeserializer(), new StringDeserializer()).createConsumer()) {
            consumer.subscribe(List.of("grupo.topic"));
            consumer.poll(Duration.ofSeconds(5));
            consumer.commitSync();

            mvc.perform(get("/api/kafka/groups/grupo-demo"))
                    .andExpect(jsonPath("$.members.length()").value(1))
                    .andExpect(jsonPath("$.totalLag").value(0));
            mvc.perform(delete("/api/kafka/groups/grupo-demo")).andExpect(status().isConflict());
        }
        mvc.perform(post("/api/kafka/groups/grupo-demo/reset").contentType(MediaType.APPLICATION_JSON)
                .content("{\"topic\":\"grupo.topic\",\"to\":\"earliest\"}")).andExpect(status().isNoContent());
        mvc.perform(delete("/api/kafka/groups/grupo-demo")).andExpect(status().isNoContent());
    }

    @Test
    void describeElCluster() throws Exception {
        mvc.perform(get("/api/kafka/cluster")).andExpect(jsonPath("$.brokers.length()").value(1));
    }
}
