package com.rutaexpress.kafkaadmin.web;

import com.rutaexpress.kafkaadmin.dto.ClusterResponse;
import com.rutaexpress.kafkaadmin.dto.CreateTopicRequest;
import com.rutaexpress.kafkaadmin.dto.GroupResponse;
import com.rutaexpress.kafkaadmin.dto.PartitionsRequest;
import com.rutaexpress.kafkaadmin.dto.ResetOffsetsRequest;
import com.rutaexpress.kafkaadmin.dto.TopicResponse;
import com.rutaexpress.kafkaadmin.service.GroupAdminService;
import com.rutaexpress.kafkaadmin.service.TopicAdminService;
import jakarta.validation.Valid;
import java.util.List;
import java.util.Map;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/kafka")
public class KafkaAdminController {

    private final TopicAdminService topics;
    private final GroupAdminService groups;

    public KafkaAdminController(TopicAdminService topics, GroupAdminService groups) {
        this.topics = topics;
        this.groups = groups;
    }

    @GetMapping("/cluster")
    public ClusterResponse cluster() {
        return topics.cluster();
    }

    @GetMapping("/topics")
    public List<String> listTopics() {
        return topics.list();
    }

    @GetMapping("/topics/{topic}")
    public TopicResponse describeTopic(@PathVariable String topic) {
        return topics.describe(topic);
    }

    @PostMapping("/topics")
    @ResponseStatus(HttpStatus.CREATED)
    public void createTopic(@Valid @RequestBody CreateTopicRequest request) {
        topics.create(request);
    }

    @PutMapping("/topics/{topic}/configs")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    public void updateConfigs(@PathVariable String topic, @RequestBody Map<String, String> configs) {
        topics.updateConfigs(topic, configs);
    }

    @PutMapping("/topics/{topic}/partitions")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    public void increasePartitions(@PathVariable String topic, @Valid @RequestBody PartitionsRequest request) {
        topics.increasePartitions(topic, request.partitions());
    }

    @DeleteMapping("/topics/{topic}")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    public void deleteTopic(@PathVariable String topic) {
        topics.delete(topic);
    }

    @GetMapping("/groups")
    public List<String> listGroups() {
        return groups.list();
    }

    @GetMapping("/groups/{group}")
    public GroupResponse describeGroup(@PathVariable String group) {
        return groups.describe(group);
    }

    @PostMapping("/groups/{group}/reset")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    public void resetOffsets(@PathVariable String group, @Valid @RequestBody ResetOffsetsRequest request) {
        groups.resetOffsets(group, request);
    }

    @DeleteMapping("/groups/{group}")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    public void deleteGroup(@PathVariable String group) {
        groups.delete(group);
    }
}
