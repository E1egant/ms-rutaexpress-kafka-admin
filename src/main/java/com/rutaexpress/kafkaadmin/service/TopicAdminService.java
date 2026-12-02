package com.rutaexpress.kafkaadmin.service;

import static com.rutaexpress.kafkaadmin.service.Futures.await;

import com.rutaexpress.kafkaadmin.dto.ClusterResponse;
import com.rutaexpress.kafkaadmin.dto.CreateTopicRequest;
import com.rutaexpress.kafkaadmin.dto.TopicResponse;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.stream.Collectors;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.DescribeClusterResult;
import org.apache.kafka.clients.admin.ListOffsetsResult.ListOffsetsResultInfo;
import org.apache.kafka.clients.admin.NewPartitions;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.springframework.stereotype.Service;

@Service
public class TopicAdminService {

    static final Set<String> ALLOWED_CONFIGS = Set.of("retention.ms", "retention.bytes", "cleanup.policy",
            "min.insync.replicas", "segment.ms", "max.message.bytes", "delete.retention.ms",
            "min.cleanable.dirty.ratio");

    private final Admin admin;

    public TopicAdminService(Admin admin) {
        this.admin = admin;
    }

    public ClusterResponse cluster() {
        DescribeClusterResult cluster = admin.describeCluster();
        List<ClusterResponse.Broker> brokers = await(cluster.nodes()).stream()
                .map(n -> new ClusterResponse.Broker(n.id(), n.host(), n.port())).toList();
        return new ClusterResponse(await(cluster.clusterId()), await(cluster.controller()).id(), brokers);
    }

    public List<String> list() {
        return await(admin.listTopics().names()).stream().sorted().toList();
    }

    public TopicResponse describe(String name) {
        TopicDescription description = description(name);
        List<TopicPartition> partitions = description.partitions().stream()
                .map(p -> new TopicPartition(name, p.partition())).toList();
        Map<TopicPartition, ListOffsetsResultInfo> earliest = offsets(partitions, OffsetSpec.earliest());
        Map<TopicPartition, ListOffsetsResultInfo> latest = offsets(partitions, OffsetSpec.latest());

        List<TopicResponse.Partition> detail = description.partitions().stream().map(p -> {
            TopicPartition tp = new TopicPartition(name, p.partition());
            return new TopicResponse.Partition(p.partition(), p.leader() == null ? -1 : p.leader().id(),
                    ids(p.replicas()), ids(p.isr()), earliest.get(tp).offset(), latest.get(tp).offset());
        }).toList();

        ConfigResource resource = resource(name);
        Map<String, String> configs = new TreeMap<>();
        await(admin.describeConfigs(List.of(resource)).all()).get(resource).entries().stream()
                .filter(e -> ALLOWED_CONFIGS.contains(e.name()) && e.value() != null)
                .forEach(e -> configs.put(e.name(), e.value()));
        return new TopicResponse(name, detail, configs);
    }

    public void create(CreateTopicRequest request) {
        Map<String, String> configs = request.configs() == null ? Map.of() : request.configs();
        requireAllowed(configs);
        NewTopic topic = new NewTopic(request.name(), request.partitions(), request.replicas()).configs(configs);
        await(admin.createTopics(List.of(topic)).all());
    }

    /** Un valor nulo o vacío devuelve la clave al valor por defecto del clúster. */
    public void updateConfigs(String name, Map<String, String> configs) {
        if (configs.isEmpty()) {
            throw new IllegalArgumentException("Indica al menos una configuración");
        }
        requireAllowed(configs);
        description(name);
        List<AlterConfigOp> operations = new ArrayList<>();
        configs.forEach((key, value) -> operations.add(value == null || value.isBlank()
                ? new AlterConfigOp(new ConfigEntry(key, ""), AlterConfigOp.OpType.DELETE)
                : new AlterConfigOp(new ConfigEntry(key, value), AlterConfigOp.OpType.SET)));
        await(admin.incrementalAlterConfigs(Map.of(resource(name), operations)).all());
    }

    public void increasePartitions(String name, int total) {
        int current = description(name).partitions().size();
        if (total <= current) {
            throw new IllegalArgumentException("Kafka solo permite aumentar particiones (actual: " + current + ")");
        }
        await(admin.createPartitions(Map.of(name, NewPartitions.increaseTo(total))).all());
    }

    public void delete(String name) {
        description(name);
        await(admin.deleteTopics(List.of(name)).all());
    }

    private TopicDescription description(String name) {
        try {
            return await(admin.describeTopics(List.of(name)).allTopicNames()).get(name);
        } catch (UnknownTopicOrPartitionException e) {
            throw new ResourceNotFoundException("No existe el tópico " + name);
        }
    }

    private Map<TopicPartition, ListOffsetsResultInfo> offsets(List<TopicPartition> partitions, OffsetSpec spec) {
        return await(admin.listOffsets(partitions.stream()
                .collect(Collectors.toMap(tp -> tp, tp -> spec))).all());
    }

    private static void requireAllowed(Map<String, String> configs) {
        configs.keySet().stream().filter(key -> !ALLOWED_CONFIGS.contains(key)).findFirst().ifPresent(key -> {
            throw new IllegalArgumentException("Configuración no permitida: " + key);
        });
    }

    private static ConfigResource resource(String topic) {
        return new ConfigResource(ConfigResource.Type.TOPIC, topic);
    }

    private static List<Integer> ids(List<Node> nodes) {
        return nodes.stream().map(Node::id).toList();
    }
}
