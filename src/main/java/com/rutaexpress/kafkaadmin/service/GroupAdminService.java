package com.rutaexpress.kafkaadmin.service;

import static com.rutaexpress.kafkaadmin.service.Futures.await;

import com.rutaexpress.kafkaadmin.dto.GroupResponse;
import com.rutaexpress.kafkaadmin.dto.ResetOffsetsRequest;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.clients.admin.ConsumerGroupListing;
import org.apache.kafka.clients.admin.ListOffsetsResult.ListOffsetsResultInfo;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.springframework.stereotype.Service;

@Service
public class GroupAdminService {

    private final Admin admin;

    public GroupAdminService(Admin admin) {
        this.admin = admin;
    }

    public List<String> list() {
        return await(admin.listConsumerGroups().all()).stream()
                .map(ConsumerGroupListing::groupId).sorted().toList();
    }

    /** Estado, reparto de particiones entre miembros, offsets confirmados y lag. */
    public GroupResponse describe(String groupId) {
        requireExisting(groupId);
        ConsumerGroupDescription description = description(groupId);
        Map<TopicPartition, OffsetAndMetadata> committed = committed(groupId);
        Map<TopicPartition, ListOffsetsResultInfo> end = offsets(committed.keySet().stream().toList(),
                OffsetSpec.latest());

        List<GroupResponse.PartitionOffset> offsets = committed.entrySet().stream()
                .filter(e -> e.getValue() != null)
                .map(e -> {
                    long last = end.get(e.getKey()).offset();
                    long current = e.getValue().offset();
                    return new GroupResponse.PartitionOffset(e.getKey().topic(), e.getKey().partition(), current,
                            last, Math.max(0, last - current));
                })
                .sorted(Comparator.comparing(GroupResponse.PartitionOffset::topic)
                        .thenComparingInt(GroupResponse.PartitionOffset::partition))
                .toList();

        List<GroupResponse.Member> members = description.members().stream()
                .map(m -> new GroupResponse.Member(m.clientId(), m.host(), m.assignment().topicPartitions().stream()
                        .map(TopicPartition::toString).sorted().toList()))
                .toList();

        return new GroupResponse(groupId, description.state().toString(),
                offsets.stream().mapToLong(GroupResponse.PartitionOffset::lag).sum(), members, offsets);
    }

    public void resetOffsets(String groupId, ResetOffsetsRequest request) {
        requireInactive(groupId);
        List<TopicPartition> partitions = committed(groupId).keySet().stream()
                .filter(tp -> tp.topic().equals(request.topic())).toList();
        if (partitions.isEmpty()) {
            throw new ResourceNotFoundException("El grupo no tiene offsets en " + request.topic());
        }
        OffsetSpec spec = "earliest".equals(request.to()) ? OffsetSpec.earliest() : OffsetSpec.latest();
        Map<TopicPartition, OffsetAndMetadata> target = offsets(partitions, spec).entrySet().stream()
                .collect(Collectors.toMap(Map.Entry::getKey, e -> new OffsetAndMetadata(e.getValue().offset())));
        await(admin.alterConsumerGroupOffsets(groupId, target).all());
    }

    public void delete(String groupId) {
        requireInactive(groupId);
        await(admin.deleteConsumerGroups(List.of(groupId)).all());
    }

    private void requireInactive(String groupId) {
        requireExisting(groupId);
        if (!description(groupId).members().isEmpty()) {
            throw new ConflictException("El grupo tiene consumidores activos; detenlos primero");
        }
    }

    private void requireExisting(String groupId) {
        if (!list().contains(groupId)) {
            throw new ResourceNotFoundException("No existe el consumer group " + groupId);
        }
    }

    private ConsumerGroupDescription description(String groupId) {
        return await(admin.describeConsumerGroups(List.of(groupId)).all()).get(groupId);
    }

    private Map<TopicPartition, OffsetAndMetadata> committed(String groupId) {
        return await(admin.listConsumerGroupOffsets(groupId).partitionsToOffsetAndMetadata());
    }

    private Map<TopicPartition, ListOffsetsResultInfo> offsets(List<TopicPartition> partitions, OffsetSpec spec) {
        return await(admin.listOffsets(partitions.stream()
                .collect(Collectors.toMap(tp -> tp, tp -> spec))).all());
    }
}
