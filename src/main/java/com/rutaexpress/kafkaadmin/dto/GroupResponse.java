package com.rutaexpress.kafkaadmin.dto;

import java.util.List;

public record GroupResponse(String groupId, String state, long totalLag, List<Member> members,
        List<PartitionOffset> offsets) {

    public record Member(String clientId, String host, List<String> partitions) {
    }

    public record PartitionOffset(String topic, int partition, long committed, long end, long lag) {
    }
}
