package com.rutaexpress.kafkaadmin.dto;

import java.util.List;
import java.util.Map;

public record TopicResponse(String name, List<Partition> partitions, Map<String, String> configs) {

    public record Partition(int partition, int leader, List<Integer> replicas, List<Integer> inSyncReplicas,
            long earliestOffset, long latestOffset) {
    }
}
