package com.rutaexpress.kafkaadmin.dto;

import java.util.List;

public record ClusterResponse(String clusterId, int controllerId, List<Broker> brokers) {

    public record Broker(int id, String host, int port) {
    }
}
