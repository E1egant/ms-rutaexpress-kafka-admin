package com.rutaexpress.kafkaadmin.dto;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;
import java.util.Map;

public record CreateTopicRequest(
        @NotBlank @Size(max = 249) @Pattern(regexp = Names.TOPIC, message = Names.MESSAGE) String name,
        @Min(1) @Max(50) int partitions,
        @Min(1) @Max(5) short replicas,
        Map<String, String> configs) {
}
