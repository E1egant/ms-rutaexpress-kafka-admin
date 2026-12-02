package com.rutaexpress.kafkaadmin.dto;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;

public record PartitionsRequest(@Min(1) @Max(50) int partitions) {
}
