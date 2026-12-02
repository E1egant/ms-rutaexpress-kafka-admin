package com.rutaexpress.kafkaadmin.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Pattern;

public record ResetOffsetsRequest(@NotBlank String topic,
        @NotBlank @Pattern(regexp = "earliest|latest", message = "use earliest o latest") String to) {
}
