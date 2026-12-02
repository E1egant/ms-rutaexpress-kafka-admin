package com.rutaexpress.kafkaadmin.dto;

public final class Names {

    public static final String TOPIC = "^(?!__)[a-zA-Z0-9._-]+$";
    public static final String MESSAGE = "solo letras, números, '.', '_' o '-' (sin prefijo '__')";

    private Names() {
    }
}
