package io.github.vovten.eventflow.autoconfig.config;

import io.github.vovten.eventflow.autoconfig.transport.OutTransportFactory;

import java.util.List;
import java.util.Map;
import java.util.function.Function;

import static java.util.stream.Collectors.toMap;

/**
 * Shared helpers for the Spring transport factory collections.
 */
final class TransportFactories {

    private TransportFactories() {
    }

    /**
     * Collects transport factories by type, rejecting duplicate type names.
     *
     * @param factories transport factories to index
     * @return map of factories by type
     * @throws IllegalStateException when two factories declare the same type
     */
    static Map<String, OutTransportFactory> collect(List<OutTransportFactory> factories) {
        return factories.stream()
                .collect(toMap(
                        OutTransportFactory::getName,
                        Function.identity(),
                        (existing, replacement) -> {
                            throw new IllegalStateException(
                                    "Duplicate publisher transport factory for type '" + existing.getName()
                                            + "': " + existing.getClass().getName()
                                            + " and " + replacement.getClass().getName());
                        }
                ));
    }
}
