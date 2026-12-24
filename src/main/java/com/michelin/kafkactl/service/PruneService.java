/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package com.michelin.kafkactl.service;

import com.michelin.kafkactl.model.ApiResource;
import com.michelin.kafkactl.model.Resource;
import com.michelin.kafkactl.model.request.DeleteResourceRequest;
import jakarta.inject.Singleton;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import org.jspecify.annotations.Nullable;
import picocli.CommandLine.Model.CommandSpec;
import picocli.CommandLine.ParameterException;

/** Discover the same exact deletion targets for diff and apply. */
@Singleton
public class PruneService {
    private static final List<String> DELETE_ORDER = List.of("Connector", "Schema", "Topic", "ConnectCluster");
    private final ApiResourcesService api;
    private final ResourceService resources;

    /** One live resource missing from the local input. */
    public record Candidate(ApiResource definition, String name) {}

    /**
     * Create the pruning service.
     *
     * @param api The server resource catalog
     * @param resources The authenticated resource operations
     */
    public PruneService(ApiResourcesService api, ResourceService resources) {
        this.api = api;
        this.resources = resources;
    }

    /**
     * Collect all deletion candidates before sending any apply or delete requests.
     *
     * @param desired The prepared local resources
     * @param namespace The target namespace
     * @param kinds The requested kinds or aliases
     * @param prefix The optional literal name prefix
     * @param allowEmpty Whether a selected kind may have no matching local resources
     * @param command The invoking command
     * @return The exact deletion targets in execution order
     */
    public List<Candidate> findCandidates(
            List<Resource> desired,
            String namespace,
            List<String> kinds,
            @Nullable String prefix,
            boolean allowEmpty,
            CommandSpec command) {
        if (prefix != null && !isLiteral(prefix)) {
            throw new ParameterException(
                    command.commandLine(), "Expected a non-empty literal --prefix without wildcards.");
        }
        String start = prefix == null ? "" : prefix;
        List<ApiResource> definitions = resolve(kinds, command);
        List<Candidate> candidates = new ArrayList<>();
        for (ApiResource definition : definitions) {
            String kind = definition.getKind();
            Set<String> local = new HashSet<>();
            for (Resource item : desired) {
                if (kind.equals(item.getKind())) {
                    String name = checkedName(item, kind, namespace, command);
                    if (name.startsWith(start) && !local.add(name)) {
                        throw new ParameterException(command.commandLine(), "Duplicate input: " + kind + "/" + name);
                    }
                }
            }
            if (local.isEmpty() && !allowEmpty) {
                throw new ParameterException(
                        command.commandLine(), "Refusing to prune " + kind + " without matching local resources.");
            }
            List<Resource> live = resources.listResourcesWithType(definition, namespace, "*", null);
            if (live == null) {
                throw new ParameterException(command.commandLine(), "Unable to list " + kind + " for pruning.");
            }
            Set<String> names = new TreeSet<>();
            for (Resource item : live) {
                String name = checkedName(item, kind, namespace, command);
                if (name.startsWith(start) && !names.add(name)) {
                    throw new ParameterException(
                            command.commandLine(), "Duplicate live resource: " + kind + "/" + name);
                }
            }
            names.removeAll(local);
            Iterable<String> ordered =
                    ResourceService.SCHEMA.equals(kind) ? orderSchemas(definition, namespace, names, command) : names;
            for (String name : ordered) {
                candidates.add(new Candidate(definition, name));
            }
        }
        return candidates;
    }

    /**
     * Resolve unique namespaced kinds and put connectors before their dependencies.
     *
     * @param kinds The names or aliases to resolve
     * @param command The invoking command
     * @return The selected server definitions
     */
    private List<ApiResource> resolve(List<String> kinds, CommandSpec command) {
        List<ApiResource> catalog = api.listResourceDefinitions();
        Map<String, ApiResource> selected = new TreeMap<>();
        for (String kind : kinds) {
            String name = kind.strip();
            List<ApiResource> matches = catalog.stream()
                    .filter(def -> name.equalsIgnoreCase(def.getKind())
                            || def.getNames() != null && def.getNames().stream().anyMatch(name::equalsIgnoreCase))
                    .toList();
            if (matches.size() != 1 || !matches.getFirst().isNamespaced()) {
                throw new ParameterException(
                        command.commandLine(), "Unknown, ambiguous or cluster-scoped prune kind: " + kind);
            }
            ApiResource definition = matches.getFirst();
            if (definition.getPath() == null
                    || definition.getPath().isBlank()
                    || selected.putIfAbsent(definition.getKind(), definition) != null) {
                throw new ParameterException(command.commandLine(), "Invalid or repeated prune kind: " + kind);
            }
        }
        return selected.values().stream()
                .sorted(Comparator.comparingInt(def -> DELETE_ORDER.indexOf(def.getKind())))
                .toList();
    }

    /**
     * Check the identity before using a name in an exact deletion request.
     *
     * @param item The local or live resource
     * @param kind The expected kind
     * @param namespace The expected namespace
     * @param command The invoking command
     * @return The exact resource name
     */
    private String checkedName(Resource item, String kind, String namespace, CommandSpec command) {
        if (item == null
                || !kind.equals(item.getKind())
                || item.getMetadata() == null
                || !isLiteral(item.getMetadata().getName())
                || item.getMetadata().getNamespace() != null
                        && !namespace.equals(item.getMetadata().getNamespace())) {
            throw new ParameterException(
                    command.commandLine(), "Invalid resource identity while pruning " + kind + ".");
        }
        return item.getMetadata().getName();
    }

    /**
     * Reject empty values and wildcard expressions.
     *
     * @param value The name or prefix
     * @return Whether the value is literal
     */
    private boolean isLiteral(@Nullable String value) {
        return value != null
                && !value.isBlank()
                && value.equals(value.strip())
                && !value.contains("*")
                && !value.contains("?")
                && value.chars().noneMatch(Character::isISOControl);
    }

    /**
     * Fetch references omitted from bulk schema results and delete referencing subjects first.
     *
     * @param definition The schema endpoint
     * @param namespace The target namespace
     * @param names The obsolete subjects
     * @param command The invoking command
     * @return The subjects in reverse dependency order
     */
    private List<String> orderSchemas(
            ApiResource definition, String namespace, Set<String> names, CommandSpec command) {
        Map<String, List<String>> dependencies = new TreeMap<>();
        for (String name : names) {
            Resource schema = resources.getSingleResourceWithType(definition, namespace, name);
            if (!name.equals(checkedName(schema, definition.getKind(), namespace, command))
                    || schema.getSpec() == null) {
                throw new ParameterException(command.commandLine(), "Missing schema details for " + name);
            }
            List<String> subjects = new ArrayList<>();
            Object value = schema.getSpec().get(ResourceService.REFERENCES_FIELD);
            if (value != null && !(value instanceof List<?>)) {
                throw new ParameterException(command.commandLine(), "Invalid schema references for " + name);
            }
            if (value instanceof List<?> references) {
                for (Object reference : references) {
                    if (!(reference instanceof Map<?, ?> fields)
                            || !(fields.get("subject") instanceof String subject)) {
                        throw new ParameterException(command.commandLine(), "Invalid schema reference for " + name);
                    }
                    subjects.add(subject);
                }
            }
            dependencies.put(name, subjects);
        }
        return ResourceService.sortDependencies(dependencies).reversed();
    }

    /**
     * Delete exact names without force or cascade, stopping on the first failure.
     *
     * @param candidates The resources to prune
     * @param namespace The target namespace
     * @param dryRun Whether to validate without deleting
     * @param command The invoking command
     * @return The exit code
     */
    public int delete(List<Candidate> candidates, String namespace, boolean dryRun, CommandSpec command) {
        for (Candidate candidate : candidates) {
            ApiResource definition = candidate.definition();
            DeleteResourceRequest request = new DeleteResourceRequest(
                    namespace, definition.getPath(), null, candidate.name(), null, dryRun, false, false);
            if (!resources.delete(definition, request, command)) {
                return 1;
            }
        }
        return 0;
    }
}
