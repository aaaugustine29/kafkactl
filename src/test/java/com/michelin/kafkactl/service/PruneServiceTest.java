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

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import com.michelin.kafkactl.model.ApiResource;
import com.michelin.kafkactl.model.Resource;
import com.michelin.kafkactl.model.request.DeleteResourceRequest;
import com.michelin.kafkactl.service.PruneService.Candidate;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import picocli.CommandLine;
import picocli.CommandLine.Model.CommandSpec;
import picocli.CommandLine.ParameterException;

@ExtendWith(MockitoExtension.class)
class PruneServiceTest {
    @Mock
    ApiResourcesService api;

    @Mock
    ResourceService resources;

    @InjectMocks
    PruneService service;

    final CommandSpec command = new CommandLine(CommandSpec.create()).getCommandSpec();
    final ApiResource topics = definition("Topic", "topics");
    final ApiResource schemas = definition("Schema", "schemas");
    final ApiResource connectors = definition("Connector", "connectors");
    final Resource keep = resource("Topic", "a.keep");

    private ApiResource definition(String kind, String path) {
        return ApiResource.builder()
                .kind(kind)
                .names(List.of(path))
                .path(path)
                .namespaced(true)
                .build();
    }

    private Resource resource(String kind, String name) {
        return Resource.builder()
                .kind(kind)
                .metadata(
                        Resource.Metadata.builder().name(name).namespace("dev").build())
                .spec(Map.of())
                .build();
    }

    @Test
    void shouldLimitPruningByKindAndLiteralPrefixAndSortByName() {
        when(api.listResourceDefinitions()).thenReturn(List.of(topics, connectors));
        when(resources.listResourcesWithType(topics, "dev", "*", null))
                .thenReturn(
                        List.of(keep, resource("Topic", "a.z"), resource("Topic", "ab"), resource("Topic", "a.old")));
        List<Candidate> result = service.findCandidates(
                List.of(keep, resource("Connector", "a.old")), "dev", List.of("topics"), "a.", false, command);
        assertEquals(List.of(new Candidate(topics, "a.old"), new Candidate(topics, "a.z")), result);
        verify(resources).listResourcesWithType(topics, "dev", "*", null);
        verifyNoMoreInteractions(resources);
    }

    @Test
    void shouldDeleteConnectorsAndReferencingSubjectsBeforeDependencies() {
        when(api.listResourceDefinitions()).thenReturn(List.of(topics, schemas, connectors));
        when(resources.listResourcesWithType(topics, "dev", "*", null)).thenReturn(List.of(resource("Topic", "old")));
        when(resources.listResourcesWithType(connectors, "dev", "*", null))
                .thenReturn(List.of(resource("Connector", "old")));
        Resource parent = resource("Schema", "a");
        Resource dependency = resource("Schema", "z");
        when(resources.listResourcesWithType(schemas, "dev", "*", null))
                .thenReturn(List.of(resource("Schema", "a"), dependency));
        parent.setSpec(Map.of("references", List.of(Map.of("subject", "z", "name", "example.Child"))));
        when(resources.getSingleResourceWithType(schemas, "dev", "a")).thenReturn(parent);
        when(resources.getSingleResourceWithType(schemas, "dev", "z")).thenReturn(dependency);
        assertEquals(
                List.of(
                        new Candidate(connectors, "old"),
                        new Candidate(schemas, "a"),
                        new Candidate(schemas, "z"),
                        new Candidate(topics, "old")),
                service.findCandidates(
                        List.of(keep, resource("Schema", "keep"), resource("Connector", "keep")),
                        "dev",
                        List.of("Topic", "schemas", "connectors"),
                        null,
                        false,
                        command));
    }

    @Test
    void shouldRejectMissingOrAmbiguousScope() {
        ApiResource cluster =
                ApiResource.builder().kind("Namespace").namespaced(false).build();
        when(api.listResourceDefinitions()).thenReturn(List.of(topics, cluster));
        for (List<String> kinds : List.of(List.of("Namespace"), List.of("unknown"), List.of("Topic", "topics"))) {
            assertThrows(
                    ParameterException.class,
                    () -> service.findCandidates(List.of(keep), "dev", kinds, null, false, command));
        }
        when(api.listResourceDefinitions()).thenReturn(List.of(topics, definition("Other", "topics")));
        assertThrows(
                ParameterException.class,
                () -> service.findCandidates(List.of(keep), "dev", List.of("topics"), null, false, command));
        verifyNoInteractions(resources);
    }

    @Test
    void shouldRejectEmptyUnmatchedOrDuplicateInput() {
        when(api.listResourceDefinitions()).thenReturn(List.of(topics));
        for (List<Resource> input :
                List.of(List.<Resource>of(), List.of(resource("Topic", "b.x")), List.of(keep, keep))) {
            assertThrows(
                    ParameterException.class,
                    () -> service.findCandidates(input, "dev", List.of("topics"), "a.", false, command));
        }
        verifyNoInteractions(resources);
    }

    @ParameterizedTest
    @ValueSource(strings = {"", " ", "*", "a?", "a.*"})
    void shouldRejectInvalidPrefix(String prefix) {
        assertThrows(
                ParameterException.class,
                () -> service.findCandidates(List.of(keep), "dev", List.of("topics"), prefix, false, command));
        verifyNoInteractions(api, resources);
    }

    @Test
    void shouldRejectIncompleteOrUnsafeDiscovery() {
        when(api.listResourceDefinitions()).thenReturn(List.of(topics));
        Resource wrongNamespace = resource("Topic", "b");
        wrongNamespace.getMetadata().setNamespace("prod");
        List<List<Resource>> invalidResults = Arrays.asList(
                null,
                List.of(keep, keep),
                List.of(wrongNamespace),
                List.of(resource("Topic", "a.*")),
                List.of(resource("Connector", "a")));
        for (List<Resource> result : invalidResults) {
            when(resources.listResourcesWithType(topics, "dev", "*", null)).thenReturn(result);
            assertThrows(
                    ParameterException.class,
                    () -> service.findCandidates(List.of(keep), "dev", List.of("topics"), null, false, command));
        }
    }

    @Test
    void shouldAbortWhenASchemaDisappearsDuringDiscovery() {
        when(api.listResourceDefinitions()).thenReturn(List.of(schemas));
        when(resources.listResourcesWithType(schemas, "dev", "*", null)).thenReturn(List.of(resource("Schema", "old")));
        assertThrows(
                ParameterException.class,
                () -> service.findCandidates(
                        List.of(resource("Schema", "keep")), "dev", List.of("schemas"), null, false, command));
        verify(resources).getSingleResourceWithType(schemas, "dev", "old");
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void shouldUseExactNameWithoutForceOrCascade(boolean dryRun) {
        DeleteResourceRequest request =
                new DeleteResourceRequest("dev", "topics", null, "a.old", null, dryRun, false, false);
        when(resources.delete(topics, request, command)).thenReturn(true);
        assertEquals(0, service.delete(List.of(new Candidate(topics, "a.old")), "dev", dryRun, command));
        verify(resources).delete(topics, request, command);
    }

    @Test
    void shouldStopAtFirstDeleteFailure() {
        List<Candidate> candidates = List.of(new Candidate(topics, "first"), new Candidate(topics, "second"));
        assertEquals(1, service.delete(candidates, "dev", false, command));
        verify(resources)
                .delete(
                        topics,
                        new DeleteResourceRequest("dev", "topics", null, "first", null, false, false, false),
                        command);
        verifyNoMoreInteractions(resources);
    }

    @Test
    void shouldPruneAllSelectedKindsFromEmptyInput() {
        when(api.listResourceDefinitions()).thenReturn(List.of(topics, connectors, schemas));
        when(resources.listResourcesWithType(topics, "dev", "*", null)).thenReturn(List.of(keep));
        when(resources.listResourcesWithType(connectors, "dev", "*", null))
                .thenReturn(List.of(resource("Connector", "other")));
        assertEquals(
                List.of(new Candidate(connectors, "other"), new Candidate(topics, "a.keep")),
                service.findCandidates(List.of(), "dev", List.of("topics", "connectors"), null, true, command));
        verify(resources, never()).listResourcesWithType(eq(schemas), any(), any(), any());
    }

    @Test
    void shouldApplyEmptyOverridePerKindAndPrefix() {
        when(api.listResourceDefinitions()).thenReturn(List.of(topics, connectors));
        when(resources.listResourcesWithType(topics, "dev", "*", null))
                .thenReturn(List.of(keep, resource("Topic", "a.old")));
        when(resources.listResourcesWithType(connectors, "dev", "*", null))
                .thenReturn(List.of(resource("Connector", "a.remove"), resource("Connector", "b.keep")));
        assertEquals(
                List.of(new Candidate(connectors, "a.remove"), new Candidate(topics, "a.old")),
                service.findCandidates(
                        List.of(keep, resource("Connector", "b.keep")),
                        "dev",
                        List.of("topics", "connectors"),
                        "a.",
                        true,
                        command));
    }
}
