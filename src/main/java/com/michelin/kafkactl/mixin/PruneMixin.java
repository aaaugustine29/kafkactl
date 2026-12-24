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
package com.michelin.kafkactl.mixin;

import java.util.List;
import picocli.CommandLine.Model.CommandSpec;
import picocli.CommandLine.Option;
import picocli.CommandLine.ParameterException;

/** Options required together to enable pruning on apply or diff. */
public class PruneMixin {
    @Option(names = "--prune", description = "Include deletion of live resources missing from the input.")
    public boolean enabled;

    @Option(
            names = "--prune-kinds",
            split = ",",
            paramLabel = "KIND",
            description = "Comma-separated namespaced kinds eligible for deletion (e.g. topics,schemas).")
    public List<String> kinds;

    @Option(
            names = "--prune-allow-empty",
            description = "Allow pruning all matching resources of a selected kind when none are present in the input.")
    public boolean allowEmpty;

    @Option(names = "--prefix", description = "Limit pruning to names starting with this literal prefix.")
    public String prefix;

    /**
     * Reject incomplete or unused pruning options.
     *
     * @param command The invoking command
     */
    public void validate(CommandSpec command) {
        if (allowEmpty && !enabled) {
            throw new ParameterException(command.commandLine(), "--prune-allow-empty requires --prune.");
        }
        if (enabled && (kinds == null || kinds.isEmpty())) {
            throw new ParameterException(command.commandLine(), "--prune requires --prune-kinds.");
        }
        if (!enabled && (kinds != null || prefix != null)) {
            throw new ParameterException(command.commandLine(), "--prune-kinds and --prefix require --prune.");
        }
    }
}
