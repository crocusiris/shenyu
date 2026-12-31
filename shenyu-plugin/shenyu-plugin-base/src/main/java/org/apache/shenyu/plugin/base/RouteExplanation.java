/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.shenyu.plugin.base;

import java.util.List;

/**
 * A bounded, value-free report of local selector and rule matching.
 *
 * @param decision matching outcome, independent of plugin execution and upstream health
 * @param pluginSort configured plugin sort, independent of runtime execution order
 * @param selectors selector candidates in encounter order
 * @param rules candidates of the winning selector only
 */
public record RouteExplanation(String decision, Integer pluginSort, Stage selectors, Stage rules) {

    /**
     * Result of one selector or rule scan.
     *
     * @param selectedId winning identifier, or the synthetic default rule identifier
     * @param candidates candidates in encounter order
     */
    public record Stage(String selectedId, List<Candidate> candidates) {
    }

    /**
     * A candidate's ranking inputs and result.
     *
     * @param id local configuration identifier
     * @param sort configured sort
     * @param specificity AND condition count, zero for OR
     * @param mode match mode or a special flow
     * @param outcome selection or rejection reason
     * @param conditions ordered checks
     */
    public record Candidate(String id, Integer sort, int specificity, String mode, String outcome, List<Check> conditions) {
    }

    /**
     * One condition in configured order. Names and values are never included.
     *
     * @param index zero-based condition position
     * @param source built-in source or an unavailable marker
     * @param operator built-in operator or an unavailable marker
     * @param result decision or reason for skipping
     */
    public record Check(int index, String source, String operator, Result result) {
    }

    /**
     * Outcome of one built-in check or why it could not be evaluated.
     */
    public enum Result {
        MATCH, MISS, SKIPPED, UNSUPPORTED, MISSING_CONTEXT, INVALID_CONDITION
    }
}
