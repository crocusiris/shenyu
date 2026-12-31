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

import com.google.re2j.Pattern;
import org.apache.commons.lang3.StringUtils;
import org.apache.shenyu.common.dto.ConditionData;
import org.apache.shenyu.plugin.base.RouteExplanation.Check;
import org.apache.shenyu.plugin.base.RouteExplanation.Result;
import org.apache.shenyu.plugin.base.condition.judge.BlankPredicateJudge;
import org.apache.shenyu.plugin.base.condition.judge.ContainsPredicateJudge;
import org.apache.shenyu.plugin.base.condition.judge.EndsWithPredicateJudge;
import org.apache.shenyu.plugin.base.condition.judge.EqualsPredicateJudge;
import org.apache.shenyu.plugin.base.condition.judge.ExcludePredicateJudge;
import org.apache.shenyu.plugin.base.condition.judge.MatchPredicateJudge;
import org.apache.shenyu.plugin.base.condition.judge.PathPatternPredicateJudge;
import org.apache.shenyu.plugin.base.condition.judge.PredicateJudge;
import org.apache.shenyu.plugin.base.condition.judge.StartsWithPredicateJudge;
import org.springframework.http.server.PathContainer;
import org.springframework.util.AntPathMatcher;
import org.springframework.web.util.pattern.PathPatternParser;

import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Allowlisted built-ins only. Never resolve extensions or use the shared pattern caches.
 */
final class RouteConditions {

    private static final String METHOD = "req_method";

    private static final String URI = "uri";

    private static final String MATCH = "match";

    private static final String EXCLUDE = "exclude";

    private static final String PATH_PATTERN = "pathPattern";

    private static final String REGEX = "regex";

    private static final String UNKNOWN = "UNKNOWN";

    private static final int MAX_EXPRESSION = 512;

    private static final Set<String> SOURCES = Set.of(URI, METHOD, "header", "query", "cookie");

    private static final Map<String, PredicateJudge> JUDGES = Map.of(
            "=", new EqualsPredicateJudge(), "equals", new EqualsPredicateJudge(),
            "contains", new ContainsPredicateJudge(), "startsWith", new StartsWithPredicateJudge(),
            "endsWith", new EndsWithPredicateJudge(), "isBlank", new BlankPredicateJudge(),
            MATCH, new MatchPredicateJudge(), EXCLUDE, new ExcludePredicateJudge(), PATH_PATTERN, new PathPatternPredicateJudge());

    private final RouteSample sample;

    private final AntPathMatcher ant = new AntPathMatcher();

    RouteConditions(final RouteSample sample) {
        this.sample = sample;
        ant.setCachePatterns(false);
    }

    Check check(final int index, final ConditionData condition, final boolean skipped) {
        final String type = StringUtils.defaultString(condition.getParamType());
        final String operator = StringUtils.defaultString(condition.getOperator());
        final String source = SOURCES.contains(type) ? type : UNKNOWN;
        final String known = REGEX.equals(operator) || JUDGES.containsKey(operator) ? operator : UNKNOWN;
        if (skipped) {
            return new Check(index, source, known, Result.SKIPPED);
        }
        if (UNKNOWN.equals(source) || UNKNOWN.equals(known)) {
            return new Check(index, source, known, Result.UNSUPPORTED);
        }
        try {
            return new Check(index, source, known, evaluate(condition, source, known));
        } catch (RuntimeException invalid) {
            return new Check(index, source, known, Result.INVALID_CONDITION);
        }
    }

    private Result evaluate(final ConditionData condition, final String source, final String operator) {
        final String actual = actual(source, condition.getParamName());
        if (Objects.isNull(actual)) {
            return Result.MISSING_CONTEXT;
        }
        final PredicateJudge judge = JUDGES.get(operator);
        if (judge instanceof BlankPredicateJudge) {
            return result(judge.judge(condition, actual));
        }
        if (StringUtils.isBlank(actual)) {
            return result(false);
        }
        final String value = condition.getParamValue();
        if (Objects.isNull(value) || value.length() > MAX_EXPRESSION) {
            return Result.INVALID_CONDITION;
        }
        if (REGEX.equals(operator)) {
            return result(Pattern.compile(value.trim()).matches(actual));
        }
        if (URI.equals(source) && isPathOperator(operator)) {
            return path(operator, value.trim(), actual);
        }
        return result(judge.judge(condition, actual));
    }

    private String actual(final String source, final String name) {
        if (URI.equals(source)) {
            return sample.effectivePath();
        }
        if (METHOD.equals(source)) {
            return sample.method();
        }
        if (StringUtils.isBlank(name)) {
            return null;
        }
        return switch (source) {
            case "header" -> sample.headers().getOrDefault(name, "");
            case "query" -> sample.query().getOrDefault(name, "");
            case "cookie" -> sample.cookies().getOrDefault(name, "");
            default -> null;
        };
    }

    private boolean isPathOperator(final String operator) {
        return MATCH.equals(operator) || EXCLUDE.equals(operator) || PATH_PATTERN.equals(operator);
    }

    private Result path(final String operator, final String pattern, final String actual) {
        // Restrict Spring's embedded Java regex syntax and repeated wildcards within a segment.
        for (String segment : pattern.split("/")) {
            if (segment.contains(":") || !simpleSegment(segment)) {
                return Result.UNSUPPORTED;
            }
        }
        if (PATH_PATTERN.equals(operator)) {
            return result(PathPatternParser.defaultInstance.parse(pattern).matches(PathContainer.parsePath(actual)));
        }
        return result(ant.match(pattern, actual) != EXCLUDE.equals(operator));
    }

    private boolean simpleSegment(final String segment) {
        if ("**".equals(segment)) {
            return true;
        }
        return StringUtils.countMatches(segment, '*') + StringUtils.countMatches(segment, '{') <= 1;
    }

    private Result result(final boolean matches) {
        return matches ? Result.MATCH : Result.MISS;
    }
}
