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

import org.apache.shenyu.common.config.ShenyuConfig;
import org.apache.shenyu.common.constant.Constants;
import org.apache.shenyu.common.dto.ConditionData;
import org.apache.shenyu.common.dto.PluginData;
import org.apache.shenyu.common.dto.RuleData;
import org.apache.shenyu.common.dto.SelectorData;
import org.apache.shenyu.common.enums.SelectorTypeEnum;
import org.apache.shenyu.loadbalancer.factory.LoadBalancerFactory;
import org.apache.shenyu.plugin.api.ShenyuPluginChain;
import org.apache.shenyu.plugin.base.cache.BaseDataCache;
import org.apache.shenyu.plugin.base.cache.MatchDataCache;
import org.apache.shenyu.plugin.base.cache.SelectorSnapshot;
import org.apache.shenyu.plugin.base.circuitbreaker.UpstreamCircuitBreaker;
import org.apache.shenyu.plugin.base.condition.judge.PredicateJudgeFactory;
import org.apache.shenyu.plugin.base.match.SelectorRuleMatchObservation;
import org.apache.shenyu.plugin.base.match.SelectorRuleMatchObserver;
import org.apache.shenyu.plugin.base.match.SelectorRuleMatchObserverHolder;
import org.apache.shenyu.plugin.base.utils.PathMatchUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;
import org.mockito.MockedStatic;
import org.springframework.http.HttpCookie;
import org.springframework.http.HttpMethod;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

@Isolated("Owns the local data cache and match observer")
final class RouteExplainerTest {

    private static final String NS = "orders-dev";

    private static final String PLUGIN = "divide";

    private static final String PATH = "/orders/42";

    private static final String SELECTOR = "orders";

    private final BaseDataCache cache = BaseDataCache.getInstance();

    private final List<SelectorRuleMatchObservation> events = new ArrayList<>();

    private SelectorRuleMatchObserver previous;

    @BeforeEach
    void prepare() {
        previous = SelectorRuleMatchObserverHolder.get();
        clearFixture();
        cache.cachePluginData(PluginData.builder().id("p").name(PLUGIN).sort(3).namespaceId(NS).enabled(true).build());
        SelectorRuleMatchObserverHolder.register(events::add);
    }

    @AfterEach
    void clear() {
        if (Objects.isNull(previous)) {
            SelectorRuleMatchObserverHolder.unregister();
        } else {
            SelectorRuleMatchObserverHolder.register(previous);
        }
        clearFixture();
    }

    private void clearFixture() {
        cache.removePluginDataByPluginName(PLUGIN);
        clearRoutes();
    }

    private void clearRoutes() {
        final SelectorSnapshot current = cache.obtainSelectorSnapshot(PLUGIN);
        if (Objects.nonNull(current)) {
            current.getSelectors().forEach(selector -> cache.removeRuleDataBySelectorId(selector.getId()));
        }
        cache.removeSelectDataByPluginName(PLUGIN);
    }

    @Test
    void agreesWithRealMatchForUriOperatorsAndRestfulParameters() {
        cache.cacheSelectData(selector(SELECTOR, 1, condition("uri", "startsWith", "/", "/orders/")));
        for (String[] operator : List.of(new String[]{"=", PATH}, new String[]{"equals", PATH}, new String[]{"endsWith", "42"},
                new String[]{"regex", "^/orders/[0-9]+$"}, new String[]{"pathPattern", " /orders/{id} "},
                new String[]{"pathPattern", "/**/invalid"}, new String[]{"match", "/orders/{id}"}, new String[]{"exclude", "/private/**"}, new String[]{"contains", "orders"})) {
            final RuleData rule = rule("r", 1, 0, condition("uri", operator[0], "/", operator[1]));
            rule.setMatchRestful(true);
            cache.cacheRuleData(rule);
            for (String path : List.of(PATH, "/orders/other", "/orders/42/extra", "/orders/a%2Fb;v=1", "/else")) {
                parity(sample(path, "us", "v1"), false);
            }
        }
    }

    @Test
    void samePathWithDifferentFieldsIsEvaluatedIndependently() {
        cache.cacheSelectData(selector(SELECTOR, 1, condition("req_method", "=", "/", "GET")));
        cache.cacheRuleData(rule("priority", 1, 0, condition("header", "=", "X-Region", "us"),
                condition("query", "=", "version", "v1"), condition("cookie", "=", "mode", "beta")));
        cache.cacheRuleData(rule("backup", 2, 1, condition("query", "=", "version", "v2"),
                condition("header", "=", "X-Region", "eu")));
        assertEquals("priority", parity(sample(PATH, "us", "v1"), false).rules().selectedId());
        assertEquals("backup", parity(sample(PATH, "us", "v2"), false).rules().selectedId());
        assertEquals("backup", parity(sample(PATH, "eu", "v1"), false).rules().selectedId());
        assertEquals("RULE_UNMATCHED", parity(sample(PATH, "apac", "v1"), false).decision());
        cache.cacheRuleData(rule("absent", 3, 0, condition("header", "isBlank", "missing", null)));
        assertEquals("absent", parity(sample(PATH, "apac", "v1"), false).rules().selectedId());
    }

    @Test
    void reportsSpecificitySortAndEncounterOrder() {
        final ConditionData hit = condition("uri", "=", "/", PATH);
        cache.cacheSelectData(selector("low-sort", 1, hit));
        cache.cacheSelectData(selector(SELECTOR, 5, hit, hit));
        cache.cacheSelectData(selector("late", 5, hit, hit));
        cache.cacheRuleData(rule("first", 1, 0, hit));
        cache.cacheRuleData(rule("specific", 5, 0, hit, hit));
        final RouteSample input = sample(PATH, "us", "v1");
        final RouteExplanation normal = parity(input, false);
        assertEquals("specific", normal.rules().selectedId());
        assertEquals("LOWER_SPECIFICITY", normal.selectors().candidates().get(0).outcome());
        assertEquals("LATER_ENCOUNTER", normal.selectors().candidates().get(2).outcome());
        final RouteExplanation sorted = parity(input, true);
        assertEquals("low-sort", sorted.selectors().selectedId());
        assertEquals("LATER_SORT", sorted.selectors().candidates().get(1).outcome());
        assertEquals("NO_RULE", sorted.decision());
    }

    @Test
    void disabledDefaultAndFullFlowFollowTheRealPlugin() {
        final RouteSample input = sample(PATH, "us", "v1");
        assertEquals("NO_SELECTOR", parity(input, false).decision());
        final SelectorData selector = selector(SELECTOR, 1);
        cache.cacheSelectData(selector);
        assertEquals("SELECTOR_UNMATCHED", parity(input, false).decision());
        selector.setType(SelectorTypeEnum.FULL_FLOW.getCode());
        selector.setContinued(false);
        assertEquals(Constants.DEFAULT_RULE, parity(input, false).rules().selectedId());
        selector.setContinued(true);
        cache.cacheRuleData(rule("disabled", 3, 0).setEnabled(false));
        assertEquals("FULL_FLOW_NO_ENABLED_RULE", parity(input, false).decision());
        cache.cacheRuleData(rule("first", 1, 0));
        cache.cacheRuleData(rule("last", 2, 0, condition("post", "=", "body", "private")));
        assertEquals("last", parity(input, true).rules().selectedId());
        selector.setEnabled(false);
        assertEquals("SELECTOR_UNMATCHED", parity(input, false).decision());
        cache.obtainPluginData(PLUGIN).setEnabled(false);
        assertEquals("PLUGIN_DISABLED", parity(input, false).decision());
        cache.removePluginDataByPluginName(PLUGIN);
        assertEquals("NO_PLUGIN_DATA", parity(input, false).decision());
    }

    @Test
    void unknownCandidatesCannotSilentlyChooseAFallback() {
        final ConditionData custom = condition("post", "custom", "hidden", "private");
        cache.cacheSelectData(selector(SELECTOR, 1, condition("uri", "match", "/", "/**")));
        cache.cacheRuleData(rule("opaque", 1, 0, custom));
        cache.cacheRuleData(rule("fallback", 2, 0, condition("uri", "=", "/", PATH)));
        final RouteExplanation unknown = RouteExplainer.explain(sample(PATH, "us", "v1"), false);
        assertEquals("UNKNOWN", unknown.decision());
        assertNull(unknown.rules().selectedId());
        assertFalse(unknown.toString().contains("private"));
        assertFalse(unknown.toString().contains("custom"));
        cache.cacheRuleData(rule("opaque", 1, 0, condition("uri", "=", "/", "/other"), custom));
        final RouteExplanation skipped = parity(sample(PATH, "us", "v1"), false);
        assertEquals(RouteExplanation.Result.SKIPPED, skipped.rules().candidates().get(0).conditions().get(1).result());
        assertEquals("fallback", skipped.rules().selectedId());
    }

    @Test
    void doesNotTouchMatchCachesExtensionsOrRegisteredObservers() {
        cache.cacheSelectData(selector(SELECTOR, 1, condition("uri", "match", "/", "/orders/**")));
        cache.cacheRuleData(rule("r", 1, 0, condition("uri", "pathPattern", "/", "/orders/{id}")));
        final List<RuleData> before = cache.obtainRuleData(SELECTOR);
        try (MockedStatic<MatchDataCache> matches = mockStatic(MatchDataCache.class);
             MockedStatic<PredicateJudgeFactory> predicates = mockStatic(PredicateJudgeFactory.class);
             MockedStatic<LoadBalancerFactory> balancers = mockStatic(LoadBalancerFactory.class);
             MockedStatic<UpstreamCircuitBreaker> breakers = mockStatic(UpstreamCircuitBreaker.class);
             MockedStatic<PathMatchUtils> patterns = mockStatic(PathMatchUtils.class)) {
            assertEquals("SELECTED", RouteExplainer.explain(sample(PATH, "us", "v1"), false).decision());
            matches.verifyNoInteractions();
            predicates.verifyNoInteractions();
            patterns.verifyNoInteractions();
            balancers.verifyNoInteractions();
            breakers.verifyNoInteractions();
            assertSame(before, cache.obtainRuleData(SELECTOR));
            assertTrue(events.isEmpty());
        }
    }

    @Test
    void refusesForeignScopeOrExcessiveWorkWithoutPartialWinners() {
        final RouteSample input = sample(PATH, "us", "v1");
        final ConditionData hit = condition("uri", "=", "/", PATH);
        cache.cacheSelectData(selector(SELECTOR, 0, hit));
        cache.cacheRuleData(rule("foreign", 1, 0, hit).setNamespaceId("another"));
        final RouteExplanation mismatch = RouteExplainer.explain(input, false);
        assertEquals("SCOPE_MISMATCH", mismatch.decision());
        assertTrue(mismatch.selectors().candidates().isEmpty());
        assertFalse(mismatch.toString().contains("foreign"));
        for (int i = 1; i <= 64; i++) {
            cache.cacheSelectData(selector("s" + i, i, hit));
        }
        assertEquals("LIMIT_EXCEEDED", RouteExplainer.explain(input, false).decision());
    }

    @Test
    void discardsAReportIfTheInspectedBucketIsReplaced() {
        final List<SelectorData> first = List.of(selector(SELECTOR, 1, condition("uri", "=", "/", PATH)));
        final BaseDataCache changing = mock(BaseDataCache.class);
        when(changing.obtainPluginData(PLUGIN)).thenReturn(cache.obtainPluginData(PLUGIN));
        when(changing.obtainSelectorSnapshot(PLUGIN)).thenReturn(SelectorSnapshot.of(first), SelectorSnapshot.of(first));
        try (MockedStatic<BaseDataCache> buckets = mockStatic(BaseDataCache.class)) {
            buckets.when(BaseDataCache::getInstance).thenReturn(changing);
            final RouteExplanation report = RouteExplainer.explain(sample(PATH, "us", "v1"), false);
            assertEquals("CONFIG_CHANGED", report.decision());
            assertNull(report.selectors().selectedId());
        }
    }

    @Test
    void readsThePublishedSnapshotAndRejectsConcurrentGenerationsWithoutWarmingIndexes() {
        final SelectorData selected = selector(SELECTOR, 1, condition("uri", "=", "/", PATH));
        selected.setContinued(false);
        final SelectorSnapshot snapshot = SelectorSnapshot.of(List.of(selected));
        final BaseDataCache changing = mock(BaseDataCache.class);
        when(changing.obtainPluginData(PLUGIN)).thenReturn(cache.obtainPluginData(PLUGIN));
        when(changing.obtainSelectorSnapshot(PLUGIN)).thenReturn(snapshot);
        when(changing.getVersion()).thenReturn(1L, 1L, 1L, 2L);
        final RouteSample input = sample(PATH, "us", "v1");
        try (MockedStatic<BaseDataCache> buckets = mockStatic(BaseDataCache.class)) {
            buckets.when(BaseDataCache::getInstance).thenReturn(changing);
            assertEquals(SELECTOR, RouteExplainer.explain(input, false).selectors().selectedId());
            final RouteExplanation report = RouteExplainer.explain(input, false);
            assertEquals("CONFIG_CHANGED", report.decision());
            assertTrue(report.selectors().candidates().isEmpty());
            assertFalse(snapshot.isIndexBuilt());
        }
    }

    @Test
    void withholdsBothStagesIfTheRulesAreReplacedAfterSelection() {
        final ConditionData hit = condition("uri", "=", "/", PATH);
        final SelectorSnapshot snapshot = SelectorSnapshot.of(List.of(selector(SELECTOR, 1, hit)));
        final BaseDataCache changing = mock(BaseDataCache.class);
        when(changing.obtainPluginData(PLUGIN)).thenReturn(cache.obtainPluginData(PLUGIN));
        when(changing.obtainSelectorSnapshot(PLUGIN)).thenReturn(snapshot);
        when(changing.obtainRuleData(SELECTOR)).thenReturn(List.of(rule("old", 1, 0, hit))).thenReturn(List.of(rule("new", 1, 0, hit)));
        try (MockedStatic<BaseDataCache> buckets = mockStatic(BaseDataCache.class)) {
            buckets.when(BaseDataCache::getInstance).thenReturn(changing);
            final RouteExplanation report = RouteExplainer.explain(sample(PATH, "us", "v1"), false);
            assertEquals("CONFIG_CHANGED", report.decision());
            assertTrue(report.selectors().candidates().isEmpty());
            assertTrue(report.rules().candidates().isEmpty());
        }
    }

    @Test
    void disabledSelectorDoesNotNeedAnEvaluableType() {
        final SelectorData disabled = selector("disabled", 0);
        disabled.setEnabled(false);
        disabled.setType(null);
        cache.cacheSelectData(disabled);
        cache.cacheSelectData(selector(SELECTOR, 1, condition("uri", "=", "/", PATH)));
        final RouteExplanation report = parity(sample(PATH, "us", "v1"), false);
        assertEquals(SELECTOR, report.selectors().selectedId());
        assertEquals("DISABLED", report.selectors().candidates().get(0).outcome());
    }

    @Test
    void invalidOrUnavailableConditionsAndExhaustedBudgetsNeverDeclareAMiss() {
        cache.cacheSelectData(selector(SELECTOR, 0, condition("uri", "match", "/", "/**")));
        final RouteSample input = sample(PATH, "us", "v1");
        for (ConditionData condition : List.of(condition("uri", "regex", "/", "["),
                condition("uri", "pathPattern", "/", "/{broken"), condition("uri", "match", "/", "/{id:[0-9]+}"),
                condition("host", "=", "host", "local"), condition("header", "=", "", "missing"))) {
            cache.cacheRuleData(rule("r", 0, 0, condition));
            assertEquals("UNKNOWN", RouteExplainer.explain(input, false).decision());
        }
        final ConditionData[] conditions = new ConditionData[256];
        java.util.Arrays.fill(conditions, condition("uri", "=", "/", PATH));
        cache.cacheRuleData(rule("r", 0, 0, conditions));
        assertEquals("LIMIT_EXCEEDED", RouteExplainer.explain(input, false).decision());
    }

    @Test
    void seededMixedSelectorsAndRulesMatchTheRuntimeInBothOrderingModes() {
        final Random random = new Random(7922L);
        final List<ConditionData> choices = List.of(condition("uri", "match", "/", "/orders/**"),
                condition("req_method", "=", "/", "GET"), condition("header", "=", "X-Region", "eu"),
                condition("query", "=", "version", "v2"), condition("cookie", "contains", "mode", "bet"),
                condition("uri", "pathPattern", "/", "/orders/{id}"), condition("header", "isBlank", "X-Missing", null),
                condition("uri", "regex", "/", "/missing/.+"), condition("query", "exclude", "version", "v1"));
        for (int trial = 0; trial < 64; trial++) {
            clearRoutes();
            for (int s = 0; s < 4; s++) {
                final SelectorData selector = selector("s" + s, random.nextInt(3), draw(random, choices));
                selector.setMatchMode(random.nextInt(2));
                selector.setEnabled(random.nextInt(5) != 0);
                cache.cacheSelectData(selector);
                for (int r = 0; r < 4; r++) {
                    cache.cacheRuleData(rule("r" + s + "-" + r, random.nextInt(3), random.nextInt(2), draw(random, choices))
                            .setSelectorId(selector.getId()).setEnabled(random.nextInt(5) != 0));
                }
            }
            final RouteSample input = sample(random.nextBoolean() ? PATH : "/missing/9", random.nextBoolean() ? "us" : "eu",
                    random.nextBoolean() ? "v1" : "v2");
            parity(input, false);
            parity(input, true);
        }
    }

    private ConditionData[] draw(final Random random, final List<ConditionData> choices) {
        final ConditionData[] conditions = new ConditionData[random.nextInt(3) + 1];
        for (int index = 0; index < conditions.length; index++) {
            conditions[index] = choices.get(random.nextInt(choices.size()));
        }
        return conditions;
    }

    private RouteExplanation parity(final RouteSample input, final boolean sortFirst) {
        events.clear();
        final RouteExplanation report = RouteExplainer.explain(input, sortFirst);
        assertTrue(events.isEmpty());
        final AbstractShenyuPlugin plugin = new FixturePlugin();
        final ShenyuConfig config = new ShenyuConfig();
        config.getSelectorMatchCache().getCache().setEnabled(false);
        config.getRuleMatchCache().getCache().setEnabled(false);
        ReflectionTestUtils.setField(plugin, "selectorMatchConfig", config.getSelectorMatchCache());
        ReflectionTestUtils.setField(plugin, "ruleMatchConfig", config.getRuleMatchCache());
        ReflectionTestUtils.setField(plugin, "matchSortFirst", sortFirst);
        final URI uri = URI.create(input.effectivePath() + "?version=" + input.query().get("version"));
        final MockServerHttpRequest request = MockServerHttpRequest.method(HttpMethod.valueOf(input.method()), uri)
                .header("X-Region", input.headers().get("X-Region")).cookie(new HttpCookie("mode", "beta")).build();
        plugin.execute(MockServerWebExchange.from(request), exchange -> Mono.empty()).block();
        assertEquals(1, events.size());
        final SelectorRuleMatchObservation actual = events.get(0);
        assertEquals(actual.getDecision().name(), report.decision(), input.effectivePath());
        assertEquals(actual.getSelectorId(), report.selectors().selectedId());
        assertEquals(actual.getRuleId(), report.rules().selectedId());
        return report;
    }

    private RouteSample sample(final String path, final String region, final String version) {
        return new RouteSample(NS, PLUGIN, "GET", path, Map.of("x-region", region), Map.of("version", version), Map.of("mode", "beta"));
    }

    private SelectorData selector(final String id, final int sort, final ConditionData... conditions) {
        return SelectorData.builder().id(id).pluginName(PLUGIN).namespaceId(NS).enabled(true).logged(false).continued(true)
                .type(SelectorTypeEnum.CUSTOM_FLOW.getCode()).matchMode(0).sort(sort).conditionList(List.of(conditions)).build();
    }

    private RuleData rule(final String id, final int sort, final int mode, final ConditionData... conditions) {
        return RuleData.builder().id(id).pluginName(PLUGIN).namespaceId(NS).selectorId(SELECTOR).enabled(true).logged(false)
                .matchMode(mode).sort(sort).conditionDataList(List.of(conditions)).build();
    }

    private ConditionData condition(final String type, final String operator, final String name, final String value) {
        final ConditionData data = new ConditionData();
        data.setParamType(type);
        data.setOperator(operator);
        data.setParamName(name);
        data.setParamValue(value);
        return data;
    }

    private static final class FixturePlugin extends AbstractShenyuPlugin {

        @Override
        public String named() {
            return PLUGIN;
        }

        @Override
        public int getOrder() {
            return 0;
        }

        @Override
        protected Mono<Void> doExecute(final ServerWebExchange exchange, final ShenyuPluginChain chain,
                                       final SelectorData selector, final RuleData rule) {
            return Mono.empty();
        }
    }
}
