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

import org.apache.commons.lang3.StringUtils;
import org.apache.shenyu.common.constant.Constants;
import org.apache.shenyu.common.dto.BaseData;
import org.apache.shenyu.common.dto.ConditionData;
import org.apache.shenyu.common.dto.PluginData;
import org.apache.shenyu.common.dto.RuleData;
import org.apache.shenyu.common.dto.SelectorData;
import org.apache.shenyu.common.enums.MatchModeEnum;
import org.apache.shenyu.common.enums.SelectorTypeEnum;
import org.apache.shenyu.plugin.base.RouteExplanation.Candidate;
import org.apache.shenyu.plugin.base.RouteExplanation.Check;
import org.apache.shenyu.plugin.base.RouteExplanation.Result;
import org.apache.shenyu.plugin.base.RouteExplanation.Stage;
import org.apache.shenyu.plugin.base.cache.BaseDataCache;
import org.apache.shenyu.plugin.base.cache.SelectorSnapshot;
import org.apache.shenyu.plugin.base.match.SelectorRuleMatchObservation.Decision;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Read-only, single-plugin inspection of local configuration. Never calls a plugin or match cache.
 */
public final class RouteExplainer {

    private static final int MAX_CANDIDATES_PER_STAGE = 64;

    private static final int MAX_CONDITIONS = 256;

    private static final String UNKNOWN = "UNKNOWN";

    private static final String MATCHED = "MATCHED";

    private static final String MISSED = "MISSED";

    private static final String DISABLED = "DISABLED";

    private static final String FULL = "FULL_FLOW";

    private static final Stage EMPTY = new Stage(null, List.of());

    private final BaseDataCache cache = BaseDataCache.getInstance();

    private final RouteSample sample;

    private final RouteConditions evaluator;

    private final boolean sortFirst;

    private int remaining = MAX_CONDITIONS;

    private RouteExplainer(final RouteSample sample, final boolean sortFirst) {
        this.sample = sample;
        this.evaluator = new RouteConditions(sample);
        this.sortFirst = sortFirst;
    }

    /**
     * Explain one uncached match against the selected local namespace.
     *
     * @param sample effective input at the plugin boundary
     * @param sortFirst whether the gateway prioritizes sort over specificity
     * @return a value-free report
     */
    public static RouteExplanation explain(final RouteSample sample, final boolean sortFirst) {
        return new RouteExplainer(sample, sortFirst).inspect();
    }

    private RouteExplanation inspect() {
        // Use the same published list as execute(), without building the lazy matcher index.
        final long generation = cache.getVersion();
        final PluginData plugin = cache.obtainPluginData(sample.plugin());
        final SelectorSnapshot snapshot = cache.obtainSelectorSnapshot(sample.plugin());
        try {
            final RouteExplanation report = inspectPlugin(plugin, Objects.isNull(snapshot) ? List.of() : snapshot.getSelectors());
            if (cache.obtainPluginData(sample.plugin()) != plugin || cache.obtainSelectorSnapshot(sample.plugin()) != snapshot
                    || cache.getVersion() != generation) {
                return unavailable("CONFIG_CHANGED");
            }
            return report;
        } catch (InspectionStopped stopped) {
            return unavailable(stopped.getMessage());
        }
    }

    private RouteExplanation inspectPlugin(final PluginData plugin, final List<SelectorData> selectors) {
        if (Objects.isNull(plugin)) {
            return unavailable(Decision.NO_PLUGIN_DATA.name());
        }
        requireScope(plugin, plugin.getName());
        if (!plugin.getEnabled()) {
            return new RouteExplanation(Decision.PLUGIN_DISABLED.name(), plugin.getSort(), EMPTY, EMPTY);
        }
        if (selectors.isEmpty()) {
            return new RouteExplanation(Decision.NO_SELECTOR.name(), plugin.getSort(), EMPTY, EMPTY);
        }
        final List<Candidate> candidates = inspectSelectors(selectors);
        final int index = winner(selectors, candidates);
        final Stage stage = stage(candidates, index, false);
        if (index < 0) {
            return new RouteExplanation(miss(candidates, Decision.SELECTOR_UNMATCHED), plugin.getSort(), stage, EMPTY);
        }
        final SelectorData selector = selectors.get(index);
        if (Boolean.FALSE.equals(selector.getContinued())) {
            return new RouteExplanation(Decision.SELECTOR_NOT_CONTINUED.name(), plugin.getSort(), stage, new Stage(Constants.DEFAULT_RULE, List.of()));
        }
        if (Objects.isNull(selector.getContinued())) {
            throw new InspectionStopped(UNKNOWN);
        }
        return inspectRules(plugin, selector, stage);
    }

    private List<Candidate> inspectSelectors(final List<SelectorData> selectors) {
        limit(selectors.size());
        final List<Candidate> candidates = new ArrayList<>();
        for (SelectorData selector : selectors) {
            requireScope(selector, selector.getPluginName());
            final boolean full = Objects.equals(selector.getType(), SelectorTypeEnum.FULL_FLOW.getCode());
            if (selector.getEnabled() && !full && !Objects.equals(selector.getType(), SelectorTypeEnum.CUSTOM_FLOW.getCode())) {
                throw new InspectionStopped(UNKNOWN);
            }
            candidates.add(candidate(selector, selector.getMatchMode(), selector.getConditionList(), full));
        }
        return candidates;
    }

    private RouteExplanation inspectRules(final PluginData plugin, final SelectorData selector, final Stage selectors) {
        final List<RuleData> rules = cache.obtainRuleData(selector.getId());
        final RouteExplanation result;
        if (Objects.isNull(rules) || rules.isEmpty()) {
            result = new RouteExplanation(Decision.NO_RULE.name(), plugin.getSort(), selectors, EMPTY);
        } else {
            limit(rules.size());
            final boolean full = selector.getType() == SelectorTypeEnum.FULL_FLOW.getCode();
            final List<Candidate> candidates = new ArrayList<>();
            for (RuleData rule : rules) {
                requireScope(rule, rule.getPluginName());
                if (!selector.getId().equals(rule.getSelectorId())) {
                    throw new InspectionStopped(UNKNOWN);
                }
                candidates.add(candidate(rule, rule.getMatchMode(), rule.getConditionDataList(), full));
            }
            final int index = full ? lastEnabled(rules) : winner(rules, candidates);
            final String decision = ruleDecision(full, index, candidates);
            result = new RouteExplanation(decision, plugin.getSort(), selectors, stage(candidates, index, full));
        }
        return cache.obtainRuleData(selector.getId()) == rules ? result : unavailable("CONFIG_CHANGED");
    }

    private String ruleDecision(final boolean full, final int index, final List<Candidate> candidates) {
        if (full) {
            return (index < 0 ? Decision.FULL_FLOW_NO_ENABLED_RULE : Decision.FULL_FLOW_RULE).name();
        }
        return index < 0 ? miss(candidates, Decision.RULE_UNMATCHED) : Decision.SELECTED.name();
    }

    private String miss(final List<Candidate> candidates, final Decision noMatch) {
        return candidates.stream().anyMatch(candidate -> UNKNOWN.equals(candidate.outcome())) ? UNKNOWN : noMatch.name();
    }

    private int lastEnabled(final List<RuleData> rules) {
        final RuleData last = AbstractShenyuPlugin.lastEnabledRule(rules);
        for (int index = rules.size() - 1; index >= 0; index--) {
            if (rules.get(index) == last) {
                return index;
            }
        }
        return -1;
    }

    private Candidate candidate(final BaseData data, final Integer mode, final List<ConditionData> conditions, final boolean full) {
        final int specificity = AbstractShenyuPlugin.specificity(mode, conditions);
        final String strategy = full ? FULL : MatchModeEnum.getMatchModeByCode(Objects.requireNonNullElse(mode, MatchModeEnum.AND.getCode()));
        if (!data.getEnabled() || full) {
            return new Candidate(data.getId(), data.getSort(), specificity, strategy, data.getEnabled() ? MATCHED : DISABLED, List.of());
        }
        if (data instanceof SelectorData && (Objects.isNull(conditions) || conditions.isEmpty())) {
            return new Candidate(data.getId(), data.getSort(), specificity, strategy, MISSED, List.of());
        }
        if (Objects.isNull(mode) || Objects.isNull(conditions)) {
            throw new InspectionStopped(UNKNOWN);
        }
        reserveChecks(conditions.size());
        final List<Check> checks = new ArrayList<>();
        final boolean and = !MatchModeEnum.match(mode, MatchModeEnum.OR);
        final String result = evaluate(conditions, checks, and);
        return new Candidate(data.getId(), data.getSort(), specificity, strategy, result, List.copyOf(checks));
    }

    private void reserveChecks(final int count) {
        if (count > remaining) {
            throw new InspectionStopped("LIMIT_EXCEEDED");
        }
        remaining -= count;
    }

    private String evaluate(final List<ConditionData> conditions, final List<Check> checks, final boolean and) {
        String outcome = null;
        for (ConditionData condition : conditions) {
            if (Objects.isNull(condition)) {
                throw new InspectionStopped(UNKNOWN);
            }
            final Check check = evaluator.check(checks.size(), condition, Objects.nonNull(outcome));
            checks.add(check);
            if (Objects.nonNull(outcome)) {
                continue;
            }
            if (check.result() != Result.MATCH && check.result() != Result.MISS) {
                outcome = UNKNOWN;
            } else if ((check.result() == Result.MATCH) != and) {
                outcome = and ? MISSED : MATCHED;
            }
        }
        return Objects.requireNonNullElse(outcome, and ? MATCHED : MISSED);
    }

    private int winner(final List<? extends BaseData> data, final List<Candidate> candidates) {
        int best = -1;
        for (int index = 0; index < candidates.size(); index++) {
            final Candidate candidate = candidates.get(index);
            if (UNKNOWN.equals(candidate.outcome())) {
                return -1;
            }
            if (MATCHED.equals(candidate.outcome()) && (best < 0 || AbstractShenyuPlugin.outranks(
                    sortFirst, data.get(index), candidate.specificity(), data.get(best), candidates.get(best).specificity()))) {
                best = index;
            }
        }
        return best;
    }

    private Stage stage(final List<Candidate> candidates, final int index, final boolean full) {
        if (index < 0) {
            return new Stage(null, List.copyOf(candidates));
        }
        final Candidate winner = candidates.get(index);
        final List<Candidate> report = new ArrayList<>();
        for (Candidate item : candidates) {
            if (!MATCHED.equals(item.outcome())) {
                report.add(item);
                continue;
            }
            final String reason = item == winner ? "WINNER" : lostTo(item, winner, full);
            report.add(new Candidate(item.id(), item.sort(), item.specificity(), item.mode(), reason, item.conditions()));
        }
        return new Stage(winner.id(), List.copyOf(report));
    }

    private String lostTo(final Candidate item, final Candidate winner, final boolean full) {
        if (full) {
            return "EARLIER_FULL_FLOW_RULE";
        }
        if (sortFirst && !Objects.equals(item.sort(), winner.sort())) {
            return "LATER_SORT";
        }
        if (item.specificity() != winner.specificity()) {
            return "LOWER_SPECIFICITY";
        }
        return Objects.equals(item.sort(), winner.sort()) ? "LATER_ENCOUNTER" : "LATER_SORT";
    }

    private void requireScope(final BaseData data, final String plugin) {
        final String namespace = StringUtils.defaultIfBlank(data.getNamespaceId(), Constants.SYS_DEFAULT_NAMESPACE_ID);
        if (!sample.namespace().equals(namespace) || !sample.plugin().equals(plugin)) {
            throw new InspectionStopped("SCOPE_MISMATCH");
        }
        if (Objects.isNull(data.getEnabled())) {
            throw new InspectionStopped(UNKNOWN);
        }
        if (!(data instanceof PluginData) && (!RouteSample.identifier(data.getId()) || data.getEnabled() && Objects.isNull(data.getSort()))) {
            throw new InspectionStopped(UNKNOWN);
        }
    }

    private void limit(final int count) {
        if (count > MAX_CANDIDATES_PER_STAGE) {
            throw new InspectionStopped("LIMIT_EXCEEDED");
        }
    }

    private RouteExplanation unavailable(final String reason) {
        return new RouteExplanation(reason, null, EMPTY, EMPTY);
    }

    private static final class InspectionStopped extends RuntimeException {

        private static final long serialVersionUID = 1L;

        private InspectionStopped(final String reason) {
            super(reason);
        }
    }
}
