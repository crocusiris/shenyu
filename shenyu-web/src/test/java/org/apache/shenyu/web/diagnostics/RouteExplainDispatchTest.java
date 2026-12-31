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

package org.apache.shenyu.web.diagnostics;

import org.apache.shenyu.common.config.ShenyuConfig;
import org.apache.shenyu.common.dto.ConditionData;
import org.apache.shenyu.common.dto.PluginData;
import org.apache.shenyu.common.dto.RuleData;
import org.apache.shenyu.common.dto.SelectorData;
import org.apache.shenyu.common.enums.MatchModeEnum;
import org.apache.shenyu.common.enums.SelectorTypeEnum;
import org.apache.shenyu.plugin.api.ShenyuPlugin;
import org.apache.shenyu.plugin.api.ShenyuPluginChain;
import org.apache.shenyu.plugin.base.cache.BaseDataCache;
import org.apache.shenyu.web.filter.HealthFilter;
import org.apache.shenyu.web.handler.ShenyuWebHandler;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.http.MediaType;
import org.springframework.http.server.reactive.ReactorHttpHandlerAdapter;
import org.springframework.test.web.reactive.server.WebTestClient;
import org.springframework.web.reactive.DispatcherHandler;
import org.springframework.web.reactive.config.DelegatingWebFluxConfiguration;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.WebFilter;
import org.springframework.web.server.adapter.WebHttpHandlerBuilder;
import reactor.core.publisher.Mono;
import reactor.netty.DisposableServer;
import reactor.netty.http.client.HttpClient;
import reactor.netty.http.server.HttpServer;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** A real control request must reach the upstream and management samples must stay on the gateway. */
@Isolated("Publishes a synthetic route in the shared plugin configuration cache")
final class RouteExplainDispatchTest {

    private static final String LOOPBACK = "127.0.0.1";

    private static final String URL = "/actuator/diagnostics/route-explain";

    private static final String SAMPLE = """
            {"namespace":"orders-dev","plugin":"testUnavailablePlugin","method":"GET","effectivePath":"/orders/42"}
            """;

    private static final Duration WAIT = Duration.ofSeconds(5);

    @BeforeEach
    void configureRoute() {
        final BaseDataCache cache = BaseDataCache.getInstance();
        cache.cachePluginData(PluginData.builder().namespaceId("orders-dev").name("loopback").enabled(true).build());
        cache.cacheSelectData(SelectorData.builder().namespaceId("orders-dev").pluginName("loopback").id("loopback-orders")
                .type(SelectorTypeEnum.CUSTOM_FLOW.getCode()).enabled(true).continued(true).matchMode(MatchModeEnum.AND.getCode()).sort(1)
                .conditionList(List.of(condition("uri", "/orders/42"))).build());
        cache.cacheRuleData(RuleData.builder().namespaceId("orders-dev").pluginName("loopback").selectorId("loopback-orders")
                .id("orders-get").enabled(true).matchMode(MatchModeEnum.AND.getCode()).sort(1)
                .conditionDataList(List.of(condition("req_method", "GET"))).build());
    }

    private ConditionData condition(final String source, final String expected) {
        final ConditionData condition = new ConditionData();
        condition.setParamType(source);
        condition.setParamName("");
        condition.setOperator("=");
        condition.setParamValue(expected);
        return condition;
    }

    @AfterEach
    void cleanRoute() {
        final BaseDataCache cache = BaseDataCache.getInstance();
        cache.removeRuleDataBySelectorId("loopback-orders");
        cache.removeSelectDataByPluginName("loopback");
        cache.removePluginDataByPluginName("loopback");
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void diagnosticsStayLocalWithOrWithoutHealthFilter(final boolean healthEnabled) {
        final ShenyuConfig config = new ShenyuConfig();
        config.setNamespace("orders-dev");
        new ApplicationContextRunner().withUserConfiguration(DelegatingWebFluxConfiguration.class, RouteExplainEndpoint.class)
                .withBean(ConfigLifecycleEvidence.class)
                .withBean(ShenyuConfig.class, () -> config)
                .withPropertyValues("shenyu.diagnostics.enabled=true", "shenyu.diagnostics.route-explain.enabled=true",
                        "shenyu.diagnostics.route-explain.principal=operator")
                .run(context -> {
                    final AtomicInteger calls = new AtomicInteger();
                    final DisposableServer upstream = HttpServer.create().host(LOOPBACK).port(0).handle((request, response) -> {
                        calls.incrementAndGet();
                        return response.send();
                    }).bindNow(WAIT);
                    try {
                        final AtomicBoolean authenticated = new AtomicBoolean();
                        final ShenyuWebHandler handler = new ShenyuWebHandler(List.of(forwardTo(upstream.port())), null, config);
                        final WebHttpHandlerBuilder builder = WebHttpHandlerBuilder.webHandler(handler)
                                .filter((exchange, chain) -> chain.filter(authenticated.get()
                                        ? exchange.mutate().principal(Mono.just(() -> "operator")).build() : exchange));
                        if (healthEnabled) {
                            builder.filter(new HealthFilter(context.getBean(DispatcherHandler.class), List.of("/actuator")));
                        }
                        builder.filter(context.getBean("routeExplainLocalDispatch", WebFilter.class));
                        verifyDispatch(builder, authenticated, calls);
                    } finally {
                        upstream.disposeNow(WAIT);
                    }
                });
    }

    private void verifyDispatch(final WebHttpHandlerBuilder builder, final AtomicBoolean authenticated, final AtomicInteger calls) {
        final DisposableServer gateway = HttpServer.create().host(LOOPBACK).port(0)
                .handle(new ReactorHttpHandlerAdapter(builder.build())).bindNow(WAIT);
        try {
            final WebTestClient client = WebTestClient.bindToServer().baseUrl("http://" + LOOPBACK + ":" + gateway.port()).responseTimeout(WAIT).build();
            client.get().uri("/orders/42").exchange().expectStatus().isOk();
            assertEquals(1, calls.get());
            client.post().uri(URL).contentType(MediaType.APPLICATION_JSON).bodyValue(SAMPLE).exchange().expectStatus().isForbidden();
            authenticated.set(true);
            client.post().uri(URL).contentType(MediaType.APPLICATION_JSON).bodyValue(SAMPLE).exchange()
                    .expectStatus().isOk().expectBody().jsonPath("$.match.decision").isEqualTo("NO_PLUGIN_DATA");
            client.post().uri(URL).contentType(MediaType.APPLICATION_JSON).bodyValue(SAMPLE.replace("testUnavailablePlugin", "loopback"))
                    .exchange().expectStatus().isOk().expectBody()
                    .jsonPath("$.match.decision").isEqualTo("SELECTED")
                    .jsonPath("$.match.selectors.selectedId").isEqualTo("loopback-orders")
                    .jsonPath("$.match.rules.selectedId").isEqualTo("orders-get");
            client.post().uri(URL).contentType(MediaType.APPLICATION_JSON).bodyValue("{").exchange().expectStatus().isBadRequest();
            assertEquals(1, calls.get());
        } finally {
            gateway.disposeNow(WAIT);
        }
    }

    private ShenyuPlugin forwardTo(final int port) {
        return new ShenyuPlugin() {

            @Override
            public Mono<Void> execute(final ServerWebExchange exchange, final ShenyuPluginChain chain) {
                return HttpClient.create().host(LOOPBACK).port(port).get().uri(exchange.getRequest().getURI().getRawPath())
                        .responseSingle((response, body) -> body.then());
            }

            @Override
            public int getOrder() {
                return 1;
            }

            @Override
            public String named() {
                return "loopback";
            }
        };
    }
}
