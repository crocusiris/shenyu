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

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import io.netty.buffer.PooledByteBufAllocator;
import org.apache.shenyu.common.config.ShenyuConfig;
import org.apache.shenyu.common.dto.ConditionData;
import org.apache.shenyu.common.dto.PluginData;
import org.apache.shenyu.common.dto.SelectorData;
import org.apache.shenyu.common.enums.SelectorTypeEnum;
import org.apache.shenyu.plugin.base.cache.BaseDataCache;
import org.apache.shenyu.web.filter.HealthFilter;
import org.apache.shenyu.web.handler.ShenyuWebHandler;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.ComponentScan;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DefaultDataBufferFactory;
import org.springframework.core.io.buffer.NettyDataBuffer;
import org.springframework.core.io.buffer.NettyDataBufferFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import org.springframework.test.web.reactive.server.WebTestClient;
import org.springframework.web.reactive.DispatcherHandler;
import org.springframework.web.reactive.config.DelegatingWebFluxConfiguration;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.WebFilterChain;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Isolated("Uses the shared plugin configuration cache")
final class RouteExplainEndpointTest {

    private static final String URL = "/actuator/diagnostics/route-explain";

    private static final String NS = "orders-dev";

    private static final String USER = "operator";

    private static final String ENABLED = "shenyu.diagnostics.enabled=true";

    private static final String EXPLAIN = "shenyu.diagnostics.route-explain.enabled=true";

    private static final String REQUEST = """
            {"namespace":"orders-dev","plugin":"divide","method":"GET","effectivePath":"/internal/private-path",
             "headers":{"X-Team":"private-team"},"query":{"order":"private-order"},"cookies":{"mode":"private-cookie"}}
            """;

    private final ShenyuConfig config = new ShenyuConfig();

    private final ConfigLifecycleEvidence recorder = new ConfigLifecycleEvidence();

    private final RouteExplainEndpoint endpoint = new RouteExplainEndpoint(config, USER, recorder, "");

    @BeforeEach
    void setUp() {
        config.setNamespace(NS);
        config.setMatchSortFirst(true);
        final ConditionData condition = new ConditionData();
        condition.setParamType("header");
        condition.setParamName("X-Team");
        condition.setOperator("=");
        condition.setParamValue("private-team");
        final BaseDataCache cache = BaseDataCache.getInstance();
        cache.cachePluginData(PluginData.builder().namespaceId(NS).id("plugin").name("divide").enabled(true).sort(9)
                .config("private-config").build());
        cache.cacheSelectData(SelectorData.builder().id("chosen").namespaceId(NS).pluginName("divide").sort(1)
                .type(SelectorTypeEnum.CUSTOM_FLOW.getCode()).enabled(true).continued(false).matchMode(0)
                .handle("private-handle").conditionList(List.of(condition)).build());
    }

    @AfterEach
    void clean() {
        recorder.close();
        BaseDataCache.getInstance().removeSelectDataByPluginName("divide");
        BaseDataCache.getInstance().removePluginDataByPluginName("divide");
    }

    @Test
    void requiresBothOptInsAndTheConfiguredPrincipal() {
        final ApplicationContextRunner runner = new ApplicationContextRunner().withUserConfiguration(ScanDiagnostics.class)
                .withBean(ShenyuConfig.class, () -> config)
                .withBean(ShenyuWebHandler.class, () -> new ShenyuWebHandler(List.of(), null, config));
        runner.run(context -> {
            assertTrue(context.getBeansOfType(RouteExplainEndpoint.class).isEmpty());
            assertFalse(context.containsBean("routeExplainLocalDispatch"));
        });
        runner.withPropertyValues(ENABLED).run(context -> assertTrue(context.getBeansOfType(RouteExplainEndpoint.class).isEmpty()));
        runner.withPropertyValues(EXPLAIN).run(context -> {
            assertTrue(context.getBeansOfType(RouteExplainEndpoint.class).isEmpty());
            assertFalse(context.containsBean("routeExplainLocalDispatch"));
        });
        runner.withPropertyValues(ENABLED, EXPLAIN).run(context ->
                assertEquals(HttpStatus.FORBIDDEN, invoke(context.getBean(RouteExplainEndpoint.class), USER, REQUEST).getStatusCode()));
        runner.withPropertyValues(ENABLED, EXPLAIN, "shenyu.diagnostics.route-explain.principal=operator").run(context -> {
            assertTrue(context.containsBean("routeExplainLocalDispatch"));
            final JsonObject report = readReport(context.getBean(RouteExplainEndpoint.class), REQUEST);
            assertEquals(context.getBean(ConfigLifecycleEvidence.class).bootId(), report.get("diagnosticsBootId").getAsString());
        });
    }

    @Test
    void rejectsAnonymousOtherPrincipalsAndRemoteNamespaces() {
        assertEquals(HttpStatus.FORBIDDEN, invoke(endpoint, null, REQUEST).getStatusCode());
        assertEquals(HttpStatus.FORBIDDEN, invoke(endpoint, "guest", REQUEST).getStatusCode());
        assertEquals(HttpStatus.FORBIDDEN, invoke(endpoint, USER, REQUEST.replace(NS, "foreign")).getStatusCode());
    }

    @Test
    void gatewayHealthFilterDispatchesTheDiagnosticLocally() {
        new ApplicationContextRunner()
                .withUserConfiguration(DelegatingWebFluxConfiguration.class, RouteExplainEndpoint.class)
                .withBean(ConfigLifecycleEvidence.class)
                .withBean(ShenyuConfig.class, () -> config)
                .withPropertyValues(ENABLED, EXPLAIN, "shenyu.diagnostics.route-explain.principal=operator")
                .run(context -> {
                    final HealthFilter filter = new HealthFilter(context.getBean(DispatcherHandler.class), List.of("/actuator"));
                    final AtomicInteger gatewayCalls = new AtomicInteger();
                    final WebFilterChain gateway = exchange -> Mono.fromRunnable(gatewayCalls::incrementAndGet);
                    final MockServerWebExchange allowed = MockServerWebExchange.builder(MockServerHttpRequest.post(URL)
                            .contentType(MediaType.APPLICATION_JSON).body(REQUEST)).principal(() -> USER).build();
                    filter.filter(allowed, gateway).block(Duration.ofSeconds(5));
                    assertEquals(HttpStatus.OK, allowed.getResponse().getStatusCode());
                    assertTrue(allowed.getResponse().getBodyAsString().block(Duration.ofSeconds(5)).contains("SELECTOR_NOT_CONTINUED"));

                    final MockServerWebExchange anonymous = MockServerWebExchange.from(MockServerHttpRequest.post(URL)
                            .contentType(MediaType.APPLICATION_JSON).body(REQUEST));
                    filter.filter(anonymous, gateway).block(Duration.ofSeconds(5));
                    assertEquals(HttpStatus.FORBIDDEN, anonymous.getResponse().getStatusCode());
                    assertEquals(0, gatewayCalls.get());

                    filter.filter(MockServerWebExchange.from(MockServerHttpRequest.get("/orders/42")), gateway).block(Duration.ofSeconds(5));
                    assertEquals(1, gatewayCalls.get());
                });
    }

    @Test
    void webFluxMappingReportsOnlyLocalEvidenceAndNoSampleValues() {
        final WebTestClient client = WebTestClient.bindToController(endpoint)
                .webFilter((exchange, chain) -> chain.filter(exchange.mutate().principal(Mono.just(() -> USER)).build())).build();
        final byte[] body = client.post().uri(URL).contentType(MediaType.APPLICATION_JSON).bodyValue(REQUEST).exchange()
                .expectStatus().isOk().expectHeader().valueEquals("Cache-Control", "no-store")
                .expectBody().returnResult().getResponseBody();
        assertNotNull(body);
        assertTrue(body.length < 65536);
        final String text = new String(body, StandardCharsets.UTF_8);
        assertFalse(text.contains("private-"));
        assertFalse(text.contains("X-Team"));
        final JsonObject report = JsonParser.parseString(text).getAsJsonObject();
        assertEquals(NS, report.get("namespace").getAsString());
        assertEquals("LOCAL_BASE_DATA_CACHE", report.get("source").getAsString());
        assertTrue(report.get("bootTimeEpochMs").getAsLong() > 0);
        assertTrue(report.get("observedAtEpochMs").getAsLong() >= report.get("bootTimeEpochMs").getAsLong());
        assertTrue(report.get("observationAgeMs").getAsLong() >= 0);
        assertEquals("UNKNOWN", report.get("freshness").getAsString());
        assertTrue(report.get("relatedSections").getAsJsonArray().size() >= 3);
        assertTrue(report.get("sortFirst").getAsBoolean());
        assertFalse(report.get("atomicSnapshot").getAsBoolean());
        assertEquals("UNKNOWN", report.get("revision").getAsString());
        final JsonObject match = report.getAsJsonObject("match");
        assertEquals("SELECTOR_NOT_CONTINUED", match.get("decision").getAsString());
        assertEquals("chosen", match.getAsJsonObject("selectors").get("selectedId").getAsString());
        assertEquals("default_rule", match.getAsJsonObject("rules").get("selectedId").getAsString());
    }

    @Test
    void neverImportsManagementHeadersIntoTheSample() {
        final String body = REQUEST.replace("\"X-Team\":\"private-team\"", "");
        final ResponseEntity<byte[]> response = invoke(endpoint, USER, body);
        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertTrue(new String(Objects.requireNonNull(response.getBody()), StandardCharsets.UTF_8).contains("SELECTOR_UNMATCHED"));
    }

    @Test
    void rejectsMalformedUnboundedAndAmbiguousInputsWithoutEcho() {
        for (String body : List.of("", "{", "null", REQUEST + REQUEST, REQUEST.replace("GET", "bad method"),
                REQUEST.replace("\"private-team\"", "true"), REQUEST.replace("\"private-order\"", "45"),
                REQUEST.replace("/internal/private-path", "https://invalid.test/"),
                REQUEST.replace("/internal/private-path", "/a?q=1"),
                REQUEST.replace("private-order", "x".repeat(1025)),
                REQUEST.replace("private-team\"", "private-team\",\"x-team\":\"x\""),
                REQUEST.replace("private-team\"", "private-team\",\"X-Team\":\"x\""))) {
            final ResponseEntity<byte[]> result = invoke(endpoint, USER, body);
            assertEquals(HttpStatus.BAD_REQUEST, result.getStatusCode());
            assertFalse(result.hasBody());
        }
        assertEquals(HttpStatus.PAYLOAD_TOO_LARGE, invoke(endpoint, USER, "a".repeat(16385)).getStatusCode());
    }

    @Test
    void rejectsAndReleasesOneOversizedBufferWithoutContentLength() {
        final NettyDataBufferFactory factory = new NettyDataBufferFactory(PooledByteBufAllocator.DEFAULT);
        final NettyDataBuffer body = factory.allocateBuffer(16385);
        body.write(new byte[16385]);
        final ServerWebExchange exchange = MockServerWebExchange.builder(MockServerHttpRequest.post(URL).body(Mono.just(body)))
                .principal(() -> USER).build();
        assertEquals(-1, exchange.getRequest().getHeaders().getContentLength());
        final ResponseEntity<byte[]> response = endpoint.explain(exchange).block(Duration.ofSeconds(5));
        assertEquals(HttpStatus.PAYLOAD_TOO_LARGE, Objects.requireNonNull(response).getStatusCode());
        assertFalse(body.isAllocated());
    }

    @Test
    void appliesByteLimitAcrossChunksWithoutContentLength() {
        final DefaultDataBufferFactory factory = new DefaultDataBufferFactory();
        final Flux<DataBuffer> body = Flux.just(factory.wrap(new byte[8192]), factory.wrap(new byte[8193]));
        final ServerWebExchange exchange = MockServerWebExchange.from(MockServerHttpRequest.post(URL).body(body))
                .mutate().principal(Mono.just(() -> USER)).build();
        final ResponseEntity<byte[]> result = endpoint.explain(exchange).block(Duration.ofSeconds(5));
        assertEquals(HttpStatus.PAYLOAD_TOO_LARGE, Objects.requireNonNull(result).getStatusCode());
    }

    @Test
    void cancellationReleasesThePartialBodyAndStopsReading() {
        final NettyDataBufferFactory factory = new NettyDataBufferFactory(PooledByteBufAllocator.DEFAULT);
        final NettyDataBuffer chunk = factory.allocateBuffer(1);
        chunk.write((byte) '{');
        final AtomicBoolean cancelled = new AtomicBoolean();
        final Flux<DataBuffer> body = Flux.concat(Mono.just(chunk), Flux.<DataBuffer>never().doOnCancel(() -> cancelled.set(true)));
        final ServerWebExchange exchange = MockServerWebExchange.builder(MockServerHttpRequest.post(URL).body(body))
                .principal(() -> USER).build();
        StepVerifier.create(endpoint.explain(exchange)).then(() -> assertTrue(chunk.isAllocated()))
                .thenCancel().verify(Duration.ofSeconds(5));
        assertTrue(cancelled.get());
        assertFalse(chunk.isAllocated());
    }

    @Test
    void withholdsCandidatesIfSubscriberWritesAreInProgress() {
        try (ConfigLifecycleEvidence evidence = new ConfigLifecycleEvidence()) {
            final RouteExplainEndpoint controller = new RouteExplainEndpoint(config, USER, evidence, "");
            evidence.writing(true);
            final JsonObject match = readReport(controller, REQUEST).getAsJsonObject("match");
            assertEquals("CONFIG_CHANGED", match.get("decision").getAsString());
            assertEquals(0, match.getAsJsonObject("selectors").getAsJsonArray("candidates").size());
            evidence.writing(false);
            assertEquals("SELECTOR_NOT_CONTINUED", readReport(controller, REQUEST).getAsJsonObject("match").get("decision").getAsString());
        }
    }

    @Test
    void refusesToInferRevisionAwareRewriteFromTheBaseCache() {
        new ApplicationContextRunner().withUserConfiguration(RouteExplainEndpoint.class)
                .withBean(ShenyuConfig.class, () -> config)
                .withBean(ConfigLifecycleEvidence.class)
                .withPropertyValues(ENABLED, EXPLAIN, "shenyu.diagnostics.route-explain.principal=operator", "shenyu.sync.websocket.revision-target=blue")
                .run(context -> {
                    final RouteExplainEndpoint controller = context.getBean(RouteExplainEndpoint.class);
                    final JsonObject report = readReport(controller, REQUEST.replace("divide", "rewrite"));
                    assertEquals("REWRITE_REVISION", report.get("source").getAsString());
                    assertEquals("UNSUPPORTED", report.getAsJsonObject("match").get("decision").getAsString());
                    assertEquals("SELECTOR_NOT_CONTINUED", readReport(controller, REQUEST).getAsJsonObject("match").get("decision").getAsString());
                });
    }

    @Test
    void capsConcurrentRequestsBeforeBufferingAndReleasesOnCancellation() {
        final Disposable first = pendingUpload().subscribe();
        final Disposable second = pendingUpload().subscribe();
        try {
            assertEquals(HttpStatus.TOO_MANY_REQUESTS, invoke(endpoint, USER, REQUEST).getStatusCode());
            first.dispose();
            assertEquals(HttpStatus.OK, invoke(endpoint, USER, REQUEST).getStatusCode());
        } finally {
            first.dispose();
            second.dispose();
        }
    }

    @Test
    void timesOutSlowBodiesAndReturnsThePermit() {
        StepVerifier.withVirtualTime(this::pendingUpload)
                .thenAwait(Duration.ofSeconds(6))
                .assertNext(response -> assertEquals(HttpStatus.REQUEST_TIMEOUT, response.getStatusCode()))
                .verifyComplete();
        final Disposable first = pendingUpload().subscribe();
        try {
            assertEquals(HttpStatus.OK, invoke(endpoint, USER, REQUEST).getStatusCode());
        } finally {
            first.dispose();
        }
    }

    private Mono<ResponseEntity<byte[]>> pendingUpload() {
        final ServerWebExchange request = MockServerWebExchange.builder(MockServerHttpRequest.post(URL).body(Flux.never()))
                .principal(() -> USER).build();
        return endpoint.explain(request);
    }

    private JsonObject readReport(final RouteExplainEndpoint controller, final String request) {
        final ResponseEntity<byte[]> response = invoke(controller, USER, request);
        assertEquals(HttpStatus.OK, response.getStatusCode());
        return JsonParser.parseString(new String(Objects.requireNonNull(response.getBody()), StandardCharsets.UTF_8)).getAsJsonObject();
    }

    private ResponseEntity<byte[]> invoke(final RouteExplainEndpoint controller, final String user, final String body) {
        final ServerWebExchange exchange = MockServerWebExchange.from(MockServerHttpRequest.post(URL)
                .contentType(MediaType.APPLICATION_JSON).header("X-Team", "private-team").body(body));
        final ServerWebExchange request = Objects.isNull(user) ? exchange : exchange.mutate().principal(Mono.just(() -> user)).build();
        return Objects.requireNonNull(controller.explain(request).block(Duration.ofSeconds(5)));
    }

    @ComponentScan(basePackageClasses = RouteExplainEndpoint.class)
    private static final class ScanDiagnostics {
    }
}
