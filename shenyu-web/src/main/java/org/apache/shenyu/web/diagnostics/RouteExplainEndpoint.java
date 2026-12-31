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

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.StreamReadConstraints;
import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.cfg.CoercionAction;
import com.fasterxml.jackson.databind.cfg.CoercionInputShape;
import com.fasterxml.jackson.databind.type.LogicalType;
import org.apache.commons.lang3.StringUtils;
import org.apache.shenyu.common.config.ShenyuConfig;
import org.apache.shenyu.common.enums.PluginEnum;
import org.apache.shenyu.plugin.base.RouteExplainer;
import org.apache.shenyu.plugin.base.RouteExplanation;
import org.apache.shenyu.plugin.base.RouteSample;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.core.annotation.Order;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferLimitException;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.http.CacheControl;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.reactive.DispatcherHandler;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.WebFilter;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.security.Principal;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Opt-in, node-local inspection. Management authentication must supply the configured principal.
 */
@RestController
@ConditionalOnProperty(prefix = "shenyu.diagnostics", name = {"enabled", "route-explain.enabled"}, havingValue = "true")
public final class RouteExplainEndpoint {

    private static final String PATH = "/actuator/diagnostics/route-explain";

    private static final int MAX_INPUT_BYTES = 16384;

    private static final int MAX_OUTPUT_BYTES = 65536;

    private static final int MAX_DEPTH = 4;

    private static final int MAX_JOBS = 2;

    private static final Duration READ_TIMEOUT = Duration.ofSeconds(5);

    private static final int AFTER_HEALTH_FILTER = -98;

    private static final ObjectMapper JSON = mapper();

    private final Semaphore jobs = new Semaphore(MAX_JOBS);

    private final ShenyuConfig config;

    private final String operator;

    private final ConfigLifecycleEvidence evidence;

    private final boolean rewriteRevision;

    /**
     * Create the local endpoint. An empty identity denies every request.
     *
     * @param config local namespace and ordering policy
     * @param operator allowed management principal
     * @param evidence local lifecycle recorder shared with the diagnostic bundle
     * @param revisionTarget optional WebSocket target for revision-aware Rewrite
     */
    public RouteExplainEndpoint(final ShenyuConfig config,
                                @Value("${shenyu.diagnostics.route-explain.principal:}") final String operator,
                                final ConfigLifecycleEvidence evidence,
                                @Value("${shenyu.sync.websocket.revision-target:}") final String revisionTarget) {
        this.config = config;
        this.operator = operator;
        this.evidence = evidence;
        this.rewriteRevision = StringUtils.isNotBlank(revisionTarget);
    }

    private static ObjectMapper mapper() {
        final ObjectMapper mapper = new ObjectMapper(JsonFactory.builder()
                .streamReadConstraints(StreamReadConstraints.builder().maxNestingDepth(MAX_DEPTH).build())
                .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION).build())
                .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
        mapper.coercionConfigFor(LogicalType.Textual)
                .setCoercion(CoercionInputShape.Boolean, CoercionAction.Fail)
                .setCoercion(CoercionInputShape.Integer, CoercionAction.Fail)
                .setCoercion(CoercionInputShape.Float, CoercionAction.Fail);
        return mapper;
    }

    // Keep the sample local even when the optional HealthFilter does not cover /actuator.
    @Bean
    @Order(AFTER_HEALTH_FILTER)
    WebFilter routeExplainLocalDispatch(final ObjectProvider<DispatcherHandler> dispatcher) {
        return (exchange, chain) -> PATH.equals(exchange.getRequest().getPath().pathWithinApplication().value())
                ? dispatcher.getObject().handle(exchange) : chain.filter(exchange);
    }

    /**
     * Evaluate an explicitly supplied sample without invoking the gateway chain.
     *
     * @param exchange authenticated management request
     * @return the bounded report, or a status without sample data
     */
    @PostMapping(path = PATH, consumes = MediaType.APPLICATION_JSON_VALUE, produces = MediaType.APPLICATION_JSON_VALUE)
    public Mono<ResponseEntity<byte[]>> explain(final ServerWebExchange exchange) {
        return exchange.<Principal>getPrincipal()
                .filter(principal -> StringUtils.isNotBlank(operator) && operator.equals(principal.getName()))
                .flatMap(principal -> readSample(exchange))
                .defaultIfEmpty(error(HttpStatus.FORBIDDEN));
    }

    private Mono<ResponseEntity<byte[]>> readSample(final ServerWebExchange exchange) {
        if (exchange.getRequest().getHeaders().getContentLength() > MAX_INPUT_BYTES) {
            return Mono.just(error(HttpStatus.PAYLOAD_TOO_LARGE));
        }
        if (!jobs.tryAcquire()) {
            return Mono.just(error(HttpStatus.TOO_MANY_REQUESTS));
        }
        // A cancelled subscriber must not release the permit while its worker is still matching.
        final AtomicBoolean claimed = new AtomicBoolean();
        return Mono.defer(() -> DataBufferUtils.join(exchange.getRequest().getBody(), MAX_INPUT_BYTES))
                .map(this::copy)
                .timeout(READ_TIMEOUT)
                .flatMap(bytes -> Mono.fromCallable(() -> inspect(bytes, claimed)).subscribeOn(Schedulers.boundedElastic()))
                .defaultIfEmpty(error(HttpStatus.BAD_REQUEST))
                .onErrorReturn(DataBufferLimitException.class, error(HttpStatus.PAYLOAD_TOO_LARGE))
                .onErrorReturn(TimeoutException.class, error(HttpStatus.REQUEST_TIMEOUT))
                .doFinally(signal -> {
                    if (claimed.compareAndSet(false, true)) {
                        jobs.release();
                    }
                });
    }

    private byte[] copy(final DataBuffer buffer) {
        try {
            final byte[] bytes = new byte[buffer.readableByteCount()];
            buffer.read(bytes);
            return bytes;
        } finally {
            DataBufferUtils.release(buffer);
        }
    }

    private ResponseEntity<byte[]> inspect(final byte[] bytes, final AtomicBoolean claimed) {
        if (!claimed.compareAndSet(false, true)) {
            return error(HttpStatus.REQUEST_TIMEOUT);
        }
        try {
            final RouteSample sample = JSON.readValue(bytes, RouteSample.class);
            if (Objects.isNull(sample)) {
                return error(HttpStatus.BAD_REQUEST);
            }
            if (!sample.namespace().equals(config.getNamespace())) {
                return error(HttpStatus.FORBIDDEN);
            }
            final byte[] report = JSON.writeValueAsBytes(report(sample));
            if (report.length > MAX_OUTPUT_BYTES) {
                return error(HttpStatus.UNPROCESSABLE_ENTITY);
            }
            return ResponseEntity.ok().cacheControl(CacheControl.noStore()).contentType(MediaType.APPLICATION_JSON).body(report);
        } catch (IOException invalid) {
            return error(HttpStatus.BAD_REQUEST);
        } finally {
            jobs.release();
        }
    }

    private Map<String, Object> report(final RouteSample sample) {
        final Map<String, Object> report = new LinkedHashMap<>();
        final boolean revision = rewriteRevision && PluginEnum.REWRITE.getName().equals(sample.plugin());
        report.put("namespace", sample.namespace());
        report.put("plugin", sample.plugin());
        report.put("source", revision ? "REWRITE_REVISION" : "LOCAL_BASE_DATA_CACHE");
        report.put("diagnosticsBootId", evidence.bootId());
        report.put("bootTimeEpochMs", ManagementFactory.getRuntimeMXBean().getStartTime());
        report.put("atomicSnapshot", false);
        report.put("revision", "UNKNOWN");
        report.put("freshness", "UNKNOWN");
        report.put("relatedSections", List.of("config-lifecycle", "config-digest", "plugins", "divide-upstream-eligibility"));
        final boolean sortFirst = config.isMatchSortFirst();
        report.put("sortFirst", sortFirst);
        final long observedAt = System.currentTimeMillis();
        report.put("observedAtEpochMs", observedAt);
        report.put("match", revision ? unavailable("UNSUPPORTED") : match(sample, sortFirst));
        report.put("observationAgeMs", Math.max(0, System.currentTimeMillis() - observedAt));
        return report;
    }

    private RouteExplanation match(final RouteSample sample, final boolean sortFirst) {
        final long before = evidence.stamp();
        if (before < 0 || evidence.closed()) {
            return unavailable("CONFIG_CHANGED");
        }
        final RouteExplanation result = RouteExplainer.explain(sample, sortFirst);
        if (before != evidence.stamp() || evidence.closed() || sortFirst != config.isMatchSortFirst() || !sample.namespace().equals(config.getNamespace())) {
            return unavailable("CONFIG_CHANGED");
        }
        return result;
    }

    private RouteExplanation unavailable(final String reason) {
        final RouteExplanation.Stage empty = new RouteExplanation.Stage(null, List.of());
        return new RouteExplanation(reason, null, empty, empty);
    }

    private ResponseEntity<byte[]> error(final HttpStatus status) {
        return ResponseEntity.status(status).cacheControl(CacheControl.noStore()).build();
    }
}
