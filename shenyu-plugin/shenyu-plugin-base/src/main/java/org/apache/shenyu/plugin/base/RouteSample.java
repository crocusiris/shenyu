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

import java.net.URI;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.regex.Pattern;

/**
 * A hypothetical request at the input of one plugin. No values come from the management request.
 *
 * @param namespace selected gateway namespace
 * @param plugin configured plugin name
 * @param method HTTP method
 * @param effectivePath effective raw path after any preceding rewrites
 * @param headers first header values
 * @param query first decoded query values
 * @param cookies first cookie values
 */
public record RouteSample(String namespace, String plugin, String method, String effectivePath,
                          Map<String, String> headers, Map<String, String> query, Map<String, String> cookies) {

    private static final int MAX_PATH = 2048;

    private static final int MAX_FIELDS = 32;

    private static final int MAX_NAME = 128;

    private static final int MAX_VALUE = 1024;

    private static final Pattern IDENTIFIER = Pattern.compile("[a-zA-Z0-9_.-]{1,128}");

    private static final Pattern METHOD = Pattern.compile("[A-Z]{1,16}");

    /**
     * Validate and isolate the sample before consulting any local data.
     */
    public RouteSample {
        if (!identifier(namespace) || !identifier(plugin) || Objects.isNull(method) || !METHOD.matcher(method).matches()) {
            throw new IllegalArgumentException("Invalid route scope or method");
        }
        if (StringUtils.isBlank(effectivePath) || effectivePath.length() > MAX_PATH || !effectivePath.startsWith("/")
                || !effectivePath.equals(URI.create(effectivePath).getRawPath())) {
            throw new IllegalArgumentException("Expected an effective raw path");
        }
        headers = copy(headers, new TreeMap<>(String.CASE_INSENSITIVE_ORDER));
        query = copy(query, new HashMap<>());
        cookies = copy(cookies, new HashMap<>());
    }

    static boolean identifier(final String value) {
        return Objects.nonNull(value) && IDENTIFIER.matcher(value).matches();
    }

    private static Map<String, String> copy(final Map<String, String> source, final Map<String, String> target) {
        if (Objects.isNull(source)) {
            return Map.of();
        }
        if (source.size() > MAX_FIELDS) {
            throw new IllegalArgumentException("Too many fields");
        }
        source.forEach((name, value) -> {
            if (StringUtils.isBlank(name) || name.length() > MAX_NAME || Objects.isNull(value) || value.length() > MAX_VALUE) {
                throw new IllegalArgumentException("Invalid field");
            }
            if (Objects.nonNull(target.put(name, value))) {
                throw new IllegalArgumentException("Duplicate field");
            }
        });
        return Collections.unmodifiableMap(target);
    }

    @Override
    public String toString() {
        return "RouteSample[redacted]";
    }
}
