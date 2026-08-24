/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.fs.s3native;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.fs.FileSystem;
import org.apache.flink.core.testutils.AllCallbackWrapper;
import org.apache.flink.core.testutils.TestContainerExtension;
import org.apache.flink.runtime.testutils.MiniClusterResourceConfiguration;
import org.apache.flink.test.junit5.MiniClusterExtension;

import org.junit.jupiter.api.extension.AfterAllCallback;
import org.junit.jupiter.api.extension.BeforeAllCallback;
import org.junit.jupiter.api.extension.ExtensionContext;

import java.util.function.Function;

/**
 * Bundles a {@link SeaweedFsNativeS3TestContainer} and a {@link MiniClusterExtension} configured to
 * use it, so that HA IT cases backed by the native S3 FS don't each have to wire up and order the
 * two extensions themselves.
 */
final class SeaweedFsNativeS3HAClusterExtension implements BeforeAllCallback, AfterAllCallback {

    private final AllCallbackWrapper<TestContainerExtension<SeaweedFsNativeS3TestContainer>>
            seaweedFsExtension =
                    new AllCallbackWrapper<>(
                            new TestContainerExtension<>(SeaweedFsNativeS3TestContainer::new));

    private final Function<SeaweedFsNativeS3TestContainer, Configuration> configurationFactory;

    private MiniClusterExtension miniClusterExtension;

    SeaweedFsNativeS3HAClusterExtension(
            Function<SeaweedFsNativeS3TestContainer, Configuration> configurationFactory) {
        this.configurationFactory = configurationFactory;
    }

    SeaweedFsNativeS3TestContainer getContainer() {
        return seaweedFsExtension.getCustomExtension().getTestContainer();
    }

    @Override
    public void beforeAll(ExtensionContext context) throws Exception {
        seaweedFsExtension.beforeAll(context);
        miniClusterExtension =
                new MiniClusterExtension(
                        () -> {
                            final Configuration configuration =
                                    configurationFactory.apply(getContainer());
                            FileSystem.initialize(configuration, null);
                            return new MiniClusterResourceConfiguration.Builder()
                                    .setConfiguration(configuration)
                                    .build();
                        });
        miniClusterExtension.beforeAll(context);
    }

    @Override
    public void afterAll(ExtensionContext context) throws Exception {
        try {
            miniClusterExtension.afterAll(context);
        } finally {
            seaweedFsExtension.afterAll(context);
        }
    }
}
