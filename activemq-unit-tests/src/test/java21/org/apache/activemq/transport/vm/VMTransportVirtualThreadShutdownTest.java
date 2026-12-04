/**
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.activemq.transport.vm;

import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.net.URI;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;

import org.apache.activemq.thread.TaskRunnerFactory;
import org.apache.activemq.transport.DefaultTransportListener;
import org.apache.activemq.transport.TransportDisposedIOException;
import org.apache.activemq.util.Wait;
import org.junit.Test;

public class VMTransportVirtualThreadShutdownTest {

    @Test(timeout = 20000)
    public void stopWhileAsyncRunnerIsBeingCreated() throws Exception {
        var creatingRunner = new CountDownLatch(1);
        var allowPublication = new CountDownLatch(1);
        var location = URI.create("vm://runner-shutdown");
        var transport = new VMTransport(location) {
            @Override
            public String toString() {
                // Runner naming happens after the disposed check but before publication.
                if (creatingRunner.getCount() != 0) {
                    creatingRunner.countDown();
                    try {
                        assertTrue("Timed out waiting to publish the runner",
                                allowPublication.await(5, TimeUnit.SECONDS));
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new AssertionError(e);
                    }
                }
                return super.toString();
            }
        };
        var peer = new VMTransport(location);
        transport.setPeer(peer);
        transport.setTransportListener(new DefaultTransportListener());
        peer.setTransportListener(new DefaultTransportListener());

        var start = new FutureTask<Void>(() -> {
            transport.start();
            return null;
        });
        var stop = new FutureTask<Void>(() -> {
            transport.stop();
            return null;
        });
        var starter = new Thread(start, "vm-transport-start");
        var stopper = new Thread(stop, "vm-transport-stop");
        starter.setDaemon(true);
        stopper.setDaemon(true);

        String property = TaskRunnerFactory.USE_VIRTUAL_THREAD_TASK_RUNNER_PROPERTY;
        String previousValue = System.setProperty(property, "true");
        try {
            starter.start();
            assertTrue("Runner creation did not begin", creatingRunner.await(5, TimeUnit.SECONDS));
            stopper.start();
            assertTrue("Stop did not reach runner teardown", Wait.waitFor(
                    () -> stop.isDone() || stopper.getState() == Thread.State.BLOCKED, 5000, 10));
            allowPublication.countDown();

            start.get(5, TimeUnit.SECONDS);
            stop.get(5, TimeUnit.SECONDS);
            assertThrows("A disposed VM transport must not retain a runner", TransportDisposedIOException.class,
                    () -> transport.getTaskRunner().shutdown(1000));
        } finally {
            allowPublication.countDown();
            transport.stop();
            if (previousValue == null) {
                System.clearProperty(property);
            } else {
                System.setProperty(property, previousValue);
            }
        }
    }
}
