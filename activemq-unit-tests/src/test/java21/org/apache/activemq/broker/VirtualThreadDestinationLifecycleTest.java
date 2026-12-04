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
package org.apache.activemq.broker;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.io.IOException;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.FutureTask;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Predicate;

import org.apache.activemq.broker.region.Destination;
import org.apache.activemq.broker.region.DestinationFactoryImpl;
import org.apache.activemq.broker.region.DestinationStatistics;
import org.apache.activemq.broker.region.Queue;
import org.apache.activemq.broker.region.Region;
import org.apache.activemq.broker.region.RegionBroker;
import org.apache.activemq.broker.region.TempQueue;
import org.apache.activemq.command.ActiveMQDestination;
import org.apache.activemq.command.ActiveMQQueue;
import org.apache.activemq.command.ActiveMQTempQueue;
import org.apache.activemq.command.ConnectionId;
import org.junit.After;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

@RunWith(Parameterized.class)
public class VirtualThreadDestinationLifecycleTest {
    private static final ActiveMQQueue SOURCE = new ActiveMQQueue("source");
    private final boolean virtual;
    private final CompletableFuture<Thread> worker = new CompletableFuture<>();
    private BrokerService broker;
    private RegionBroker regionBroker;

    @Parameterized.Parameters(name = "virtual={0}")
    public static Object[] runnerTypes() {
        return new Object[] {true, false};
    }

    public VirtualThreadDestinationLifecycleTest(boolean virtual) {
        this.virtual = virtual;
    }

    @After
    public void stopBroker() throws Exception {
        if (broker != null) {
            bounded(() -> {
                broker.stop();
                return null;
            });
        }
    }

    @Test(timeout = 30000)
    public void cachedTempQueueWorkerStopsWithRegion() throws Exception {
        var name = new ActiveMQTempQueue(new ConnectionId("temp-owner"), 1);
        broker = newBroker("cached-temp-stop");
        broker.setCacheTempDestinations(true);
        broker.setTimeBeforePurgeTempDestinations((int) SECONDS.toMillis(60));
        startBroker(name::equals, (destination, stats) -> {
            TempQueue queue = new TempQueue(broker, destination, null, stats, broker.getTaskRunnerFactory()) {
                @Override
                public boolean iterate() {
                    worker.complete(Thread.currentThread());
                    return super.iterate();
                }
            };
            queue.initialize();
            return queue;
        });
        Region region = regionBroker.getTempQueueRegion();
        ConnectionContext context = broker.getAdminConnectionContext();
        Destination queue = broker.getBroker().addDestination(context, name, true);
        queue.wakeup();
        Thread queueWorker = activeWorker();
        bounded(() -> {
            broker.removeDestination(name);
            return null;
        });
        assertFalse(region.getDestinationMap().containsKey(name));
        assertTrue("The removed queue worker should remain cached until region stop", queueWorker.isAlive());

        bounded(() -> {
            region.stop();
            return null;
        });
        assertWorkerStopped(queueWorker);
    }

    @Test(timeout = 30000)
    public void failedStartStopsActiveWorkerWhileBrokerKeepsRunning() throws Exception {
        var failure = new IOException("queue startup failure");
        var first = new AtomicBoolean(true);
        startBroker("failed-destination-start", name -> SOURCE.equals(name) && first.getAndSet(false),
                (name, stats) -> new WorkerQueue(name, stats) {
                    @Override
                    public void start() throws Exception {
                        super.start();
                        wakeup();
                        activeWorker();
                        throw failure;
                    }
                });

        assertSame(failure, bounded(() -> assertThrows(IOException.class, () -> broker.getDestination(SOURCE))));

        assertWorkerStopped(activeWorker());
        Region region = regionBroker.getQueueRegion();
        assertFalse(region.getDestinationMap().containsKey(SOURCE));
        assertSame(broker.getDestination(SOURCE), region.getDestinationMap().get(SOURCE));
    }

    private class WorkerQueue extends Queue {
        WorkerQueue(ActiveMQDestination name, DestinationStatistics stats) throws Exception {
            super(VirtualThreadDestinationLifecycleTest.this.broker, name, null, stats,
                    VirtualThreadDestinationLifecycleTest.this.broker.getTaskRunnerFactory());
            setExpireMessagesPeriod(0);
            initialize();
        }

        @Override
        public boolean iterate() {
            worker.complete(Thread.currentThread());
            return super.iterate();
        }
    }

    private Thread activeWorker() throws Exception {
        Thread thread = worker.get(5, SECONDS);
        assertEquals("Unexpected queue worker thread type", virtual, Thread.class.getMethod("isVirtual").invoke(thread));
        return thread;
    }

    private static void assertWorkerStopped(Thread worker) throws InterruptedException {
        worker.join(SECONDS.toMillis(5));
        assertFalse("Queue worker did not terminate", worker.isAlive());
    }

    private static <T> T bounded(Callable<T> action) throws Exception {
        FutureTask<T> task = new FutureTask<>(action);
        Thread thread = new Thread(task, "destination-lifecycle-test");
        thread.setDaemon(true);
        thread.start();
        try {
            return task.get(5, SECONDS);
        } finally {
            task.cancel(true);
        }
    }

    private BrokerService newBroker(String name) {
        BrokerService service = new BrokerService();
        service.setBrokerName(name);
        service.setPersistent(false);
        service.setUseJmx(false);
        service.setUseShutdownHook(false);
        service.setAdvisorySupport(false);
        service.setUseVirtualTopics(false);
        service.setDedicatedTaskRunner(!virtual);
        service.getTaskRunnerFactory().setVirtualThreadTaskRunnerOverride(virtual);
        return service;
    }

    private void startBroker(String name, Predicate<ActiveMQDestination> matches, QueueFactory queues) throws Exception {
        broker = newBroker(name);
        startBroker(matches, queues);
    }

    private void startBroker(Predicate<ActiveMQDestination> matches, QueueFactory queues) throws Exception {
        broker.setDestinationFactory(new DestinationFactoryImpl(broker, broker.getTaskRunnerFactory(),
                broker.getPersistenceAdapter()) {
            @Override
            public Destination createDestination(ConnectionContext context, ActiveMQDestination destination,
                    DestinationStatistics stats) throws Exception {
                return matches.test(destination) ? queues.create(destination, stats)
                        : super.createDestination(context, destination, stats);
            }
        });
        broker.start();
        regionBroker = (RegionBroker) broker.getRegionBroker();
    }

    private interface QueueFactory {
        Queue create(ActiveMQDestination name, DestinationStatistics stats) throws Exception;
    }
}
