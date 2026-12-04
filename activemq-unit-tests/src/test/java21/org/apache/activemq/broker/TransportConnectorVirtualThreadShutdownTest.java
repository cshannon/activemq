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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import java.io.IOException;
import java.net.URI;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.activemq.command.BrokerInfo;
import org.apache.activemq.thread.TaskRunnerFactory;
import org.apache.activemq.transport.DefaultTransportListener;
import org.apache.activemq.transport.Transport;
import org.apache.activemq.transport.TransportAcceptListener;
import org.apache.activemq.transport.vm.VMTransport;
import org.apache.activemq.transport.vm.VMTransportServer;
import org.junit.Test;

public class TransportConnectorVirtualThreadShutdownTest {
    private static final URI LOCATION = URI.create("vm://late-connection-shutdown");

    @Test(timeout = 20000)
    public void stopRejectsLateRegistrationAndStopsDispatcher() throws Exception {
        assertLateRegistrationStopsDispatcher(false);
    }

    @Test(timeout = 20000)
    public void restartRejectsOldRegistrationEvenWhenStopExecutorIsShutDown() throws Exception {
        assertLateRegistrationStopsDispatcher(true);
    }

    private void assertLateRegistrationStopsDispatcher(boolean restart) throws Exception {
        var registering = new CountDownLatch(1);
        var allowRegistration = new CountDownLatch(1);
        var receivedBrokerInfo = new CountDownLatch(1);
        var disconnected = new CountDownLatch(1);
        var dispatcher = new AtomicReference<Thread>();
        var dispatchFactory = new TaskRunnerFactory("Late connection dispatcher", Thread.NORM_PRIORITY,
                true, 1000, false, true);
        var stopFactory = new TaskRunnerFactory("Late connection stopper", Thread.NORM_PRIORITY,
                true, 1000, false, true);
        var broker = new BrokerService();
        broker.setBrokerName(LOCATION.getHost());
        broker.setPersistent(false);
        broker.setUseJmx(false);
        broker.setUseShutdownHook(false);
        var server = new TestServer();
        var connector = new TransportConnector(server) {
            @Override
            protected Connection createConnection(Transport transport) {
                return new TransportConnection(this, transport, getBroker(), dispatchFactory, stopFactory);
            }

            @Override
            public void onStarted(TransportConnection connection) {
                registering.countDown();
                try {
                    assertTrue("Timed out waiting to publish the connection",
                            allowRegistration.await(5, TimeUnit.SECONDS));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(e);
                }
                super.onStarted(connection);
            }
        };
        connector.setBrokerService(broker);
        var transport = new VMTransport(LOCATION);
        var peer = new VMTransport(LOCATION);
        transport.setPeer(peer);
        peer.setPeer(transport);
        peer.setAsync(false);
        peer.setTransportListener(new DefaultTransportListener() {
            @Override
            public void onCommand(Object command) {
                if (command instanceof BrokerInfo) {
                    dispatcher.set(Thread.currentThread());
                    receivedBrokerInfo.countDown();
                }
            }

            @Override
            public void onException(IOException error) {
                disconnected.countDown();
            }
        });

        try {
            broker.start();
            connector.start();
            peer.start();
            server.listener.onAccept(transport);
            assertTrue("The connection did not reach registration", registering.await(5, TimeUnit.SECONDS));
            assertTrue("The dispatcher did not deliver BrokerInfo", receivedBrokerInfo.await(5, TimeUnit.SECONDS));
            var dispatchExecutor = dispatchFactory.getExecutor();

            connector.stop();
            if (restart) {
                stopFactory.init();
                // Leave the executor installed, but make it reject the late stop task.
                stopFactory.getExecutor().shutdown();
                connector.setServer(new TestServer());
                connector.start();
            }
            allowRegistration.countDown();

            assertTrue("The late connection did not close", disconnected.await(5, TimeUnit.SECONDS));
            dispatcher.get().join(5000);
            assertFalse("The late connection left its dispatcher running", dispatcher.get().isAlive());
            assertFalse("The late connection shut down the shared dispatcher executor", dispatchExecutor.isShutdown());
            assertEquals("The late connection was published", 0, connector.getConnectionCount());
        } finally {
            allowRegistration.countDown();
            try {
                connector.stop();
            } finally {
                dispatchFactory.shutdownNow();
                stopFactory.shutdownNow();
                peer.stop();
                broker.stop();
            }
        }
    }

    private static final class TestServer extends VMTransportServer {
        private TransportAcceptListener listener;

        TestServer() {
            super(LOCATION, false);
        }

        @Override
        public synchronized void setAcceptListener(TransportAcceptListener listener) {
            super.setAcceptListener(listener);
            this.listener = listener;
        }
    }
}
