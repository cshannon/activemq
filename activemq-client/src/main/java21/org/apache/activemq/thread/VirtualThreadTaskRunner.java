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
package org.apache.activemq.thread;

import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * TaskRunner that starts one virtual thread on its first wakeup. The thread
 * parks while idle and exits when the runner or its executor shuts down.
 *
 * Creating a virtual thread per wakeup causes high thread creation rates
 * for tasks that go idle every few iterations, such as dispatch queues
 * with rapidly acking consumers. One thread per runner avoids the creation cost.
 */
class VirtualThreadTaskRunner implements TaskRunner.ThreadPerRunner, Runnable {

    private static final Logger LOG = LoggerFactory.getLogger(VirtualThreadTaskRunner.class);

    private final int maxIterationsPerRun;
    private final Task task;
    private final Executor executor;
    private final ReentrantLock lock = new ReentrantLock();
    private final Condition wakeupCondition = lock.newCondition();
    private final Condition terminationCondition = lock.newCondition();
    // wakeup() sets this with a CAS and only the CAS winner takes the lock
    // to signal. The loop clears it before calling iterate(), so a wakeup
    // that arrives after iterate() returns false is seen before the park.
    private final AtomicBoolean pending = new AtomicBoolean();
    private volatile boolean shutdown;
    private boolean submitted;
    private boolean terminated;
    private volatile Thread runningThread;

    public VirtualThreadTaskRunner(Executor executor, final Task task, int maxIterationsPerRun) {
        this.task = task;
        this.executor = executor;
        this.maxIterationsPerRun = maxIterationsPerRun;
    }

    @Override
    public void run() {
        runningThread = Thread.currentThread();
        try {
            runTask();
        } finally {
            runningThread = null;
            if (executor instanceof VirtualThreadExecutor.RunnerExecutor virtualExecutor) {
                virtualExecutor.runnerTerminated(this);
            }
            LOG.trace("Run task done: {}", task);
        }
    }

    @Override
    public void wakeup() throws InterruptedException {
        if (shutdown) {
            return;
        }
        if (pending.compareAndSet(false, true)) {
            lock.lock();
            try {
                if (shutdown || terminated) {
                    return;
                }
                if (submitted) {
                    wakeupCondition.signal();
                } else {
                    submitted = true;
                    try {
                        executor.execute(this);
                    } catch (RuntimeException | Error e) {
                        submitted = false;
                        pending.set(false);
                        throw e;
                    }
                }
            } finally {
                lock.unlock();
            }
        }
    }

    @Override
    public void shutdown(long timeout) throws InterruptedException {
        LOG.trace("Shutdown timeout: {} task: {}", timeout, task);
        lock.lock();
        try {
            signalShutdown();
            // skip the wait when the task thread calls shutdown on itself
            if (submitted && runningThread != Thread.currentThread() && !terminated) {
                if (timeout > 0) {
                    terminationCondition.await(timeout, TimeUnit.MILLISECONDS);
                } else {
                    // zero waits for the loop to exit, matching Object.wait(0)
                    // in the other task runners
                    while (!terminated) {
                        terminationCondition.await();
                    }
                }
            }
        } finally {
            lock.unlock();
        }
    }

    @Override
    public boolean isVirtual() {
        return true;
    }

    @Override
    public void requestShutdown() {
        lock.lock();
        try {
            signalShutdown();
        } finally {
            lock.unlock();
        }
    }

    private void signalShutdown() {
        shutdown = true;
        wakeupCondition.signal();
    }

    @Override
    public void shutdown() throws InterruptedException {
        shutdown(0);
    }

    final void runTask() {
        try {
            int sinceYield = 0;
            boolean failing = false;
            while (!shutdown) {
                // clear before iterate() so a wakeup during the call leaves
                // the flag set and the loop runs again instead of parking
                pending.set(false);
                boolean more;
                try {
                    more = task.iterate();
                    failing = false;
                } catch (Throwable t) {
                    // Ending the loop would stop this runner for good and later wakeups
                    // would be lost. Run the task again, like the pooled runner, and log
                    // only the first of repeated failures at error.
                    if (!failing) {
                        LOG.error("Virtual Thread task runner task failed, running it again: {}", task, t);
                    } else {
                        LOG.debug("Virtual Thread task runner task failed again: {}", task, t);
                    }
                    failing = true;
                    more = true;
                }
                // A listener can restore its interrupt flag before returning. If we carry
                // it into await(), the only worker exits and future wakeups are lost.
                // Preserve an interrupt when the executor is shutting down so shutdownNow()
                // can still terminate a worker that was interrupted during iterate().
                if (Thread.interrupted() && executor instanceof ExecutorService service && service.isShutdown()) {
                    Thread.currentThread().interrupt();
                    break;
                }
                if (more) {
                    if (++sinceYield >= maxIterationsPerRun) {
                        sinceYield = 0;
                        Thread.yield();
                    }
                    continue;
                }
                sinceYield = 0;
                lock.lock();
                try {
                    while (!pending.get() && !shutdown) {
                        wakeupCondition.await();
                    }
                } finally {
                    lock.unlock();
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            lock.lock();
            try {
                terminated = true;
                terminationCondition.signalAll();
            } finally {
                lock.unlock();
            }
        }
    }
}
