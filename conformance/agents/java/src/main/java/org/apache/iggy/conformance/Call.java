/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.iggy.conformance;

import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;

/**
 * One running call. A cancel cancels the SDK future that the call waits for, as an application drops a call that it
 * no longer wants, and every future that the call waits for after it.
 */
final class Call {

    private CompletableFuture<?> waiting;
    private boolean cancelled;

    /** The value of an SDK future, or its error as a {@link java.util.concurrent.CompletionException}. */
    <T> T await(CompletableFuture<T> future) {
        synchronized (this) {
            if (cancelled) {
                future.cancel(true);
            }
            waiting = future;
        }
        try {
            return future.join();
        } finally {
            synchronized (this) {
                waiting = null;
            }
        }
    }

    synchronized void cancel() {
        cancelled = true;
        if (waiting != null) {
            waiting.cancel(true);
        }
    }

    /** Ends a call that was cancelled while it did not wait for the SDK. */
    synchronized void checkNotCancelled() {
        if (cancelled) {
            throw new CancellationException("the call was cancelled");
        }
    }

    /**
     * Registers what the call made, and returns what that replaces. A cancelled call registers nothing and gets back
     * what it made. No cancel comes between the check and the registration.
     */
    synchronized <T> T register(T made, Supplier<T> registration) {
        return cancelled ? made : registration.get();
    }

    /** The calls that run between two resets, which the second reset cancels together. */
    static final class Scope {

        private final Set<Call> running = ConcurrentHashMap.newKeySet();
        private boolean cancelled;

        /** A new call of the scope, cancelled at once if the scope is. */
        synchronized Call open() {
            Call call = new Call();
            if (cancelled) {
                call.cancel();
            } else {
                running.add(call);
            }
            return call;
        }

        void close(Call call) {
            running.remove(call);
        }

        synchronized void cancel() {
            cancelled = true;
            running.forEach(Call::cancel);
            running.clear();
        }
    }
}
