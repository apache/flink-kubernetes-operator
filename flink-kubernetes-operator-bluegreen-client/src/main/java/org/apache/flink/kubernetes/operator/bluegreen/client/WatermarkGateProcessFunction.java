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

package org.apache.flink.kubernetes.operator.bluegreen.client;

import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.Preconditions;
import org.apache.flink.util.function.SerializableFunction;

/**
 * A {@link WatermarkGate} on a stream of its own: it passes on the records this deployment writes,
 * for a job that places it in front of the operator that writes them.
 *
 * <pre>{@code
 * events.process(WatermarkGateProcessFunction.create(env.getConfiguration())).sinkTo(sink);
 * }</pre>
 *
 * @param <I> the type of the records
 */
public class WatermarkGateProcessFunction<I> extends ProcessFunction<I, I> {

    private final WatermarkGate gate;

    // Null for the record's own timestamp
    private final SerializableFunction<I, Long> eventTime;

    @VisibleForTesting
    WatermarkGateProcessFunction(WatermarkGate gate, SerializableFunction<I, Long> eventTime) {
        this.gate = Preconditions.checkNotNull(gate);
        this.eventTime = eventTime;
    }

    /**
     * Creates the gate from the job's configuration, {@code env.getConfiguration()}. Each record's
     * event time is its timestamp, as the job's {@code WatermarkStrategy} assigned it: a record
     * without one fails the job.
     */
    public static <I> WatermarkGateProcessFunction<I> create(ReadableConfig jobConfiguration) {
        return new WatermarkGateProcessFunction<>(WatermarkGate.create(jobConfiguration), null);
    }

    /**
     * Creates the gate from the job's configuration, {@code env.getConfiguration()}, for records
     * whose timestamp is not their event time.
     *
     * @param eventTime the epoch milliseconds of a record's event time, the time the job's
     *     watermark is built from. It must return one for every record: a record without one fails
     *     the job
     */
    public static <I> WatermarkGateProcessFunction<I> create(
            ReadableConfig jobConfiguration, SerializableFunction<I, Long> eventTime) {
        return new WatermarkGateProcessFunction<>(
                WatermarkGate.create(jobConfiguration), Preconditions.checkNotNull(eventTime));
    }

    // Override open(OpenContext), not open(Configuration). Flink 2.x's RichFunction only invokes
    // open(OpenContext); the deprecated open(Configuration) is no longer called (and was removed
    // from AbstractRichFunction), so overriding it leaves the gate unopened -> NPE in
    // processElement. OpenContext exists in 1.19/1.20/2.x and is the invoked method in all three,
    // so this override is correct across the Flink 1.x/2.x major boundary.
    @Override
    public void open(OpenContext openContext) throws Exception {
        super.open(openContext);
        gate.open(getRuntimeContext());
    }

    @Override
    public void close() throws Exception {
        gate.close();
        super.close();
    }

    @Override
    public void processElement(I value, Context ctx, Collector<I> out) throws Exception {
        Long timestamp = eventTime == null ? ctx.timestamp() : eventTime.apply(value);
        if (gate.shouldEmit(timestamp, ctx.timerService())) {
            out.collect(value);
        }
    }
}
