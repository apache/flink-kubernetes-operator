---
title: "MiniCluster Resources"
weight: 7
type: docs
---
<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
-->

# MiniCluster Resources

A [`FlinkMiniCluster`]({{< ref "docs/managing/minicluster" >}}) runs the JobManager and TaskManager in the same JVM, in one container, so a single `spec.resources` block sizes the whole cluster. 
This page describes how the operator reads it, and what it derives from it.

A MiniCluster uses Flink's local execution memory model, so many of the process memory options of a distributed deployment, such as `jobmanager.memory.process.size` and `taskmanager.memory.process.size`, don't apply. 
To avoid the JVM sizing the heap solely from the container's memory and ignoring the memory Flink sets aside for managed and network memory, the Operator derives a consistent memory budget using the provided `spec.resources`. 
This is similar to what the Operator does for the JobManager and TaskManager pods of a `FlinkDeployment`.

## Setting Resources

Set the memory and CPU of the MiniCluster in `spec.resources`:

```yaml
spec:
  resources:
    requests:
      memory: "512Mi"
      cpu: "0.5"
    limits:
      memory: "1Gi"
      cpu: "1"
```

**Use `spec.resources`, not the pod template.** 

Each resource set in `spec.resources`, such as memory or CPU, replaces both the request and the limit for that resource on the main container (`flink-main-container`) in `spec.podTemplate`. 
Other resources in the pod template, such as `ephemeral-storage`, are kept.

**The request is what counts.** 

The Operator sizes the MiniCluster from the memory request. 
It only uses the limit if there is no request. 
(A limit above the request doesn't make the heap any bigger: with a request of `256Mi` and a limit of `1Gi`, the MiniCluster will be sized for 256Mi.) 
To use more memory, raise the request, or [size the heap yourself](#sizing-the-heap). 

### Memory Syntax

Memory values are read the same way as for a `FlinkDeployment`:

| Value      | Read as           | Note                                                                             |
|------------|-------------------|----------------------------------------------------------------------------------|
| `512Mi`    | 512 MiB           | Kubernetes syntax                                                                |
| `512m`     | 512 MiB           | Flink syntax, which is tried first. (Note: In plain Kubernetes, `m` means milli) |
| `1G`, `1g` | 1 GiB             | Flink syntax. (Note: In plain Kubernetes, `G` means 10^9 bytes)                  |
| `5e8`      | 500,000,000 bytes | Kubernetes syntax                                                                |
| `0.5Gi`    | Rejected          | Fractional values aren't supported                                               |

The pod shows the size as parsed, for example `512Mi` for `512m`. 
Memory below `64Mi` is rejected.

## What the Operator Derives

From the memory and CPU in `spec.resources`, the operator sets:

| Setting                                                            | Derived from | Purpose                                                                                     |
|--------------------------------------------------------------------|--------------|---------------------------------------------------------------------------------------------|
| `taskmanager.memory.managed.size`                                  | Memory       | Managed memory, used by RocksDB and batch operators                                         |
| `taskmanager.memory.network.min`, `taskmanager.memory.network.max` | Memory       | Network buffers                                                                             |
| `-Xmx`                                                             | Memory       | The JVM heap, sized to leave room for managed, network and native memory                    |
| `-XX:ActiveProcessorCount`                                         | CPU          | The number of processors the JVM sees, which sizes its own and Flink's thread pools         |
| `MALLOC_CONF`                                                      | CPU          | Limits the memory allocator's arenas, and turns off its thread caches                       |
| `-XX:MaxDirectMemorySize`                                          | Memory       | The JVM's direct memory limit, set as Flink sets it for a TaskManager: framework off-heap memory (128Mi), task off-heap memory (`taskmanager.memory.task.off-heap.size`, 0 by default) and network memory |

Every derived Flink option is only a default. 
Setting the same option in `spec.flinkConfiguration` will override it.
The derived JVM flags are only added if the same flag isn't already set in the JVM options. 
`-Xmx` is the exception, as described under [Sizing the Heap](#sizing-the-heap). 
To give the job more direct memory, raise `taskmanager.memory.task.off-heap.size`.

### CPU

The JVM and Flink size their thread pools from the number of processors they see. 
The Operator sets `-XX:ActiveProcessorCount` from the CPU in `spec.resources` (the request, otherwise the limit, rounded up to a whole processor), and sizes the memory allocator arenas and the native memory reserve to match.

If `spec.resources` has no CPU, the CPU of the main container in `spec.podTemplate` is used instead. 
If neither has one, this is derived based on an assumption of 1 CPU. 
No CPU request or limit is added to the container, so the pod can still use more CPU when the node has it to spare, while the thread pools stay sized for 1 CPU. 
To give a job more threads, set a CPU in `spec.resources`.

A `-XX:ActiveProcessorCount` set in the JVM options, or in `JVM_ARGS`, is kept, and the native memory reserve, and so the derived heap and the memory budget, is sized for it. 
The allocator arenas still follow the CPU of the container, so set the CPU in `spec.resources` rather than only in the JVM options.

### The Memory Allocator

The Operator sets `MALLOC_CONF=narenas:<N>,tcache:false` on the main container. 
`N` is the number of arenas the Flink image's entrypoint would choose for a CPU limit of the container's CPU (rounded up, as described under [CPU](#cpu)): 1 for one CPU, and 4 per CPU for more. 
If no CPU limit is set, it is `narenas:1,tcache:false`. 

The Flink image uses jemalloc, which by default creates memory arenas and thread caches for the node's processors. 
To use your own value, set it in either of these places:

- `containerized.master.env.MALLOC_CONF` in `spec.flinkConfiguration`
- an `env` entry named `MALLOC_CONF` on `flink-main-container` in `spec.podTemplate`

A value set here replaces the default entirely, so include `narenas` and `tcache` in it if you still want them. 

## Sizing the Heap

The Operator derives `-Xmx` unless the JVM options already size the heap. 
To size it yourself, set one of these flags in the JVM options, `env.java.opts.all` or `env.java.opts.jobmanager` (or their `env.java.default-opts.*` forms), which are the options the MiniCluster is started with:

- `-Xms`, `-Xmx`
- `-XX:InitialHeapSize`, `-XX:MinHeapSize`, `-XX:MaxHeapSize`
- `-XX:InitialRAMPercentage`, `-XX:MinRAMPercentage`, `-XX:MaxRAMPercentage`
- `-XX:InitialRAMFraction`, `-XX:MinRAMFraction`, `-XX:MaxRAMFraction`
- `-XX:MaxRAM`

With any of these set, the heap is user-managed, and the Operator doesn't add `-Xmx`.

The Operator also reads `JVM_ARGS`, set with `containerized.master.env.JVM_ARGS` or as an `env` entry on `flink-main-container` in `spec.podTemplate`. 
Flink passes `JVM_ARGS` to the JVM before the JVM options, so:

- `-Xms`, `-XX:InitialHeapSize` or `-XX:MinHeapSize` in `JVM_ARGS` leave the heap to you, and no `-Xmx` is added.
- Other heap flags in `JVM_ARGS`, such as `-Xmx`, are overridden by the derived `-Xmx`. Set them in the JVM options instead.
- `-XX:ActiveProcessorCount` and `-XX:MaxDirectMemorySize` in `JVM_ARGS` are kept.

JVM flags set elsewhere, such as `JAVA_TOOL_OPTIONS` or `JDK_JAVA_OPTIONS`, a `JVM_ARGS` set through `envFrom`, or argument files, aren't seen, so the derived `-Xmx` is still added. 

## Memory Budget

When the operator deploys a MiniCluster, it checks whether the memory in `spec.resources` covers what the MiniCluster is likely to need:

- the managed memory and the network memory
- a native memory reserve of about 160Mi for metaspace, JIT-compiled code, thread stacks and the allocator, plus about 4Mi for each CPU above the first
- 64Mi of headroom
- the heap, of at least 64Mi

If the memory is less than that, the MiniCluster is still deployed, but the operator emits a Kubernetes `Warning` event with the reason `InsufficientMemory`. 
The message breaks the budget down and suggests what to change, typically more memory in `spec.resources`, or less managed memory. 

To see it:

```shell
kubectl describe flinkmc <name>
kubectl get events --field-selector reason=InsufficientMemory
```

This budget is a guide, not a guarantee. 
