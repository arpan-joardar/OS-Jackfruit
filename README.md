# OS-Jackfruit Multi-Container Runtime

## 1. Team Information

| Name | SRN |
| --- | --- |
| Arpan Joardar | PES1UG25CS805 |
| Shriniketh Kana | PES1UG24CS446 |

## 2. Build, Load, and Run Instructions

### Environment

- Ubuntu 22.04 or 24.04 in a VM
- Secure Boot disabled
- Root access available
- WSL not used

Install the required packages:

```bash
sudo apt update
sudo apt install -y build-essential linux-headers-$(uname -r) wget strace
```

Run the preflight check:

```bash
cd boilerplate
chmod +x environment-check.sh
sudo ./environment-check.sh
```

Build the project:

```bash
make -C boilerplate ci
make -C boilerplate
```

Prepare the base Alpine rootfs and one writable copy per container:

```bash
cd boilerplate
mkdir -p rootfs-base
wget -O alpine-minirootfs.tar.gz https://dl-cdn.alpinelinux.org/alpine/latest-stable/releases/x86_64/alpine-minirootfs-3.23.3-x86_64.tar.gz
tar -xzf alpine-minirootfs.tar.gz -C rootfs-base

cp -a rootfs-base rootfs-alpha
cp -a rootfs-base rootfs-beta
cp cpu_hog io_pulse memory_hog rootfs-alpha/
cp cpu_hog io_pulse memory_hog rootfs-beta/
```

Load the kernel module and start the supervisor:

```bash
cd boilerplate
sudo insmod monitor.ko
ls -l /dev/container_monitor
sudo ./engine supervisor ./rootfs-base
```

CLI contract:

```bash
./engine supervisor <base-rootfs>
./engine start <id> <container-rootfs> <command> [--soft-mib N] [--hard-mib N] [--nice N]
./engine run   <id> <container-rootfs> <command> [--soft-mib N] [--hard-mib N] [--nice N]
./engine ps
./engine logs <id>
./engine stop <id>
```

Example multi-container run:

```bash
sudo ./engine start alpha ./rootfs-alpha "/bin/sh" --soft-mib 48 --hard-mib 80
sudo ./engine start beta  ./rootfs-beta  "/bin/sh" --soft-mib 64 --hard-mib 96 --nice 5
sudo ./engine ps
sudo ./engine logs alpha
sudo ./engine logs beta
```

Memory-limit demonstration:

```bash
sudo ./engine start memtest ./rootfs-alpha "/memory_hog 8 500" --soft-mib 24 --hard-mib 40
dmesg | tail -n 20
sudo ./engine ps
```

Scheduling experiments:

```bash
sudo ./engine start cpu ./rootfs-alpha "/cpu_hog 20" --nice 0
sudo ./engine start io  ./rootfs-beta  "/io_pulse 20 200" --nice 0
```

```bash
sudo ./engine start c1 ./rootfs-alpha "/cpu_hog 15" --nice 0
sudo ./engine start c2 ./rootfs-beta  "/cpu_hog 15" --nice 19
```

After stopping the containers, terminate the supervisor with `Ctrl-C` in its terminal and unload the module:

```bash
sudo ./engine stop alpha
sudo ./engine stop beta
sudo ./engine stop memtest
sudo ./engine stop cpu
sudo ./engine stop io
sudo ./engine stop c1
sudo ./engine stop c2
sudo rmmod monitor
```

## 3. Demo with Screenshots

### 1. Multi-container supervision

One supervisor process tracks two live containers at the same time.

![Multi-container supervision](./docs/screenshots/01-multi-container.png)

### 2. Metadata tracking

`engine ps` reports tracked container metadata, including limits, state, final reason, and log path.

![Metadata tracking](./docs/screenshots/02-metadata-tracking.png)

### 3. Bounded-buffer logging

Container output is persisted into `logs/*.log` and replayed through `engine logs`.

![Bounded-buffer logging](./docs/screenshots/03-logging-pipeline.png)

### 4. CLI and IPC

`strace` shows the CLI client connecting to `/tmp/mini_runtime.sock`, writing a request, and reading the supervisor response.

![CLI and IPC](./docs/screenshots/04-cli-ipc.png)

### 5. Soft-limit warning

The kernel monitor emits a soft-limit warning when the container crosses its configured soft RSS limit.

![Soft-limit warning](./docs/screenshots/05-soft-limit-warning.png)

### 6. Hard-limit enforcement

The hard-limit kill appears in `dmesg`, and the supervisor records the final reason as `hard_limit_killed`.

![Hard-limit enforcement](./docs/screenshots/06-hard-limit-enforcement.png)

### 7. Scheduling experiment

Under CPU contention, the higher `nice` value receives much less CPU time than the default-priority workloads.

![Scheduling experiment](./docs/screenshots/07-scheduling-experiment.png)

### 8. Clean teardown

After shutdown, the supervisor is gone, the control socket is removed, and the module unloads cleanly.

![Clean teardown](./docs/screenshots/08-clean-teardown.png)

## 4. Engineering Analysis

### Isolation Mechanisms

The runtime launches containers with `clone()` using `CLONE_NEWPID`, `CLONE_NEWUTS`, and `CLONE_NEWNS`, so each container gets its own PID numbering, hostname, and mount namespace. After entering the new context, the child switches into its assigned root filesystem with `chroot()` and mounts `/proc` inside that filesystem. This isolates the process view and filesystem view seen by the container. The host kernel is still shared, so scheduling, memory management, drivers, and the system-call interface remain common to all containers.

### Supervisor and Process Lifecycle

The long-running supervisor owns container creation, metadata, logging, and reaping. CLI invocations are short-lived clients that send commands to the supervisor over a UNIX domain socket. This keeps lifecycle state in one process and makes `start`, `run`, `ps`, `logs`, and `stop` consistent across multiple concurrent containers. Because the supervisor is the parent of the container processes, it can handle `SIGCHLD`, collect exit status with `waitpid()`, and avoid zombie processes.

### IPC, Threads, and Synchronization

The design uses two IPC paths. Control messages move between CLI clients and the supervisor through a UNIX domain socket. Container stdout and stderr flow into the supervisor through pipes. The logging pipeline uses a bounded shared buffer guarded by a mutex and condition variables so producer threads block when the buffer is full and the consumer blocks when it is empty. Container metadata is protected separately to avoid races between state updates, PID registration, and log handling. In the kernel module, the monitored process list is guarded by a mutex because registration, unregistration, and periodic scans all run in sleepable contexts.

### Memory Management and Enforcement

The monitor samples RSS, which reflects resident physical pages currently mapped by the task. RSS is useful for this assignment because the `memory_hog` workload touches the memory it allocates, making the usage visible as resident memory. RSS is still not a complete model of total system memory cost because it does not fully describe swap state, kernel allocations on behalf of the task, or every shared-page accounting case. The soft limit is used as an early warning threshold, while the hard limit is an enforcement threshold. Enforcement belongs in kernel space because the kernel can inspect tasks directly and send signals even when user-space monitoring is delayed or under pressure.

### Scheduling Behavior

The runtime acts as a controlled environment for observing Linux scheduling decisions. Changing `nice` affects how the scheduler weights runnable CPU-bound workloads under contention, which changes the CPU share they receive. CPU-bound and I/O-oriented workloads behave differently because the I/O-oriented task frequently sleeps and wakes, while the CPU-bound task stays runnable continuously. The experiment results show Linux balancing fairness, throughput, and responsiveness rather than treating all workloads identically.

## 5. Design Decisions and Tradeoffs

### Namespace isolation

- Choice: `clone()` with PID, UTS, and mount namespaces plus `chroot()`
- Tradeoff: `chroot()` is simpler than `pivot_root()`, but it is not the strongest possible filesystem isolation primitive
- Justification: it satisfies the assignment requirements while keeping the implementation straightforward and auditable

### Supervisor architecture

- Choice: one long-running supervisor with short-lived CLI clients
- Tradeoff: requires explicit IPC and metadata management instead of a one-shot launcher
- Justification: it provides a clean model for multi-container control and lifecycle tracking

### Logging pipeline

- Choice: per-container producer threads, one shared bounded buffer, and one consumer thread writing persistent log files
- Tradeoff: introduces synchronization and shutdown coordination complexity
- Justification: it cleanly demonstrates producer-consumer synchronization and persistent logging under concurrency

### Kernel monitor

- Choice: mutex-protected linked list with a timer that schedules workqueue-based scanning
- Tradeoff: more moving parts than checking directly inside the timer callback
- Justification: task inspection and RSS checks are safer in a sleepable workqueue context than in timer softirq context

### Scheduling experiments

- Choice: use `cpu_hog`, `io_pulse`, and `--nice` to measure scheduler behavior
- Tradeoff: results depend on the actual VM CPU configuration and observed contention level
- Justification: the assignment asks for evidence-driven scheduling analysis, and these workloads produce clear observable differences

## 6. Scheduler Experiment Results

| Experiment | Configuration | Observation | Interpretation |
| --- | --- | --- | --- |
| CPU vs CPU | `cpu_hog` at `nice 0` against `cpu_hog` at `nice 19` under oversubscription | The default-priority tasks stayed near full CPU utilization, while the `nice 19` task received only a small fraction of CPU time. | Under contention, CFS strongly favored the default-priority CPU-bound workloads while still allowing the low-priority task to make progress. |
| CPU vs IO | `cpu_hog 10` against `io_pulse 25 200`, both at `nice 0` | The I/O-oriented workload finished earlier and remained responsive while the CPU-bound workload continued consuming CPU. | The scheduler handled the sleeping and waking I/O workload differently from the always-runnable CPU-bound workload, improving responsiveness without starving the CPU-heavy task. |
