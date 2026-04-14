#define _GNU_SOURCE

#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <poll.h>
#include <pthread.h>
#include <sched.h>
#include <signal.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/ioctl.h>
#include <sys/mount.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <sys/un.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

#include "monitor_ioctl.h"

#define STACK_SIZE (1024 * 1024)
#define CONTAINER_ID_LEN 32
#define CONTROL_PATH "/tmp/mini_runtime.sock"
#define LOG_DIR "logs"
#define CONTROL_MESSAGE_LEN 256
#define CHILD_COMMAND_LEN 256
#define LOG_CHUNK_SIZE 4096
#define LOG_BUFFER_CAPACITY 16
#define DEFAULT_SOFT_LIMIT (40UL << 20)
#define DEFAULT_HARD_LIMIT (64UL << 20)
#define STOP_GRACE_MS 2000

typedef enum {
    CMD_SUPERVISOR = 0,
    CMD_START,
    CMD_RUN,
    CMD_PS,
    CMD_LOGS,
    CMD_STOP
} command_kind_t;

typedef enum {
    CONTAINER_STARTING = 0,
    CONTAINER_RUNNING,
    CONTAINER_STOPPED,
    CONTAINER_KILLED,
    CONTAINER_EXITED
} container_state_t;

typedef enum {
    FINAL_REASON_RUNNING = 0,
    FINAL_REASON_EXITED,
    FINAL_REASON_STOPPED,
    FINAL_REASON_HARD_LIMIT_KILLED,
    FINAL_REASON_SIGNALED
} final_reason_t;

typedef struct container_record {
    char id[CONTAINER_ID_LEN];
    pid_t host_pid;
    time_t started_at;
    container_state_t state;
    final_reason_t final_reason;
    unsigned long soft_limit_bytes;
    unsigned long hard_limit_bytes;
    int exit_code;
    int exit_signal;
    int stop_requested;
    int wait_client_fd;
    int producer_pipe_fd;
    int producer_thread_started;
    int producer_thread_joined;
    pthread_t producer_thread;
    void *child_stack;
    char canonical_rootfs[PATH_MAX];
    char log_path[PATH_MAX];
    struct container_record *next;
} container_record_t;

typedef struct {
    char container_id[CONTAINER_ID_LEN];
    size_t length;
    char data[LOG_CHUNK_SIZE];
} log_item_t;

typedef struct {
    log_item_t items[LOG_BUFFER_CAPACITY];
    size_t head;
    size_t tail;
    size_t count;
    int shutting_down;
    pthread_mutex_t mutex;
    pthread_cond_t not_empty;
    pthread_cond_t not_full;
} bounded_buffer_t;

typedef struct {
    command_kind_t kind;
    char container_id[CONTAINER_ID_LEN];
    char rootfs[PATH_MAX];
    char command[CHILD_COMMAND_LEN];
    unsigned long soft_limit_bytes;
    unsigned long hard_limit_bytes;
    int nice_value;
} control_request_t;

typedef struct {
    int status;
    char message[CONTROL_MESSAGE_LEN];
} control_response_t;

typedef struct {
    char id[CONTAINER_ID_LEN];
    char rootfs[PATH_MAX];
    char command[CHILD_COMMAND_LEN];
    int nice_value;
    int log_write_fd;
} child_config_t;

typedef struct {
    int server_fd;
    int monitor_fd;
    int should_stop;
    char base_rootfs[PATH_MAX];
    pthread_t logger_thread;
    bounded_buffer_t log_buffer;
    pthread_mutex_t metadata_lock;
    container_record_t *containers;
} supervisor_ctx_t;

typedef struct {
    supervisor_ctx_t *ctx;
    container_record_t *record;
    int read_fd;
} producer_arg_t;

static volatile sig_atomic_t g_supervisor_stop_requested;
static volatile sig_atomic_t g_supervisor_sigchld_pending;
static volatile sig_atomic_t g_run_client_stop_requested;

static void usage(const char *prog)
{
    fprintf(stderr,
            "Usage:\n"
            "  %s supervisor <base-rootfs>\n"
            "  %s start <id> <container-rootfs> <command> [--soft-mib N] [--hard-mib N] [--nice N]\n"
            "  %s run <id> <container-rootfs> <command> [--soft-mib N] [--hard-mib N] [--nice N]\n"
            "  %s ps\n"
            "  %s logs <id>\n"
            "  %s stop <id>\n",
            prog, prog, prog, prog, prog, prog);
}

static int parse_mib_flag(const char *flag,
                          const char *value,
                          unsigned long *target_bytes)
{
    char *end = NULL;
    unsigned long mib;

    errno = 0;
    mib = strtoul(value, &end, 10);
    if (errno != 0 || end == value || *end != '\0') {
        fprintf(stderr, "Invalid value for %s: %s\n", flag, value);
        return -1;
    }

    if (mib > ULONG_MAX / (1UL << 20)) {
        fprintf(stderr, "Value for %s is too large: %s\n", flag, value);
        return -1;
    }

    *target_bytes = mib * (1UL << 20);
    return 0;
}

static int parse_optional_flags(control_request_t *req,
                                int argc,
                                char *argv[],
                                int start_index)
{
    int i;

    for (i = start_index; i < argc; i += 2) {
        char *end = NULL;
        long nice_value;

        if (i + 1 >= argc) {
            fprintf(stderr, "Missing value for option: %s\n", argv[i]);
            return -1;
        }

        if (strcmp(argv[i], "--soft-mib") == 0) {
            if (parse_mib_flag("--soft-mib", argv[i + 1], &req->soft_limit_bytes) != 0)
                return -1;
            continue;
        }

        if (strcmp(argv[i], "--hard-mib") == 0) {
            if (parse_mib_flag("--hard-mib", argv[i + 1], &req->hard_limit_bytes) != 0)
                return -1;
            continue;
        }

        if (strcmp(argv[i], "--nice") == 0) {
            errno = 0;
            nice_value = strtol(argv[i + 1], &end, 10);
            if (errno != 0 || end == argv[i + 1] || *end != '\0' ||
                nice_value < -20 || nice_value > 19) {
                fprintf(stderr,
                        "Invalid value for --nice (expected -20..19): %s\n",
                        argv[i + 1]);
                return -1;
            }
            req->nice_value = (int)nice_value;
            continue;
        }

        fprintf(stderr, "Unknown option: %s\n", argv[i]);
        return -1;
    }

    if (req->soft_limit_bytes > req->hard_limit_bytes) {
        fprintf(stderr, "Invalid limits: soft limit cannot exceed hard limit\n");
        return -1;
    }

    return 0;
}

static const char *state_to_string(container_state_t state)
{
    switch (state) {
    case CONTAINER_STARTING:
        return "starting";
    case CONTAINER_RUNNING:
        return "running";
    case CONTAINER_STOPPED:
        return "stopped";
    case CONTAINER_KILLED:
        return "killed";
    case CONTAINER_EXITED:
        return "exited";
    default:
        return "unknown";
    }
}

static const char *final_reason_to_string(final_reason_t reason)
{
    switch (reason) {
    case FINAL_REASON_RUNNING:
        return "running";
    case FINAL_REASON_EXITED:
        return "exited";
    case FINAL_REASON_STOPPED:
        return "stopped";
    case FINAL_REASON_HARD_LIMIT_KILLED:
        return "hard_limit_killed";
    case FINAL_REASON_SIGNALED:
        return "signaled";
    default:
        return "unknown";
    }
}

static int bounded_buffer_init(bounded_buffer_t *buffer)
{
    int rc;

    memset(buffer, 0, sizeof(*buffer));

    rc = pthread_mutex_init(&buffer->mutex, NULL);
    if (rc != 0)
        return rc;

    rc = pthread_cond_init(&buffer->not_empty, NULL);
    if (rc != 0) {
        pthread_mutex_destroy(&buffer->mutex);
        return rc;
    }

    rc = pthread_cond_init(&buffer->not_full, NULL);
    if (rc != 0) {
        pthread_cond_destroy(&buffer->not_empty);
        pthread_mutex_destroy(&buffer->mutex);
        return rc;
    }

    return 0;
}

static void bounded_buffer_destroy(bounded_buffer_t *buffer)
{
    pthread_cond_destroy(&buffer->not_full);
    pthread_cond_destroy(&buffer->not_empty);
    pthread_mutex_destroy(&buffer->mutex);
}

static void bounded_buffer_begin_shutdown(bounded_buffer_t *buffer)
{
    pthread_mutex_lock(&buffer->mutex);
    buffer->shutting_down = 1;
    pthread_cond_broadcast(&buffer->not_empty);
    pthread_cond_broadcast(&buffer->not_full);
    pthread_mutex_unlock(&buffer->mutex);
}

int bounded_buffer_push(bounded_buffer_t *buffer, const log_item_t *item)
{
    pthread_mutex_lock(&buffer->mutex);

    while (buffer->count == LOG_BUFFER_CAPACITY && !buffer->shutting_down)
        pthread_cond_wait(&buffer->not_full, &buffer->mutex);

    if (buffer->shutting_down) {
        pthread_mutex_unlock(&buffer->mutex);
        return -1;
    }

    buffer->items[buffer->tail] = *item;
    buffer->tail = (buffer->tail + 1) % LOG_BUFFER_CAPACITY;
    buffer->count++;

    pthread_cond_signal(&buffer->not_empty);
    pthread_mutex_unlock(&buffer->mutex);
    return 0;
}

int bounded_buffer_pop(bounded_buffer_t *buffer, log_item_t *item)
{
    pthread_mutex_lock(&buffer->mutex);

    while (buffer->count == 0 && !buffer->shutting_down)
        pthread_cond_wait(&buffer->not_empty, &buffer->mutex);

    if (buffer->count == 0 && buffer->shutting_down) {
        pthread_mutex_unlock(&buffer->mutex);
        return -1;
    }

    *item = buffer->items[buffer->head];
    buffer->head = (buffer->head + 1) % LOG_BUFFER_CAPACITY;
    buffer->count--;

    pthread_cond_signal(&buffer->not_full);
    pthread_mutex_unlock(&buffer->mutex);
    return 0;
}

static void safe_close(int *fd)
{
    if (*fd >= 0) {
        close(*fd);
        *fd = -1;
    }
}

static void copy_string(char *dst, size_t dst_size, const char *src)
{
    if (dst_size == 0)
        return;

    snprintf(dst, dst_size, "%s", src ? src : "");
}

static void close_extra_fds(void)
{
    long max_fd = sysconf(_SC_OPEN_MAX);
    int fd;

    if (max_fd < 0)
        max_fd = 1024;

    for (fd = 3; fd < max_fd; fd++)
        close(fd);
}

static int write_full(int fd, const void *buf, size_t len)
{
    const char *cursor = buf;

    while (len > 0) {
        ssize_t written = write(fd, cursor, len);
        if (written < 0) {
            if (errno == EINTR)
                continue;
            return -1;
        }

        cursor += written;
        len -= (size_t)written;
    }

    return 0;
}

static int send_text(int fd, const char *fmt, ...)
{
    char buffer[4096];
    va_list ap;
    int length;

    va_start(ap, fmt);
    length = vsnprintf(buffer, sizeof(buffer), fmt, ap);
    va_end(ap);

    if (length < 0)
        return -1;

    if ((size_t)length >= sizeof(buffer))
        length = (int)sizeof(buffer) - 1;

    return write_full(fd, buffer, (size_t)length);
}

static int ensure_log_dir(void)
{
    if (mkdir(LOG_DIR, 0755) == 0 || errno == EEXIST)
        return 0;
    return -1;
}

static int build_log_path(const char *container_id, char *path, size_t path_size)
{
    int rc = snprintf(path, path_size, "%s/%s.log", LOG_DIR, container_id);
    if (rc < 0 || (size_t)rc >= path_size) {
        errno = ENAMETOOLONG;
        return -1;
    }

    return 0;
}

static int container_is_live(const container_record_t *record)
{
    return record->state == CONTAINER_STARTING || record->state == CONTAINER_RUNNING;
}

static int canonicalize_existing_dir(const char *input, char *resolved, size_t resolved_size)
{
    struct stat st;

    if (!realpath(input, resolved))
        return -1;

    if (stat(resolved, &st) < 0)
        return -1;

    if (!S_ISDIR(st.st_mode)) {
        errno = ENOTDIR;
        return -1;
    }

    if (strlen(resolved) >= resolved_size) {
        errno = ENAMETOOLONG;
        return -1;
    }

    return 0;
}

static container_record_t *find_container_by_id(supervisor_ctx_t *ctx, const char *id)
{
    container_record_t *record;

    for (record = ctx->containers; record; record = record->next) {
        if (strncmp(record->id, id, sizeof(record->id)) == 0)
            return record;
    }

    return NULL;
}

static container_record_t *find_container_by_pid(supervisor_ctx_t *ctx, pid_t pid)
{
    container_record_t *record;

    for (record = ctx->containers; record; record = record->next) {
        if (record->host_pid == pid)
            return record;
    }

    return NULL;
}

static int rootfs_in_use(supervisor_ctx_t *ctx, const char *canonical_rootfs)
{
    container_record_t *record;

    for (record = ctx->containers; record; record = record->next) {
        if (!container_is_live(record))
            continue;

        if (strncmp(record->canonical_rootfs,
                    canonical_rootfs,
                    sizeof(record->canonical_rootfs)) == 0)
            return 1;
    }

    return 0;
}

static int format_started_at(time_t started_at, char *buffer, size_t buffer_size)
{
    struct tm tm_buf;

    if (started_at == 0) {
        if (snprintf(buffer, buffer_size, "-") >= (int)buffer_size)
            return -1;
        return 0;
    }

    if (!localtime_r(&started_at, &tm_buf))
        return -1;

    if (strftime(buffer, buffer_size, "%Y-%m-%d %H:%M:%S", &tm_buf) == 0)
        return -1;

    return 0;
}

static int final_exit_status(const container_record_t *record)
{
    if (record->exit_signal > 0)
        return 128 + record->exit_signal;
    return record->exit_code;
}

static void supervisor_signal_handler(int signo)
{
    if (signo == SIGCHLD)
        g_supervisor_sigchld_pending = 1;
    else
        g_supervisor_stop_requested = 1;
}

static void run_client_signal_handler(int signo)
{
    (void)signo;
    g_run_client_stop_requested = 1;
}

static int install_supervisor_signal_handlers(void)
{
    struct sigaction sa;

    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = supervisor_signal_handler;
    sigemptyset(&sa.sa_mask);

    if (sigaction(SIGCHLD, &sa, NULL) < 0)
        return -1;
    if (sigaction(SIGINT, &sa, NULL) < 0)
        return -1;
    if (sigaction(SIGTERM, &sa, NULL) < 0)
        return -1;

    return 0;
}

static int install_run_client_signal_handlers(struct sigaction *old_int,
                                              struct sigaction *old_term)
{
    struct sigaction sa;

    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = run_client_signal_handler;
    sigemptyset(&sa.sa_mask);

    if (sigaction(SIGINT, &sa, old_int) < 0)
        return -1;
    if (sigaction(SIGTERM, &sa, old_term) < 0) {
        sigaction(SIGINT, old_int, NULL);
        return -1;
    }

    return 0;
}

static void restore_run_client_signal_handlers(const struct sigaction *old_int,
                                               const struct sigaction *old_term)
{
    sigaction(SIGINT, old_int, NULL);
    sigaction(SIGTERM, old_term, NULL);
}

void *logging_thread(void *arg)
{
    supervisor_ctx_t *ctx = arg;
    log_item_t item;

    while (bounded_buffer_pop(&ctx->log_buffer, &item) == 0) {
        int fd;
        char path[PATH_MAX];

        if (ensure_log_dir() < 0) {
            perror("mkdir logs");
            continue;
        }

        if (build_log_path(item.container_id, path, sizeof(path)) < 0) {
            perror("build_log_path");
            continue;
        }

        fd = open(path, O_WRONLY | O_CREAT | O_APPEND, 0644);
        if (fd < 0) {
            perror("open log file");
            continue;
        }

        if (write_full(fd, item.data, item.length) < 0)
            perror("write log file");

        close(fd);
    }

    return NULL;
}

static void *producer_thread_main(void *arg)
{
    producer_arg_t *producer = arg;
    log_item_t item;

    memset(&item, 0, sizeof(item));
    copy_string(item.container_id, sizeof(item.container_id), producer->record->id);

    for (;;) {
        ssize_t bytes_read = read(producer->read_fd, item.data, sizeof(item.data));
        if (bytes_read < 0) {
            if (errno == EINTR)
                continue;
            break;
        }

        if (bytes_read == 0)
            break;

        item.length = (size_t)bytes_read;
        if (bounded_buffer_push(&producer->ctx->log_buffer, &item) != 0)
            break;
    }

    close(producer->read_fd);

    producer->record->producer_pipe_fd = -1;

    free(producer);
    return NULL;
}

int child_fn(void *arg)
{
    child_config_t *cfg = arg;

    if (sethostname(cfg->id, strlen(cfg->id)) < 0)
        perror("sethostname");

    if (cfg->nice_value != 0) {
        errno = 0;
        if (nice(cfg->nice_value) == -1 && errno != 0)
            perror("nice");
    }

    if (dup2(cfg->log_write_fd, STDOUT_FILENO) < 0 ||
        dup2(cfg->log_write_fd, STDERR_FILENO) < 0) {
        perror("dup2");
        return 1;
    }

    if (cfg->log_write_fd > STDERR_FILENO)
        close(cfg->log_write_fd);

    close_extra_fds();

    if (mount(NULL, "/", NULL, MS_REC | MS_PRIVATE, NULL) < 0) {
        perror("mount private");
        return 1;
    }

    if (chdir(cfg->rootfs) < 0) {
        perror("chdir rootfs");
        return 1;
    }

    if (chroot(".") < 0) {
        perror("chroot");
        return 1;
    }

    if (chdir("/") < 0) {
        perror("chdir /");
        return 1;
    }

    if (mkdir("/proc", 0555) < 0 && errno != EEXIST) {
        perror("mkdir /proc");
        return 1;
    }

    if (mount("proc", "/proc", "proc", 0, NULL) < 0) {
        perror("mount /proc");
        return 1;
    }

    execl("/bin/sh", "sh", "-lc", cfg->command, (char *)NULL);
    perror("execl");
    return 127;
}

int register_with_monitor(int monitor_fd,
                          const char *container_id,
                          pid_t host_pid,
                          unsigned long soft_limit_bytes,
                          unsigned long hard_limit_bytes)
{
    struct monitor_request req;

    memset(&req, 0, sizeof(req));
    req.pid = host_pid;
    req.soft_limit_bytes = soft_limit_bytes;
    req.hard_limit_bytes = hard_limit_bytes;
    copy_string(req.container_id, sizeof(req.container_id), container_id);

    if (ioctl(monitor_fd, MONITOR_REGISTER, &req) < 0)
        return -1;

    return 0;
}

int unregister_from_monitor(int monitor_fd, const char *container_id, pid_t host_pid)
{
    struct monitor_request req;

    memset(&req, 0, sizeof(req));
    req.pid = host_pid;
    copy_string(req.container_id, sizeof(req.container_id), container_id);

    if (ioctl(monitor_fd, MONITOR_UNREGISTER, &req) < 0)
        return -1;

    return 0;
}

static int connect_to_supervisor(void)
{
    int fd;
    struct sockaddr_un addr;

    fd = socket(AF_UNIX, SOCK_STREAM, 0);
    if (fd < 0)
        return -1;

    memset(&addr, 0, sizeof(addr));
    addr.sun_family = AF_UNIX;
    copy_string(addr.sun_path, sizeof(addr.sun_path), CONTROL_PATH);

    if (connect(fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        close(fd);
        return -1;
    }

    return fd;
}

static int read_full(int fd, void *buf, size_t len)
{
    char *cursor = buf;

    while (len > 0) {
        ssize_t bytes_read = read(fd, cursor, len);
        if (bytes_read < 0) {
            if (errno == EINTR)
                continue;
            return -1;
        }

        if (bytes_read == 0)
            return -1;

        cursor += bytes_read;
        len -= (size_t)bytes_read;
    }

    return 0;
}

static int send_status_marker(int fd, int status)
{
    return send_text(fd, "__STATUS__=%d\n", status);
}

static int send_exit_status_marker(int fd, int status)
{
    return send_text(fd, "__EXIT_STATUS__=%d\n", status);
}

static int send_client_stop_request(const char *container_id)
{
    control_request_t req;
    int fd;
    char discard[1024];

    fd = connect_to_supervisor();
    if (fd < 0)
        return -1;

    memset(&req, 0, sizeof(req));
    req.kind = CMD_STOP;
    copy_string(req.container_id, sizeof(req.container_id), container_id);

    if (write_full(fd, &req, sizeof(req)) < 0) {
        close(fd);
        return -1;
    }

    while (read(fd, discard, sizeof(discard)) > 0)
        ;

    close(fd);
    return 0;
}

static void process_client_line(const char *line,
                                int *request_status,
                                int *have_request_status,
                                int *exit_status,
                                int *have_exit_status)
{
    if (strncmp(line, "__STATUS__=", 11) == 0) {
        *request_status = atoi(line + 11);
        *have_request_status = 1;
        return;
    }

    if (strncmp(line, "__EXIT_STATUS__=", 16) == 0) {
        *exit_status = atoi(line + 16);
        *have_exit_status = 1;
        return;
    }

    fprintf((*have_request_status && *request_status == 0) ? stdout : stderr,
            "%s\n",
            line);
}

static int drain_response_stream(int fd, int is_run, const char *container_id)
{
    char input_buffer[1024];
    char line_buffer[8192];
    size_t line_length = 0;
    int request_status = 1;
    int have_request_status = 0;
    int exit_status = 1;
    int have_exit_status = 0;
    int stop_forwarded = 0;

    line_buffer[0] = '\0';

    for (;;) {
        struct pollfd pfd;
        int poll_rc;

        pfd.fd = fd;
        pfd.events = POLLIN;
        pfd.revents = 0;

        poll_rc = poll(&pfd, 1, 250);
        if (poll_rc < 0) {
            if (errno == EINTR)
                poll_rc = 0;
            else
                break;
        }

        if (is_run && g_run_client_stop_requested && !stop_forwarded) {
            send_client_stop_request(container_id);
            stop_forwarded = 1;
        }

        if (poll_rc == 0)
            continue;

        if (pfd.revents & (POLLIN | POLLHUP)) {
            ssize_t bytes_read = read(fd, input_buffer, sizeof(input_buffer));
            size_t offset = 0;

            if (bytes_read < 0) {
                if (errno == EINTR)
                    continue;
                break;
            }

            if (bytes_read == 0)
                break;

            while (offset < (size_t)bytes_read) {
                size_t remaining = (size_t)bytes_read - offset;
                char *newline = memchr(input_buffer + offset, '\n', remaining);
                size_t chunk = newline ? (size_t)(newline - (input_buffer + offset))
                                       : remaining;

                if (line_length + chunk >= sizeof(line_buffer))
                    chunk = sizeof(line_buffer) - line_length - 1;

                memcpy(line_buffer + line_length, input_buffer + offset, chunk);
                line_length += chunk;
                line_buffer[line_length] = '\0';
                offset += chunk;

                if (newline) {
                    process_client_line(line_buffer,
                                        &request_status,
                                        &have_request_status,
                                        &exit_status,
                                        &have_exit_status);
                    line_length = 0;
                    line_buffer[0] = '\0';
                    offset++;
                }
            }
        }
    }

    if (line_length > 0) {
        process_client_line(line_buffer,
                            &request_status,
                            &have_request_status,
                            &exit_status,
                            &have_exit_status);
    }

    if (is_run && have_exit_status)
        return exit_status;

    if (have_request_status)
        return request_status;

    return 1;
}

static int send_control_request(const control_request_t *req)
{
    int fd;
    int rc;

    fd = connect_to_supervisor();
    if (fd < 0) {
        perror("connect supervisor");
        fprintf(stderr, "Is the supervisor running at %s?\n", CONTROL_PATH);
        return 1;
    }

    if (write_full(fd, req, sizeof(*req)) < 0) {
        perror("write request");
        close(fd);
        return 1;
    }

    rc = drain_response_stream(fd, req->kind == CMD_RUN, req->container_id);
    close(fd);
    return rc;
}

static int open_control_server(void)
{
    int fd;
    struct sockaddr_un addr;

    unlink(CONTROL_PATH);

    fd = socket(AF_UNIX, SOCK_STREAM, 0);
    if (fd < 0)
        return -1;

    memset(&addr, 0, sizeof(addr));
    addr.sun_family = AF_UNIX;
    copy_string(addr.sun_path, sizeof(addr.sun_path), CONTROL_PATH);

    if (bind(fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        close(fd);
        return -1;
    }

    if (listen(fd, 16) < 0) {
        close(fd);
        unlink(CONTROL_PATH);
        return -1;
    }

    return fd;
}

static void notify_waiting_client(container_record_t *record)
{
    int wait_fd = record->wait_client_fd;

    if (wait_fd < 0)
        return;

    record->wait_client_fd = -1;
    send_text(wait_fd,
              "container %s finished state=%s reason=%s exit_code=%d signal=%d log=%s\n",
              record->id,
              state_to_string(record->state),
              final_reason_to_string(record->final_reason),
              record->exit_code,
              record->exit_signal,
              record->log_path);
    send_exit_status_marker(wait_fd, final_exit_status(record));
    close(wait_fd);
}

static void maybe_unregister_monitor(supervisor_ctx_t *ctx, container_record_t *record)
{
    if (ctx->monitor_fd < 0)
        return;

    if (unregister_from_monitor(ctx->monitor_fd, record->id, record->host_pid) < 0 &&
        errno != ENOENT) {
        perror("unregister_from_monitor");
    }
}

static void mark_container_exit(supervisor_ctx_t *ctx,
                                container_record_t *record,
                                int status)
{
    pthread_t producer_thread;
    int join_thread = 0;
    void *child_stack = NULL;

    if (WIFEXITED(status)) {
        record->exit_code = WEXITSTATUS(status);
        record->exit_signal = 0;
        record->state = record->stop_requested ? CONTAINER_STOPPED : CONTAINER_EXITED;
        record->final_reason = record->stop_requested ? FINAL_REASON_STOPPED
                                                      : FINAL_REASON_EXITED;
    } else if (WIFSIGNALED(status)) {
        record->exit_code = 0;
        record->exit_signal = WTERMSIG(status);
        if (record->stop_requested) {
            record->state = CONTAINER_STOPPED;
            record->final_reason = FINAL_REASON_STOPPED;
        } else if (record->exit_signal == SIGKILL) {
            record->state = CONTAINER_KILLED;
            record->final_reason = FINAL_REASON_HARD_LIMIT_KILLED;
        } else {
            record->state = CONTAINER_KILLED;
            record->final_reason = FINAL_REASON_SIGNALED;
        }
    }

    maybe_unregister_monitor(ctx, record);

    if (record->producer_thread_started && !record->producer_thread_joined) {
        producer_thread = record->producer_thread;
        record->producer_thread_joined = 1;
        join_thread = 1;
    }

    child_stack = record->child_stack;
    record->child_stack = NULL;

    if (join_thread)
        pthread_join(producer_thread, NULL);

    notify_waiting_client(record);

    if (child_stack)
        free(child_stack);
}

static void reap_children(supervisor_ctx_t *ctx)
{
    for (;;) {
        int status = 0;
        pid_t pid = waitpid(-1, &status, WNOHANG);

        if (pid <= 0)
            break;

        pthread_mutex_lock(&ctx->metadata_lock);
        {
            container_record_t *record = find_container_by_pid(ctx, pid);
            if (record)
                mark_container_exit(ctx, record, status);
        }
        pthread_mutex_unlock(&ctx->metadata_lock);
    }
}

static int stop_container_process(container_record_t *record)
{
    int waited_ms = 0;

    record->stop_requested = 1;

    if (kill(record->host_pid, SIGTERM) < 0 && errno != ESRCH)
        return -1;

    while (waited_ms < STOP_GRACE_MS) {
        if (kill(record->host_pid, 0) < 0 && errno == ESRCH)
            return 0;

        usleep(100 * 1000);
        waited_ms += 100;
    }

    if (kill(record->host_pid, SIGKILL) < 0 && errno != ESRCH)
        return -1;

    return 0;
}

static int launch_container(supervisor_ctx_t *ctx,
                            const control_request_t *req,
                            int client_fd,
                            int keep_open_for_run)
{
    container_record_t *record = NULL;
    child_config_t *child_cfg = NULL;
    producer_arg_t *producer_arg = NULL;
    void *child_stack = NULL;
    char canonical_rootfs[PATH_MAX];
    int pipe_fds[2] = {-1, -1};
    int clone_flags = CLONE_NEWNS | CLONE_NEWPID | CLONE_NEWUTS | SIGCHLD;
    pid_t child_pid;
    int log_fd = -1;
    int close_after = 1;

    if (req->container_id[0] == '\0' || req->command[0] == '\0') {
        send_status_marker(client_fd, 1);
        send_text(client_fd, "container id and command are required\n");
        return 1;
    }

    if (canonicalize_existing_dir(req->rootfs,
                                  canonical_rootfs,
                                  sizeof(canonical_rootfs)) < 0) {
        send_status_marker(client_fd, 1);
        send_text(client_fd, "invalid rootfs: %s\n", strerror(errno));
        return 1;
    }

    if (ensure_log_dir() < 0) {
        send_status_marker(client_fd, 1);
        send_text(client_fd, "failed to create log directory: %s\n", strerror(errno));
        return 1;
    }

    pthread_mutex_lock(&ctx->metadata_lock);
    {
        container_record_t *existing = find_container_by_id(ctx, req->container_id);

        if (existing && container_is_live(existing)) {
            pthread_mutex_unlock(&ctx->metadata_lock);
            send_status_marker(client_fd, 1);
            send_text(client_fd, "container id already in use: %s\n", req->container_id);
            return 1;
        }
    }

    if (rootfs_in_use(ctx, canonical_rootfs)) {
        pthread_mutex_unlock(&ctx->metadata_lock);
        send_status_marker(client_fd, 1);
        send_text(client_fd,
                  "container rootfs already in use by a live container: %s\n",
                  canonical_rootfs);
        return 1;
    }
    pthread_mutex_unlock(&ctx->metadata_lock);

    record = calloc(1, sizeof(*record));
    child_cfg = calloc(1, sizeof(*child_cfg));
    producer_arg = calloc(1, sizeof(*producer_arg));
    child_stack = malloc(STACK_SIZE);
    if (!record || !child_cfg || !producer_arg || !child_stack) {
        send_status_marker(client_fd, 1);
        send_text(client_fd, "memory allocation failed\n");
        free(record);
        free(child_cfg);
        free(producer_arg);
        free(child_stack);
        return 1;
    }

    if (pipe(pipe_fds) < 0) {
        send_status_marker(client_fd, 1);
        send_text(client_fd, "pipe creation failed: %s\n", strerror(errno));
        free(record);
        free(child_cfg);
        free(producer_arg);
        free(child_stack);
        return 1;
    }

    memset(record, 0, sizeof(*record));
    copy_string(record->id, sizeof(record->id), req->container_id);
    record->started_at = time(NULL);
    record->state = CONTAINER_STARTING;
    record->final_reason = FINAL_REASON_RUNNING;
    record->soft_limit_bytes = req->soft_limit_bytes;
    record->hard_limit_bytes = req->hard_limit_bytes;
    record->wait_client_fd = keep_open_for_run ? client_fd : -1;
    record->producer_pipe_fd = pipe_fds[0];
    record->child_stack = child_stack;
    copy_string(record->canonical_rootfs,
                sizeof(record->canonical_rootfs),
                canonical_rootfs);
    if (build_log_path(record->id, record->log_path, sizeof(record->log_path)) < 0) {
        send_status_marker(client_fd, 1);
        send_text(client_fd, "failed to build log path\n");
        safe_close(&pipe_fds[0]);
        safe_close(&pipe_fds[1]);
        free(record);
        free(child_cfg);
        free(producer_arg);
        free(child_stack);
        return 1;
    }

    log_fd = open(record->log_path, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (log_fd < 0) {
        send_status_marker(client_fd, 1);
        send_text(client_fd, "failed to prepare log file: %s\n", strerror(errno));
        safe_close(&pipe_fds[0]);
        safe_close(&pipe_fds[1]);
        free(record);
        free(child_cfg);
        free(producer_arg);
        free(child_stack);
        return 1;
    }
    close(log_fd);

    memset(child_cfg, 0, sizeof(*child_cfg));
    copy_string(child_cfg->id, sizeof(child_cfg->id), req->container_id);
    copy_string(child_cfg->rootfs, sizeof(child_cfg->rootfs), canonical_rootfs);
    copy_string(child_cfg->command, sizeof(child_cfg->command), req->command);
    child_cfg->nice_value = req->nice_value;
    child_cfg->log_write_fd = pipe_fds[1];

    child_pid = clone(child_fn,
                      (char *)child_stack + STACK_SIZE,
                      clone_flags,
                      child_cfg);
    if (child_pid < 0) {
        send_status_marker(client_fd, 1);
        send_text(client_fd, "clone failed: %s\n", strerror(errno));
        safe_close(&pipe_fds[0]);
        safe_close(&pipe_fds[1]);
        free(record);
        free(child_cfg);
        free(producer_arg);
        free(child_stack);
        return 1;
    }

    record->host_pid = child_pid;
    record->state = CONTAINER_RUNNING;

    safe_close(&pipe_fds[1]);

    if (ctx->monitor_fd >= 0 &&
        register_with_monitor(ctx->monitor_fd,
                              record->id,
                              record->host_pid,
                              record->soft_limit_bytes,
                              record->hard_limit_bytes) < 0) {
        int status = 0;

        kill(child_pid, SIGKILL);
        waitpid(child_pid, &status, 0);
        send_status_marker(client_fd, 1);
        send_text(client_fd,
                  "failed to register container with memory monitor: %s\n",
                  strerror(errno));
        safe_close(&pipe_fds[0]);
        free(record);
        free(child_cfg);
        free(producer_arg);
        free(child_stack);
        return 1;
    }

    producer_arg->ctx = ctx;
    producer_arg->record = record;
    producer_arg->read_fd = pipe_fds[0];

    if (pthread_create(&record->producer_thread,
                       NULL,
                       producer_thread_main,
                       producer_arg) != 0) {
        int status = 0;

        maybe_unregister_monitor(ctx, record);
        kill(child_pid, SIGKILL);
        waitpid(child_pid, &status, 0);
        send_status_marker(client_fd, 1);
        send_text(client_fd, "failed to start log producer thread\n");
        safe_close(&pipe_fds[0]);
        free(record);
        free(child_cfg);
        free(producer_arg);
        free(child_stack);
        return 1;
    }

    record->producer_thread_started = 1;
    free(child_cfg);

    pthread_mutex_lock(&ctx->metadata_lock);
    record->next = ctx->containers;
    ctx->containers = record;
    pthread_mutex_unlock(&ctx->metadata_lock);

    send_status_marker(client_fd, 0);
    send_text(client_fd,
              "container %s started pid=%d rootfs=%s log=%s soft=%luMiB hard=%luMiB nice=%d\n",
              record->id,
              record->host_pid,
              record->canonical_rootfs,
              record->log_path,
              record->soft_limit_bytes >> 20,
              record->hard_limit_bytes >> 20,
              req->nice_value);

    if (keep_open_for_run)
        close_after = 0;

    return close_after;
}

static int handle_ps(supervisor_ctx_t *ctx, int client_fd)
{
    container_record_t *record;

    send_status_marker(client_fd, 0);
    send_text(client_fd,
              "ID\tPID\tSTATE\tREASON\tSOFT(MiB)\tHARD(MiB)\tEXIT\tSIGNAL\tSTARTED\tLOG\n");

    pthread_mutex_lock(&ctx->metadata_lock);
    if (!ctx->containers)
        send_text(client_fd, "(no containers tracked)\n");

    for (record = ctx->containers; record; record = record->next) {
        char started_at[64];

        if (format_started_at(record->started_at, started_at, sizeof(started_at)) < 0)
            snprintf(started_at, sizeof(started_at), "-");

        send_text(client_fd,
                  "%s\t%d\t%s\t%s\t%lu\t%lu\t%d\t%d\t%s\t%s\n",
                  record->id,
                  record->host_pid,
                  state_to_string(record->state),
                  final_reason_to_string(record->final_reason),
                  record->soft_limit_bytes >> 20,
                  record->hard_limit_bytes >> 20,
                  record->exit_code,
                  record->exit_signal,
                  started_at,
                  record->log_path);
    }
    pthread_mutex_unlock(&ctx->metadata_lock);

    return 1;
}

static int handle_logs(supervisor_ctx_t *ctx, const control_request_t *req, int client_fd)
{
    container_record_t *record;
    char log_path[PATH_MAX];
    int fd;
    char buffer[1024];
    ssize_t bytes_read;

    (void)ctx;

    pthread_mutex_lock(&ctx->metadata_lock);
    record = find_container_by_id(ctx, req->container_id);
    if (record) {
        copy_string(log_path, sizeof(log_path), record->log_path);
    } else if (build_log_path(req->container_id, log_path, sizeof(log_path)) < 0) {
        pthread_mutex_unlock(&ctx->metadata_lock);
        send_status_marker(client_fd, 1);
        send_text(client_fd, "failed to build log path for %s\n", req->container_id);
        return 1;
    }
    pthread_mutex_unlock(&ctx->metadata_lock);

    fd = open(log_path, O_RDONLY);
    if (fd < 0) {
        send_status_marker(client_fd, 1);
        send_text(client_fd, "log file not found for container %s\n", req->container_id);
        return 1;
    }

    send_status_marker(client_fd, 0);
    while ((bytes_read = read(fd, buffer, sizeof(buffer))) > 0) {
        if (write_full(client_fd, buffer, (size_t)bytes_read) < 0)
            break;
    }

    close(fd);
    return 1;
}

static int handle_stop(supervisor_ctx_t *ctx, const control_request_t *req, int client_fd)
{
    container_record_t *record;

    pthread_mutex_lock(&ctx->metadata_lock);
    record = find_container_by_id(ctx, req->container_id);
    if (!record) {
        pthread_mutex_unlock(&ctx->metadata_lock);
        send_status_marker(client_fd, 1);
        send_text(client_fd, "unknown container: %s\n", req->container_id);
        return 1;
    }

    if (!container_is_live(record)) {
        pthread_mutex_unlock(&ctx->metadata_lock);
        send_status_marker(client_fd, 0);
        send_text(client_fd,
                  "container %s is already in state %s\n",
                  record->id,
                  state_to_string(record->state));
        return 1;
    }

    if (stop_container_process(record) < 0) {
        pthread_mutex_unlock(&ctx->metadata_lock);
        send_status_marker(client_fd, 1);
        send_text(client_fd,
                  "failed to stop container %s: %s\n",
                  record->id,
                  strerror(errno));
        return 1;
    }

    pthread_mutex_unlock(&ctx->metadata_lock);
    send_status_marker(client_fd, 0);
    send_text(client_fd, "stop requested for container %s\n", req->container_id);
    return 1;
}

static int handle_control_request(supervisor_ctx_t *ctx, int client_fd)
{
    control_request_t req;

    if (read_full(client_fd, &req, sizeof(req)) < 0) {
        send_status_marker(client_fd, 1);
        send_text(client_fd, "failed to read control request\n");
        return 1;
    }

    reap_children(ctx);

    switch (req.kind) {
    case CMD_START:
        return launch_container(ctx, &req, client_fd, 0);
    case CMD_RUN:
        return launch_container(ctx, &req, client_fd, 1);
    case CMD_PS:
        return handle_ps(ctx, client_fd);
    case CMD_LOGS:
        return handle_logs(ctx, &req, client_fd);
    case CMD_STOP:
        return handle_stop(ctx, &req, client_fd);
    default:
        send_status_marker(client_fd, 1);
        send_text(client_fd, "unsupported command kind: %d\n", req.kind);
        return 1;
    }
}

static void free_all_records(supervisor_ctx_t *ctx)
{
    container_record_t *record = ctx->containers;

    while (record) {
        container_record_t *next = record->next;

        if (record->wait_client_fd >= 0)
            close(record->wait_client_fd);

        if (record->producer_thread_started && !record->producer_thread_joined) {
            pthread_join(record->producer_thread, NULL);
            record->producer_thread_joined = 1;
        }

        if (record->child_stack)
            free(record->child_stack);

        free(record);
        record = next;
    }

    ctx->containers = NULL;
}

static void stop_all_live_containers(supervisor_ctx_t *ctx)
{
    container_record_t *record;

    pthread_mutex_lock(&ctx->metadata_lock);
    for (record = ctx->containers; record; record = record->next) {
        if (!container_is_live(record))
            continue;

        stop_container_process(record);
    }
    pthread_mutex_unlock(&ctx->metadata_lock);
}

static void wait_for_all_children(supervisor_ctx_t *ctx)
{
    for (;;) {
        int status = 0;
        pid_t pid = waitpid(-1, &status, 0);

        if (pid < 0) {
            if (errno == EINTR)
                continue;
            if (errno == ECHILD)
                break;
            perror("waitpid");
            break;
        }

        pthread_mutex_lock(&ctx->metadata_lock);
        {
            container_record_t *record = find_container_by_pid(ctx, pid);
            if (record)
                mark_container_exit(ctx, record, status);
        }
        pthread_mutex_unlock(&ctx->metadata_lock);
    }
}

static int run_supervisor(const char *rootfs)
{
    supervisor_ctx_t ctx;
    int rc;

    memset(&ctx, 0, sizeof(ctx));
    ctx.server_fd = -1;
    ctx.monitor_fd = -1;

    if (canonicalize_existing_dir(rootfs, ctx.base_rootfs, sizeof(ctx.base_rootfs)) < 0) {
        perror("base rootfs");
        return 1;
    }

    rc = pthread_mutex_init(&ctx.metadata_lock, NULL);
    if (rc != 0) {
        errno = rc;
        perror("pthread_mutex_init");
        return 1;
    }

    rc = bounded_buffer_init(&ctx.log_buffer);
    if (rc != 0) {
        errno = rc;
        perror("bounded_buffer_init");
        pthread_mutex_destroy(&ctx.metadata_lock);
        return 1;
    }

    if (ensure_log_dir() < 0)
        perror("mkdir logs");

    ctx.monitor_fd = open("/dev/container_monitor", O_RDWR);
    if (ctx.monitor_fd < 0) {
        fprintf(stderr,
                "Warning: /dev/container_monitor unavailable, memory monitoring disabled: %s\n",
                strerror(errno));
    }

    ctx.server_fd = open_control_server();
    if (ctx.server_fd < 0) {
        perror("open_control_server");
        safe_close(&ctx.monitor_fd);
        bounded_buffer_destroy(&ctx.log_buffer);
        pthread_mutex_destroy(&ctx.metadata_lock);
        return 1;
    }

    if (install_supervisor_signal_handlers() < 0) {
        perror("sigaction");
        safe_close(&ctx.server_fd);
        unlink(CONTROL_PATH);
        safe_close(&ctx.monitor_fd);
        bounded_buffer_destroy(&ctx.log_buffer);
        pthread_mutex_destroy(&ctx.metadata_lock);
        return 1;
    }

    rc = pthread_create(&ctx.logger_thread, NULL, logging_thread, &ctx);
    if (rc != 0) {
        errno = rc;
        perror("pthread_create logger");
        safe_close(&ctx.server_fd);
        unlink(CONTROL_PATH);
        safe_close(&ctx.monitor_fd);
        bounded_buffer_destroy(&ctx.log_buffer);
        pthread_mutex_destroy(&ctx.metadata_lock);
        return 1;
    }

    fprintf(stderr,
            "Supervisor listening on %s using base rootfs %s\n",
            CONTROL_PATH,
            ctx.base_rootfs);

    while (!ctx.should_stop) {
        int client_fd;

        if (g_supervisor_sigchld_pending) {
            g_supervisor_sigchld_pending = 0;
            reap_children(&ctx);
        }

        if (g_supervisor_stop_requested) {
            ctx.should_stop = 1;
            break;
        }

        client_fd = accept(ctx.server_fd, NULL, NULL);
        if (client_fd < 0) {
            if (errno == EINTR)
                continue;
            perror("accept");
            break;
        }

        if (handle_control_request(&ctx, client_fd))
            close(client_fd);
    }

    safe_close(&ctx.server_fd);
    unlink(CONTROL_PATH);

    stop_all_live_containers(&ctx);
    wait_for_all_children(&ctx);

    bounded_buffer_begin_shutdown(&ctx.log_buffer);
    pthread_join(ctx.logger_thread, NULL);

    free_all_records(&ctx);
    safe_close(&ctx.monitor_fd);
    bounded_buffer_destroy(&ctx.log_buffer);
    pthread_mutex_destroy(&ctx.metadata_lock);
    return 0;
}

static int cmd_start(int argc, char *argv[])
{
    control_request_t req;

    if (argc < 5) {
        fprintf(stderr,
                "Usage: %s start <id> <container-rootfs> <command> [--soft-mib N] [--hard-mib N] [--nice N]\n",
                argv[0]);
        return 1;
    }

    memset(&req, 0, sizeof(req));
    req.kind = CMD_START;
    copy_string(req.container_id, sizeof(req.container_id), argv[2]);
    copy_string(req.rootfs, sizeof(req.rootfs), argv[3]);
    copy_string(req.command, sizeof(req.command), argv[4]);
    req.soft_limit_bytes = DEFAULT_SOFT_LIMIT;
    req.hard_limit_bytes = DEFAULT_HARD_LIMIT;

    if (parse_optional_flags(&req, argc, argv, 5) != 0)
        return 1;

    return send_control_request(&req);
}

static int cmd_run(int argc, char *argv[])
{
    control_request_t req;
    struct sigaction old_int;
    struct sigaction old_term;
    int rc;

    if (argc < 5) {
        fprintf(stderr,
                "Usage: %s run <id> <container-rootfs> <command> [--soft-mib N] [--hard-mib N] [--nice N]\n",
                argv[0]);
        return 1;
    }

    memset(&req, 0, sizeof(req));
    req.kind = CMD_RUN;
    copy_string(req.container_id, sizeof(req.container_id), argv[2]);
    copy_string(req.rootfs, sizeof(req.rootfs), argv[3]);
    copy_string(req.command, sizeof(req.command), argv[4]);
    req.soft_limit_bytes = DEFAULT_SOFT_LIMIT;
    req.hard_limit_bytes = DEFAULT_HARD_LIMIT;

    if (parse_optional_flags(&req, argc, argv, 5) != 0)
        return 1;

    g_run_client_stop_requested = 0;
    if (install_run_client_signal_handlers(&old_int, &old_term) < 0) {
        perror("sigaction");
        return 1;
    }

    rc = send_control_request(&req);
    restore_run_client_signal_handlers(&old_int, &old_term);
    return rc;
}

static int cmd_ps(void)
{
    control_request_t req;

    memset(&req, 0, sizeof(req));
    req.kind = CMD_PS;
    return send_control_request(&req);
}

static int cmd_logs(int argc, char *argv[])
{
    control_request_t req;

    if (argc < 3) {
        fprintf(stderr, "Usage: %s logs <id>\n", argv[0]);
        return 1;
    }

    memset(&req, 0, sizeof(req));
    req.kind = CMD_LOGS;
    copy_string(req.container_id, sizeof(req.container_id), argv[2]);

    return send_control_request(&req);
}

static int cmd_stop(int argc, char *argv[])
{
    control_request_t req;

    if (argc < 3) {
        fprintf(stderr, "Usage: %s stop <id>\n", argv[0]);
        return 1;
    }

    memset(&req, 0, sizeof(req));
    req.kind = CMD_STOP;
    copy_string(req.container_id, sizeof(req.container_id), argv[2]);

    return send_control_request(&req);
}

int main(int argc, char *argv[])
{
    signal(SIGPIPE, SIG_IGN);

    if (argc < 2) {
        usage(argv[0]);
        return 1;
    }

    if (strcmp(argv[1], "supervisor") == 0) {
        if (argc < 3) {
            fprintf(stderr, "Usage: %s supervisor <base-rootfs>\n", argv[0]);
            return 1;
        }
        return run_supervisor(argv[2]);
    }

    if (strcmp(argv[1], "start") == 0)
        return cmd_start(argc, argv);

    if (strcmp(argv[1], "run") == 0)
        return cmd_run(argc, argv);

    if (strcmp(argv[1], "ps") == 0)
        return cmd_ps();

    if (strcmp(argv[1], "logs") == 0)
        return cmd_logs(argc, argv);

    if (strcmp(argv[1], "stop") == 0)
        return cmd_stop(argc, argv);

    usage(argv[0]);
    return 1;
}
