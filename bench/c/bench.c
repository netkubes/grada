/* librdkafka benchmark driver: same CLI and JSON output as the other drivers.
 *
 *   bench produce --brokers B --topic T --messages N --size S [--acks A]
 *                 [--linger-ms L] [--batch-size BYTES] [--compression C]
 *   bench consume --brokers B --topic T --messages N
 */
#include <librdkafka/rdkafka.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

static long long now_us(void) {
  struct timespec ts;
  clock_gettime(CLOCK_MONOTONIC, &ts);
  return (long long)ts.tv_sec * 1000000LL + ts.tv_nsec / 1000;
}

static long long *latencies;
static long acked, failed;

static void dr_cb(rd_kafka_t *rk, const rd_kafka_message_t *m, void *opaque) {
  if (m->err) { failed++; return; }
  long long sent = *(long long *)m->_private;
  latencies[acked++] = now_us() - sent;
  free(m->_private);
}

static int cmp(const void *a, const void *b) {
  long long x = *(const long long *)a, y = *(const long long *)b;
  return (x > y) - (x < y);
}

static const char *arg(int argc, char **argv, const char *name, const char *def) {
  for (int i = 2; i < argc - 1; i++) if (!strcmp(argv[i], name)) return argv[i + 1];
  return def;
}

static void set(rd_kafka_conf_t *c, const char *k, const char *v) {
  char err[512];
  if (rd_kafka_conf_set(c, k, v, err, sizeof err) != RD_KAFKA_CONF_OK) { fprintf(stderr, "%s\n", err); exit(1); }
}

static void report(const char *mode, long n, long size, long long us, long long *lat, long nl) {
  double s = us / 1e6;
  double p50 = 0, p99 = 0;
  if (nl > 0) { qsort(lat, nl, sizeof *lat, cmp); p50 = lat[nl / 2] / 1000.0; p99 = lat[(long)(nl * 0.99)] / 1000.0; }
  printf("{\"client\":\"librdkafka\",\"version\":\"%s\",\"mode\":\"%s\",\"messages\":%ld,\"bytes\":%ld,"
         "\"elapsed_ms\":%.1f,\"msgs_per_sec\":%.1f,\"mb_per_sec\":%.2f,\"p50_ms\":%.2f,\"p99_ms\":%.2f,\"errors\":%ld}\n",
         rd_kafka_version_str(), mode, n, n * size, us / 1000.0, n / s, n * size / s / 1048576.0, p50, p99, failed);
}

int main(int argc, char **argv) {
  if (argc < 2) return 2;
  const char *mode = argv[1];
  const char *brokers = arg(argc, argv, "--brokers", "localhost:9092");
  const char *topic = arg(argc, argv, "--topic", "bench");
  long n = atol(arg(argc, argv, "--messages", "1000000"));
  char errstr[512];
  rd_kafka_conf_t *conf = rd_kafka_conf_new();
  set(conf, "bootstrap.servers", brokers);

  if (!strcmp(mode, "produce")) {
    long size = atol(arg(argc, argv, "--size", "100"));
    set(conf, "acks", arg(argc, argv, "--acks", "1"));
    set(conf, "linger.ms", arg(argc, argv, "--linger-ms", "5"));
    set(conf, "batch.size", arg(argc, argv, "--batch-size", "16384"));
    set(conf, "compression.type", arg(argc, argv, "--compression", "none"));
    set(conf, "queue.buffering.max.messages", "1000000");
    rd_kafka_conf_set_dr_msg_cb(conf, dr_cb);
    rd_kafka_t *rk = rd_kafka_new(RD_KAFKA_PRODUCER, conf, errstr, sizeof errstr);
    if (!rk) { fprintf(stderr, "%s\n", errstr); return 1; }
    latencies = malloc(sizeof(long long) * n);
    // as Java's kafka-producer-perf-test: random A-Z, reused for every record
    char *payload = malloc(size);
    srand(42);
    for (long i = 0; i < size; i++) payload[i] = 'A' + rand() % 26;
    long long start = now_us();
    for (long i = 0; i < n; i++) {
      long long *t = malloc(sizeof *t);
      *t = now_us();
      while (rd_kafka_producev(rk, RD_KAFKA_V_TOPIC(topic), RD_KAFKA_V_VALUE(payload, size),
                               RD_KAFKA_V_OPAQUE(t), RD_KAFKA_V_END) == RD_KAFKA_RESP_ERR__QUEUE_FULL)
        rd_kafka_poll(rk, 10);
      rd_kafka_poll(rk, 0);
    }
    rd_kafka_flush(rk, 120000);
    report("produce", n, size, now_us() - start, latencies, acked);
    rd_kafka_destroy(rk);
  } else {
    // a new group per run, so no member of an earlier run delays the assignment
    char group[64];
    snprintf(group, sizeof group, "bench-c-%lld", now_us());
    set(conf, "group.id", arg(argc, argv, "--group", group));
    set(conf, "auto.offset.reset", "earliest");
    set(conf, "enable.auto.commit", "false");
    rd_kafka_t *rk = rd_kafka_new(RD_KAFKA_CONSUMER, conf, errstr, sizeof errstr);
    rd_kafka_poll_set_consumer(rk);
    rd_kafka_topic_partition_list_t *t = rd_kafka_topic_partition_list_new(1);
    rd_kafka_topic_partition_list_add(t, topic, RD_KAFKA_PARTITION_UA);
    rd_kafka_subscribe(rk, t);
    long got = 0, bytes = 0;
    long long start = 0;
    while (got < n) {
      rd_kafka_message_t *m = rd_kafka_consumer_poll(rk, 1000);
      if (!m) continue;
      if (!m->err) { if (!start) start = now_us(); got++; bytes += m->len; }
      rd_kafka_message_destroy(m);
    }
    report("consume", got, got ? bytes / got : 0, now_us() - start, NULL, 0);
    rd_kafka_consumer_close(rk);
    rd_kafka_destroy(rk);
  }
  return 0;
}
