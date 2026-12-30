// A simulated line for UDP on 127.0.0.1, for machines whose kernel can't do it with tc:
//   link <delay one way in ms> <loss in %> <Mbit/s, 0 for no limit> <buffer in ms> <listen port>:<server port>...
// Each pair of ports is a flow. All flows share the line, which has a buffer for each direction.
// Once a second, it writes a line for each flow with what came from its server so far:
//   flow <index> <packets> <lost> <dropped by the full buffer> <bytes> <sum of the waits in the buffer in ms>
// SEED in the environment gives other losses.
#define _GNU_SOURCE
#include <arpa/inet.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <sys/timerfd.h>
#include <time.h>
#include <unistd.h>

enum { MAX_FLOWS = 8, MAX_CLIENTS = 256, MAX_PACKETS = 1 << 17, TIMER = 1000, LISTENER = 1010, UP = 0, DOWN = 1 };

typedef struct {
  uint64_t arrives;
  int socket;
  struct sockaddr_in to; // Empty if the socket is connected.
  int length;
  unsigned char data[1600];
} Packet;

typedef struct {
  Packet *packets; // A ring.
  unsigned first, next;
  uint64_t busy_until;
} Direction;

typedef struct {
  int listener;
  struct sockaddr_in server;
  uint64_t packets, lost, dropped, bytes;
  double waits;
} Flow;

typedef struct {
  int socket, flow;
  struct sockaddr_in address;
} Client;

static Direction directions[2];
static Flow flows[MAX_FLOWS];
static Client clients[MAX_CLIENTS];
static int flow_count, client_count, epoll;
static double loss, bits_per_second;
static uint64_t delay, buffer, seed = 88172645463325252ull;

static uint64_t now(void) {
  struct timespec time;
  clock_gettime(CLOCK_MONOTONIC, &time);
  return time.tv_sec * 1000000000ull + time.tv_nsec;
}

static double random_share(void) { // xorshift64
  seed ^= seed << 13;
  seed ^= seed >> 7;
  seed ^= seed << 17;
  return (seed >> 11) * (1.0 / 9007199254740992.0);
}

static void watch(int descriptor, unsigned id) {
  struct epoll_event event = {.events = EPOLLIN, .data.u32 = id};
  epoll_ctl(epoll, EPOLL_CTL_ADD, descriptor, &event);
}

static struct sockaddr_in local(int port) {
  return (struct sockaddr_in){
      .sin_family = AF_INET, .sin_port = htons(port), .sin_addr.s_addr = htonl(INADDR_LOOPBACK)};
}

static int open_socket(void) {
  int descriptor = socket(AF_INET, SOCK_DGRAM | SOCK_NONBLOCK, 0), size = 8 << 20;
  setsockopt(descriptor, SOL_SOCKET, SO_RCVBUFFORCE, &size, sizeof size);
  setsockopt(descriptor, SOL_SOCKET, SO_SNDBUFFORCE, &size, sizeof size);
  return descriptor;
}

static void enter(int way, Flow *flow, const unsigned char *data, int length, int socket, struct sockaddr_in to) {
  Direction *direction = &directions[way];
  uint64_t time = now();
  Flow unused;
  if (way == UP) // Only what the server sends is counted.
    flow = &unused;
  flow->packets++;
  flow->bytes += length;
  if (direction->busy_until < time)
    direction->busy_until = time;
  if (bits_per_second > 0) {
    uint64_t wait = direction->busy_until - time;
    if (wait > buffer) {
      flow->dropped++;
      return;
    }
    flow->waits += wait / 1e6;
    direction->busy_until += (uint64_t)((length + 28) * 8e9 / bits_per_second); // With the headers of IP and UDP.
  }
  if (random_share() < loss) { // After it has used the line.
    flow->lost++;
    return;
  }
  if (direction->next - direction->first >= MAX_PACKETS) {
    flow->dropped++;
    return;
  }
  Packet *packet = &direction->packets[direction->next++ % MAX_PACKETS];
  packet->arrives = direction->busy_until + delay;
  packet->socket = socket;
  packet->to = to;
  packet->length = length;
  memcpy(packet->data, data, length);
}

static void deliver(Direction *direction) {
  uint64_t time = now();
  for (; direction->first != direction->next; direction->first++) {
    Packet *packet = &direction->packets[direction->first % MAX_PACKETS];
    if (packet->arrives > time)
      return;
    if (packet->to.sin_family)
      sendto(packet->socket, packet->data, packet->length, 0, (void *)&packet->to, sizeof packet->to);
    else
      send(packet->socket, packet->data, packet->length, 0);
  }
}

// Each client gets a socket of its own towards the server. Returns null if there are too many.
static Client *find_client(int flow, const struct sockaddr_in *address) {
  for (int i = 0; i < client_count; i++)
    if (clients[i].flow == flow && clients[i].address.sin_port == address->sin_port &&
        clients[i].address.sin_addr.s_addr == address->sin_addr.s_addr)
      return &clients[i];
  if (client_count == MAX_CLIENTS)
    return NULL;
  Client *client = &clients[client_count];
  *client = (Client){.socket = open_socket(), .flow = flow, .address = *address};
  connect(client->socket, (void *)&flows[flow].server, sizeof flows[flow].server);
  watch(client->socket, client_count++);
  return client;
}

static void read_from_clients(int index) {
  unsigned char data[2048];
  struct sockaddr_in from;
  socklen_t size = sizeof from;
  int length;
  while ((length = recvfrom(flows[index].listener, data, sizeof data, 0, (void *)&from, &size)) >= 0) {
    Client *client = find_client(index, &from);
    if (client)
      enter(UP, &flows[index], data, length, client->socket, (struct sockaddr_in){0});
    size = sizeof from;
  }
}

static void read_from_server(const Client *client) {
  unsigned char data[2048];
  int length;
  while ((length = recv(client->socket, data, sizeof data, 0)) >= 0)
    enter(DOWN, &flows[client->flow], data, length, flows[client->flow].listener, client->address);
}

static void set_timer(int timer) {
  uint64_t next = 0;
  for (int way = UP; way <= DOWN; way++) {
    Direction *direction = &directions[way];
    if (direction->first == direction->next)
      continue;
    uint64_t arrives = direction->packets[direction->first % MAX_PACKETS].arrives;
    if (!next || arrives < next)
      next = arrives;
  }
  struct itimerspec time = {.it_value = {.tv_sec = next / 1000000000, .tv_nsec = next % 1000000000}};
  timerfd_settime(timer, TFD_TIMER_ABSTIME, &time, NULL);
}

static void report(void) {
  for (int i = 0; i < flow_count; i++) {
    Flow *flow = &flows[i];
    fprintf(stderr, "flow %d %lu %lu %lu %lu %.1f\n", i, flow->packets, flow->lost, flow->dropped, flow->bytes,
            flow->waits);
  }
}

int main(int count, char **values) {
  if (count < 6 || count > 5 + MAX_FLOWS) {
    fprintf(stderr, "link <delay ms> <loss %%> <Mbit/s> <buffer ms> <listen port>:<server port>...\n");
    return 2;
  }
  if (getenv("SEED"))
    seed ^= strtoull(getenv("SEED"), NULL, 10) * 0x9E3779B97F4A7C15ull;
  delay = atof(values[1]) * 1e6;
  loss = atof(values[2]) / 100;
  bits_per_second = atof(values[3]) * 1e6;
  buffer = atof(values[4]) * 1e6;
  for (int way = UP; way <= DOWN; way++)
    directions[way].packets = malloc(sizeof(Packet) * (size_t)MAX_PACKETS);

  epoll = epoll_create1(0);
  int timer = timerfd_create(CLOCK_MONOTONIC, TFD_NONBLOCK);
  watch(timer, TIMER);
  for (; flow_count < count - 5; flow_count++) {
    int listen_port, server_port;
    if (sscanf(values[5 + flow_count], "%d:%d", &listen_port, &server_port) != 2)
      return 2;
    Flow *flow = &flows[flow_count];
    flow->listener = open_socket();
    flow->server = local(server_port);
    struct sockaddr_in address = local(listen_port);
    if (bind(flow->listener, (void *)&address, sizeof address)) {
      perror("bind");
      return 1;
    }
    watch(flow->listener, LISTENER + flow_count);
  }

  for (uint64_t last = now();;) {
    set_timer(timer);
    struct epoll_event events[64];
    int ready = epoll_wait(epoll, events, 64, 1000);
    for (int i = 0; i < ready; i++) {
      unsigned id = events[i].data.u32;
      uint64_t expirations;
      if (id == TIMER) {
        if (read(timer, &expirations, sizeof expirations) < 0)
          continue; // It has been set again since.
      } else if (id >= LISTENER)
        read_from_clients(id - LISTENER);
      else
        read_from_server(&clients[id]);
    }
    deliver(&directions[UP]);
    deliver(&directions[DOWN]);
    if (now() - last > 1000000000ull) {
      last = now();
      report();
    }
  }
}
