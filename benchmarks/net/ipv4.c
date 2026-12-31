// For machines without IPv6. MsQuic only opens IPv6 sockets, which also take IPv4, so this gives it IPv4 sockets
// instead:
//   LD_PRELOAD=./ipv4.so <program>
// It turns addresses like ::ffff:127.0.0.1 and the control messages of IPv6 into those of IPv4 and back.
// With UDP_BUFFER=<bytes>, the sockets get this for their buffers in both directions, whatever the program asks for.
// It calls the kernel itself, because looking up the real functions can deadlock while libraries load.
#define _GNU_SOURCE
#include <errno.h>
#include <netinet/in.h>
#include <netinet/ip.h>
#include <netinet/udp.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/syscall.h>
#include <unistd.h>

enum { MAX_SOCKETS = 65536, MAX_BATCH = 32 };

static unsigned char is_replaced[MAX_SOCKETS];

static int replaced(int socket) { return socket >= 0 && socket < MAX_SOCKETS && is_replaced[socket]; }

static void to_ipv4(const struct sockaddr *from, struct sockaddr_in *to) {
  if (from->sa_family == AF_INET) {
    *to = *(const struct sockaddr_in *)from;
    return;
  }
  const struct sockaddr_in6 *address = (const void *)from;
  *to = (struct sockaddr_in){.sin_family = AF_INET, .sin_port = address->sin6_port};
  if (IN6_IS_ADDR_V4MAPPED(&address->sin6_addr))
    memcpy(&to->sin_addr, address->sin6_addr.s6_addr + 12, 4);
  else if (IN6_IS_ADDR_LOOPBACK(&address->sin6_addr))
    to->sin_addr.s_addr = htonl(INADDR_LOOPBACK);
}

static struct in6_addr map(struct in_addr address) {
  struct in6_addr mapped = {.s6_addr = {[10] = 0xff, [11] = 0xff}};
  memcpy(mapped.s6_addr + 12, &address, 4);
  return mapped;
}

static void to_ipv6(const struct sockaddr_in *from, struct sockaddr_in6 *to) {
  struct sockaddr_in address = *from; // They can be in the same place.
  *to =
      (struct sockaddr_in6){.sin6_family = AF_INET6, .sin6_port = address.sin_port, .sin6_addr = map(address.sin_addr)};
}

int socket(int domain, int type, int protocol) {
  int socket = syscall(SYS_socket, domain == AF_INET6 ? AF_INET : domain, type, protocol);
  if (socket >= 0 && socket < MAX_SOCKETS)
    is_replaced[socket] = domain == AF_INET6;
  const char *buffer = getenv("UDP_BUFFER");
  if (replaced(socket) && buffer) {
    int bytes = atoi(buffer);
    syscall(SYS_setsockopt, socket, SOL_SOCKET, SO_RCVBUF, &bytes, sizeof bytes);
    syscall(SYS_setsockopt, socket, SOL_SOCKET, SO_SNDBUF, &bytes, sizeof bytes);
  }
  return socket;
}

static int with_ipv4(long call, int socket, const struct sockaddr *address, socklen_t length) {
  if (!replaced(socket) || address->sa_family == AF_UNSPEC)
    return syscall(call, socket, address, length);
  struct sockaddr_in ipv4;
  to_ipv4(address, &ipv4);
  return syscall(call, socket, &ipv4, sizeof ipv4);
}

int bind(int socket, const struct sockaddr *address, socklen_t length) {
  return with_ipv4(SYS_bind, socket, address, length);
}

int connect(int socket, const struct sockaddr *address, socklen_t length) {
  return with_ipv4(SYS_connect, socket, address, length);
}

static int name(long call, int socket, struct sockaddr *address, socklen_t *length) {
  if (!replaced(socket))
    return syscall(call, socket, address, length);
  struct sockaddr_in ipv4;
  socklen_t size = sizeof ipv4;
  int error = syscall(call, socket, &ipv4, &size);
  if (!error && *length >= sizeof(struct sockaddr_in6)) {
    to_ipv6(&ipv4, (void *)address);
    *length = sizeof(struct sockaddr_in6);
  }
  return error;
}

int getsockname(int socket, struct sockaddr *address, socklen_t *length) {
  return name(SYS_getsockname, socket, address, length);
}

int getpeername(int socket, struct sockaddr *address, socklen_t *length) {
  return name(SYS_getpeername, socket, address, length);
}

int setsockopt(int socket, int level, int option, const void *value, socklen_t length) {
  if (replaced(socket) && level == SOL_SOCKET && (option == SO_RCVBUF || option == SO_SNDBUF) && getenv("UDP_BUFFER"))
    return 0;
  if (!replaced(socket) || level != IPPROTO_IPV6)
    return syscall(SYS_setsockopt, socket, level, option, value, length);
  int probe = IP_PMTUDISC_PROBE;
  switch (option) {
  case IPV6_DONTFRAG:
  case IPV6_MTU_DISCOVER:
    return syscall(SYS_setsockopt, socket, IPPROTO_IP, IP_MTU_DISCOVER, &probe, sizeof probe);
  case IPV6_RECVPKTINFO:
    return syscall(SYS_setsockopt, socket, IPPROTO_IP, IP_PKTINFO, value, length);
  case IPV6_RECVTCLASS:
    return syscall(SYS_setsockopt, socket, IPPROTO_IP, IP_RECVTOS, value, length);
  case IPV6_TCLASS:
    return syscall(SYS_setsockopt, socket, IPPROTO_IP, IP_TOS, value, length);
  case IPV6_RECVHOPLIMIT:
    return syscall(SYS_setsockopt, socket, IPPROTO_IP, IP_RECVTTL, value, length);
  case IPV6_UNICAST_HOPS:
    return syscall(SYS_setsockopt, socket, IPPROTO_IP, IP_TTL, value, length);
  default:
    return 0; // Also IPV6_V6ONLY, which has no meaning here.
  }
}

int getsockopt(int socket, int level, int option, void *value, socklen_t *length) {
  if (replaced(socket) && level == IPPROTO_IPV6) {
    *(int *)value = 0; // It isn't only for IPv6.
    *length = sizeof(int);
    return 0;
  }
  int error = syscall(SYS_getsockopt, socket, level, option, value, length);
  if (!error && replaced(socket) && level == SOL_SOCKET && option == SO_DOMAIN)
    *(int *)value = AF_INET6;
  return error;
}

// Copies the control messages of a message, and lets "change" turn each into the other kind. It returns the new length
// of the data.
typedef size_t Change(const struct cmsghdr *from, struct cmsghdr *to, size_t length);

static size_t copy_control(const struct msghdr *message, void *space, Change *change) {
  struct cmsghdr *to = space;
  size_t used = 0;
  for (struct cmsghdr *from = CMSG_FIRSTHDR(message); from; from = CMSG_NXTHDR((struct msghdr *)message, from)) {
    to->cmsg_level = from->cmsg_level;
    to->cmsg_type = from->cmsg_type;
    size_t length = change(from, to, from->cmsg_len - CMSG_LEN(0));
    to->cmsg_len = CMSG_LEN(length);
    used += CMSG_SPACE(length);
    to = (void *)((char *)to + CMSG_SPACE(length));
  }
  return used;
}

static size_t change_received(const struct cmsghdr *from, struct cmsghdr *to, size_t length) {
  if (from->cmsg_level == IPPROTO_IP && from->cmsg_type == IP_PKTINFO) {
    const struct in_pktinfo *ipv4 = (const void *)CMSG_DATA(from);
    struct in6_pktinfo ipv6 = {.ipi6_ifindex = ipv4->ipi_ifindex, .ipi6_addr = map(ipv4->ipi_addr)};
    to->cmsg_level = IPPROTO_IPV6;
    to->cmsg_type = IPV6_PKTINFO;
    memcpy(CMSG_DATA(to), &ipv6, sizeof ipv6);
    return sizeof ipv6;
  }
  if (from->cmsg_level == IPPROTO_IP && from->cmsg_type == IP_TOS) { // One byte in IPv4, and an int in IPv6.
    int tos = *CMSG_DATA(from);
    to->cmsg_level = IPPROTO_IPV6;
    to->cmsg_type = IPV6_TCLASS;
    memcpy(CMSG_DATA(to), &tos, sizeof tos);
    return sizeof tos;
  }
  if (from->cmsg_level == IPPROTO_IP && from->cmsg_type == IP_TTL) {
    to->cmsg_level = IPPROTO_IPV6;
    to->cmsg_type = IPV6_HOPLIMIT;
  }
  memcpy(CMSG_DATA(to), CMSG_DATA(from), length);
  return length;
}

static size_t change_sent(const struct cmsghdr *from, struct cmsghdr *to, size_t length) {
  if (from->cmsg_level == IPPROTO_IPV6 && from->cmsg_type == IPV6_PKTINFO) {
    const struct in6_pktinfo *ipv6 = (const void *)CMSG_DATA(from);
    struct in_pktinfo ipv4 = {.ipi_ifindex = ipv6->ipi6_ifindex};
    memcpy(&ipv4.ipi_spec_dst, ipv6->ipi6_addr.s6_addr + 12, 4);
    to->cmsg_level = IPPROTO_IP;
    to->cmsg_type = IP_PKTINFO;
    memcpy(CMSG_DATA(to), &ipv4, sizeof ipv4);
    return sizeof ipv4;
  }
  if (from->cmsg_level == IPPROTO_IPV6 && from->cmsg_type == IPV6_TCLASS) {
    to->cmsg_level = IPPROTO_IP;
    to->cmsg_type = IP_TOS;
  }
  memcpy(CMSG_DATA(to), CMSG_DATA(from), length);
  return length;
}

static void change_after_receiving(struct msghdr *message) {
  if (message->msg_name && message->msg_namelen == sizeof(struct sockaddr_in)) {
    to_ipv6(message->msg_name, message->msg_name);
    message->msg_namelen = sizeof(struct sockaddr_in6);
  }
  if (message->msg_control && message->msg_controllen) {
    _Alignas(struct cmsghdr) char space[512] = {0};
    message->msg_controllen = copy_control(message, space, change_received);
    memcpy(message->msg_control, space, message->msg_controllen);
  }
}

typedef struct { // A changed copy of a message's header.
  struct msghdr header;
  struct sockaddr_in address;
  _Alignas(struct cmsghdr) char control[256];
} Outgoing;

static struct msghdr *change_before_sending(const struct msghdr *message, Outgoing *copy) {
  copy->header = *message;
  if (message->msg_name) {
    to_ipv4(message->msg_name, &copy->address);
    copy->header.msg_name = &copy->address;
    copy->header.msg_namelen = sizeof copy->address;
  }
  if (message->msg_control && message->msg_controllen) {
    copy->header.msg_control = copy->control;
    copy->header.msg_controllen = copy_control(message, copy->control, change_sent);
  }
  return &copy->header;
}

ssize_t sendmsg(int socket, const struct msghdr *message, int flags) {
  Outgoing copy;
  return syscall(SYS_sendmsg, socket, replaced(socket) ? change_before_sending(message, &copy) : message, flags);
}

int sendmmsg(int socket, struct mmsghdr *messages, unsigned count, int flags) {
  if (!replaced(socket))
    return syscall(SYS_sendmmsg, socket, messages, count, flags);
  Outgoing copies[MAX_BATCH];
  struct mmsghdr changed[MAX_BATCH];
  if (count > MAX_BATCH)
    count = MAX_BATCH; // The caller sends the others again.
  for (unsigned i = 0; i < count; i++)
    changed[i] = (struct mmsghdr){.msg_hdr = *change_before_sending(&messages[i].msg_hdr, &copies[i])};
  int sent = syscall(SYS_sendmmsg, socket, changed, count, flags);
  for (int i = 0; i < sent; i++)
    messages[i].msg_len = changed[i].msg_len;
  return sent;
}

ssize_t recvmsg(int socket, struct msghdr *message, int flags) {
  ssize_t length = syscall(SYS_recvmsg, socket, message, flags);
  if (length >= 0 && replaced(socket))
    change_after_receiving(message);
  return length;
}

int recvmmsg(int socket, struct mmsghdr *messages, unsigned count, int flags, struct timespec *timeout) {
  int received = syscall(SYS_recvmmsg, socket, messages, count, flags, timeout);
  for (int i = 0; i < received && replaced(socket); i++)
    change_after_receiving(&messages[i].msg_hdr);
  return received;
}
