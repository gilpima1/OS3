/*
 * udp_client.c: A very, very primitive UDP client.
 *
 * To run:
 *  ./udp_client <hostname> <port> <message>
 *
 * Sends <message> as one datagram to <hostname>:<port>, waits up to 3
 * seconds for a reply datagram, and prints it.
 *
 * Use it to test the server's add port and status port, e.g.:
 *  ./udp_client localhost 5004 ADD
 *  ./udp_client localhost 5005 STATUS
 */

#include "segel.h"

#define REPLY_TIMEOUT_SEC 3

int main(int argc, char *argv[])
{
    char reply[MAXBUF];
    struct sockaddr_in server_addr;

    if (argc != 4) {
        fprintf(stderr, "Usage: %s <hostname> <port> <message>\n", argv[0]);
        exit(1);
    }

    int sd = socket(AF_INET, SOCK_DGRAM, 0);
    if (sd < 0)
        unix_error("socket error");

    struct hostent *host = gethostbyname(argv[1]);
    if (host == NULL) {
        fprintf(stderr, "Unknown host: %s\n", argv[1]);
        exit(1);
    }
    bzero(&server_addr, sizeof(server_addr));
    server_addr.sin_family = AF_INET;
    server_addr.sin_port = htons(atoi(argv[2]));
    server_addr.sin_addr = *(struct in_addr *) host->h_addr_list[0];

    if (sendto(sd, argv[3], strlen(argv[3]), 0,
               (struct sockaddr *) &server_addr, sizeof(server_addr)) < 0)
        unix_error("sendto error");

    // Wait for the reply, but not forever: UDP datagrams may be lost.
    struct timeval timeout = { REPLY_TIMEOUT_SEC, 0 };
    setsockopt(sd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));

    int n = recvfrom(sd, reply, sizeof(reply) - 1, 0, NULL, NULL);
    if (n < 0) {
        fprintf(stderr, "No reply within %d seconds\n", REPLY_TIMEOUT_SEC);
        exit(1);
    }
    reply[n] = '\0';
    printf("%s\n", reply);

    Close(sd);
    return 0;
}
