// SPDX-License-Identifier: BSD-3-Clause

#include <pthread.h>
#include <fcntl.h>
#include <unistd.h>

#include "consumer.h"
#include "ring_buffer.h"
#include "packet.h"
#include "utils.h"
#include <stdlib.h>

void consumer_thread(so_consumer_ctx_t *ctx)
{
	/* TODO: implement consumer thread */
	(void) ctx;
	so_consumer_ctx_t *context = (so_consumer_ctx_t *)ctx;
	char buffer[PKT_SZ];
	ssize_t len;
	so_packet_t *pkt;
	so_action_t action;
	unsigned long hash;

	while (true) {
		len = ring_buffer_dequeue(context->producer_rb, buffer, PKT_SZ);
		if (len <= 0)
			break;

		pkt = (so_packet_t *)buffer;

		action = process_packet(pkt);
		hash = packet_hash(pkt);

		dprintf(context->out_file, "%s %016lx %lu\n", RES_TO_STR(action), hash, pkt->hdr.timestamp);
	}
}

int create_consumers(pthread_t *tids,
					 int num_consumers,
					 struct so_ring_buffer_t *rb,
					 const char *out_filename)
{
	(void) tids;
	(void) num_consumers;
	(void) rb;
	(void) out_filename;

	int file = open(out_filename, O_WRONLY | O_CREAT | O_TRUNC, 0666);
	if (file < 0) {
		perror("File fail");
		return -1;
	}

	so_consumer_ctx_t *ctx_arr = malloc(sizeof(so_consumer_ctx_t) * num_consumers);
	if (!ctx_arr) {
		perror("Malloc fail");
		close (file);
		return -1;
	}

	for (int i = 0; i < num_consumers; i++) {
		/*
		 * TODO: Launch consumer threads
		 **/
		ctx_arr[i].producer_rb = rb;
		ctx_arr[i].out_file = file;
		pthread_create(&tids[i], NULL, (void *)consumer_thread, &ctx_arr[i]);
	}

	return num_consumers;
}
