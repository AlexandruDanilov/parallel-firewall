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
	unsigned long id_order = 0;

	while (true) {
		pthread_mutex_lock(&context->id_mutex);

		len = ring_buffer_dequeue(context->producer_rb, buffer, PKT_SZ);

		if (len > 0) {
			id_order = context->dequeue_order_id++;
		}

		pthread_mutex_unlock(&context->id_mutex);
 
		if (len <= 0)
			break;

		pkt = (so_packet_t *)buffer;
		action = process_packet(pkt);
		hash = packet_hash(pkt);

		pthread_mutex_lock(&context->write_mutex);

		while (id_order != context->next_write_order_id) {
			pthread_cond_wait(&context->write_cond, &context->write_mutex);
		}

		dprintf(context->out_file, "%s %016lx %lu\n", RES_TO_STR(action), hash, pkt->hdr.timestamp);

		context->next_write_order_id++;
		pthread_cond_broadcast(&context->write_cond);
		pthread_mutex_unlock(&context->write_mutex);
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

	so_consumer_ctx_t *ctx_arr = malloc(sizeof(so_consumer_ctx_t));

	if (!ctx_arr) {
		perror("Malloc fail");
		close (file);
		return -1;
	}

	pthread_mutex_init(&ctx_arr->id_mutex, NULL);
	ctx_arr->dequeue_order_id = 0;
	pthread_mutex_init(&ctx_arr->write_mutex, NULL);
	pthread_cond_init(&ctx_arr->write_cond, NULL);
	ctx_arr->next_write_order_id = 0;
	ctx_arr->producer_rb = rb;
	ctx_arr->out_file = file;
	
	for (int i = 0; i < num_consumers; i++) {
		/*
		 * TODO: Launch consumer threads
		 **/
		int rc = pthread_create(&tids[i], NULL, (void *)consumer_thread, ctx_arr);
		if (rc != 0) {
			perror("pthread_create fail");
			close(file);
			free(ctx_arr);
			return -1;	
		}
	}

	return num_consumers;
}
