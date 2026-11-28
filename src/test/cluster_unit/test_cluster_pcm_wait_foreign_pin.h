/*-------------------------------------------------------------------------
 *
 * test_cluster_pcm_wait_foreign_pin.h
 *     Hold a PCM reference from a second process during waiter cleanup.
 *
 * Portions Copyright (c) 1996-2026, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *     src/test/cluster_unit/test_cluster_pcm_wait_foreign_pin.h
 *
 * NOTES
 *     Pipes order the real pin acquisitions against the shared test entry.
 *
 *-------------------------------------------------------------------------
 */
#ifndef TEST_CLUSTER_PCM_WAIT_FOREIGN_PIN_H
#define TEST_CLUSTER_PCM_WAIT_FOREIGN_PIN_H

#include <sys/mman.h>
#include <sys/wait.h>
#include <unistd.h>

static pid_t pin_holder_pid;
static int pin_holder_release_fd;

static void
share_wait_entries(void)
{
	shared_pcm_entries = mmap(NULL, sizeof(*shared_pcm_entries), PROT_READ | PROT_WRITE,
							  MAP_SHARED | MAP_ANONYMOUS, -1, 0);
	if (shared_pcm_entries == MAP_FAILED) {
		perror("mmap PCM entries");
		exit(1);
	}
}

static void
foreign_pin_acquire(const BufferTag *tag)
{
	int ready[2], release[2];
	char byte;

	if (pipe(ready) < 0 || pipe(release) < 0 || (pin_holder_pid = fork()) < 0) {
		perror("start PCM pin holder");
		exit(1);
	}
	if (pin_holder_pid == 0) {
		PcmEntryAcquireResult result;
		PcmEntryRef ref;

		close(ready[0]);
		close(release[1]);
		MyProcPid = getpid();
		MyBackendId++;
		if (!pcm_entry_ref_acquire(tag, false, &ref, &result) ||
			write(ready[1], "P", 1) != 1 || read(release[0], &byte, 1) != 1)
			_exit(1);
		pcm_entry_ref_release(&ref);
		_exit(0);
	}
	close(ready[1]);
	close(release[0]);
	if (read(ready[0], &byte, 1) != 1) {
		fprintf(stderr, "foreign PCM pin acquisition failed\n");
		exit(1);
	}
	close(ready[0]);
	pin_holder_release_fd = release[1];
}

static void
foreign_pin_release(void)
{
	int status;

	UT_ASSERT_EQ(write(pin_holder_release_fd, "R", 1), 1);
	close(pin_holder_release_fd);
	UT_ASSERT_EQ(waitpid(pin_holder_pid, &status, 0), pin_holder_pid);
	UT_ASSERT(WIFEXITED(status) && WEXITSTATUS(status) == 0);
}

#endif /* TEST_CLUSTER_PCM_WAIT_FOREIGN_PIN_H */
