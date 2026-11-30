/* Physical files and allocation probes used by the cold DROP fixture. */
#ifndef TEST_CLUSTER_DROP_CRASH_FILES_H
#define TEST_CLUSTER_DROP_CRASH_FILES_H

#include "storage/relfilelocator.h"

extern unsigned drop_files_unlink_attempts;
extern bool drop_files_setup(const char *root);
extern bool drop_files_seed(RelFileLocator locator);
extern bool drop_files_path(RelFileLocator locator, ForkNumber fork, char path[MAXPGPATH]);
extern bool drop_files_exists(RelFileLocator locator, ForkNumber fork);
extern void drop_files_set_unlink_fault(const char *path);
extern bool drop_files_sync(RelFileLocator locator);
extern RelFileNumber drop_files_allocate(RelFileLocator start, bool coupled);

#endif
