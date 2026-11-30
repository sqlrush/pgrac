/* Shared leaf for fixtures with no published native-file table or outstanding borrows.
 * Author: SqlRush <sqlrush@gmail.com> */
#ifndef TEST_CLUSTER_NATIVE_FILES_UNAVAILABLE_H
#define TEST_CLUSTER_NATIVE_FILES_UNAVAILABLE_H

#include "cluster/cluster_control_native_files.h"

ClusterControlNativeResultV2
cluster_control_native_files_inventory_v2(Size budget, ClusterControlNativeInventoryV2 **out)
{
	return CLUSTER_NATIVE_FILES_REFUSED_V2;
}

bool
cluster_control_native_files_inventory_current_v2(const ClusterControlNativeInventoryV2 *inventory)
{
	return false;
}

void
cluster_control_native_inventory_destroy_v2(ClusterControlNativeInventoryV2 **inventory)
{
	if (inventory != NULL && *inventory != NULL)
		abort();
}

bool
cluster_control_native_file_current_v2(const ClusterControlNativeFileBorrowV2 *borrow)
{
	abort();
}

bool
cluster_control_native_file_release_v2(ClusterControlNativeFileBorrowV2 *borrow)
{
	abort();
}

#endif
