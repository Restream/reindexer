#pragma once
#include <cstddef>

void allocdebug_show();
// Starts to count the allocations of each thread separately.
// On macOS it counts them for all threads together, as allocdebug_init_mt() does.
void allocdebug_init();
// Starts to count the allocations of all threads together.
void allocdebug_init_mt();
size_t get_alloc_size();
size_t get_alloc_size_total();
size_t get_alloc_cnt();
size_t get_alloc_cnt_total();
