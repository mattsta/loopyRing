#pragma once

#include "ck_brlock.h"
#include "ck_bytelock.h"
#include "ck_pflock.h"
#include "ck_rwlock.h"
#include "ck_swlock.h"
#include "ck_tflock.h"

#define ck_lock_read_lock(lock)                        \
    _Generic(lock,                                      \
        ck_brlock_t *: ck_brlock_read_lock,              \
        ck_bytelock_t *: ck_bytelock_read_lock,           \
        ck_pflock_t *: ck_pflock_read_lock,                \
        ck_rwlock_t *: ck_rwlock_read_lock,                 \
        ck_swlock_t *: ck_swlock_read_lock,                  \
        ck_tflock_ticket_t *: ck_tflock_ticket_read_lock)(lock)

#define ck_lock_read_unlock(lock)                        \
    _Generic(lock,                                        \
        ck_brlock_t *: ck_brlock_read_unlock,              \
        ck_bytelock_t *: ck_bytelock_read_unlock,           \
        ck_pflock_t *: ck_pflock_read_unlock,                \
        ck_rwlock_t *: ck_rwlock_read_unlock,                 \
        ck_swlock_t *: ck_swlock_read_unlock,                  \
        ck_tflock_ticket_t *: ck_tflock_ticket_read_unlock)(lock)

#define ck_lock_write_lock(lock)                        \
    _Generic(lock,                                       \
        ck_brlock_t *: ck_brlock_write_lock,              \
        ck_bytelock_t *: ck_bytelock_write_lock,           \
        ck_pflock_t *: ck_pflock_write_lock,                \
        ck_rwlock_t *: ck_rwlock_write_lock,                 \
        ck_swlock_t *: ck_swlock_write_lock,                  \
        ck_tflock_ticket_t *: ck_tflock_ticket_write_lock)(lock)

#define ck_lock_write_unlock(lock)                        \
    _Generic(lock,                                         \
        ck_brlock_t *: ck_brlock_write_unlock,              \
        ck_bytelock_t *: ck_bytelock_write_unlock,           \
        ck_pflock_t *: ck_pflock_write_unlock,                \
        ck_rwlock_t *: ck_rwlock_write_unlock,                 \
        ck_swlock_t *: ck_swlock_write_unlock,                  \
        ck_tflock_ticket_t *: ck_tflock_ticket_write_unlock)(lock)
