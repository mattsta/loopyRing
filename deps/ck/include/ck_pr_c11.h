#pragma once

#include "ck_pr.h"

#define ck_pr_add(target, delta)     \
    _Generic(target,                  \
            uint8_t *: ck_pr_add_8,    \
            uint64_t *: ck_pr_add_64,   \
            uint32_t *: ck_pr_add_32,    \
            uint16_t *: ck_pr_add_16,     \
            unsigned int *: ck_pr_add_uint,\
            double *: ck_pr_add_double,     \
            void *: ck_pr_add_ptr,           \
            char *: ck_pr_add_char,           \
            int *: ck_pr_add_int)(target, delta)

#define ck_pr_sub(target, delta)     \
    _Generic(target,                  \
            uint8_t *: ck_pr_sub_8,    \
            uint64_t *: ck_pr_sub_64,   \
            uint32_t *: ck_pr_sub_32,    \
            uint16_t *: ck_pr_sub_16,     \
            unsigned int *: ck_pr_sub_uint,\
            double *: ck_pr_sub_double,     \
            void *: ck_pr_sub_ptr,           \
            char *: ck_pr_sub_char,           \
            int *: ck_pr_sub_int)(target, delta)

#define ck_pr_inc(target)            \
    _Generic(target,                  \
            uint8_t *: ck_pr_inc_8,    \
            uint64_t *: ck_pr_inc_64,   \
            uint32_t *: ck_pr_inc_32,    \
            uint16_t *: ck_pr_inc_16,     \
            unsigned int *: ck_pr_inc_uint,\
            double *: ck_pr_inc_double,     \
            void *: ck_pr_inc_ptr,           \
            char *: ck_pr_inc_char,           \
            int *: ck_pr_inc_int)(target       )

#define ck_pr_inc_zero(target, z)         \
    _Generic(target,                       \
            uint8_t *: ck_pr_inc_8_zero,    \
            uint64_t *: ck_pr_inc_64_zero,   \
            uint32_t *: ck_pr_inc_32_zero,    \
            uint16_t *: ck_pr_inc_16_zero,     \
            unsigned int *: ck_pr_inc_uint_zero,\
            double *: ck_pr_inc_double_zero,     \
            void *: ck_pr_inc_ptr_zero,           \
            char *: ck_pr_inc_char_zero,           \
            int *: ck_pr_inc_int)(target, z         )

#define ck_pr_dec(target)            \
    _Generic(target,                  \
            uint8_t *: ck_pr_dec_8,    \
            uint64_t *: ck_pr_dec_64,   \
            uint32_t *: ck_pr_dec_32,    \
            uint16_t *: ck_pr_dec_16,     \
            unsigned int *: ck_pr_dec_uint,\
            double *: ck_pr_dec_double,     \
            void *: ck_pr_dec_ptr,           \
            char *: ck_pr_dec_char,           \
            int *: ck_pr_dec_int)(target       )

#define ck_pr_dec_zero(target, z)         \
    _Generic(target,                       \
            uint8_t *: ck_pr_dec_8_zero,    \
            uint64_t *: ck_pr_dec_64_zero,   \
            uint32_t *: ck_pr_dec_32_zero,    \
            uint16_t *: ck_pr_dec_16_zero,     \
            unsigned int *: ck_pr_dec_uint_zero,\
            double *: ck_pr_dec_double_zero,     \
            void *: ck_pr_dec_ptr_zero,           \
            char *: ck_pr_dec_char_zero,           \
            int *: ck_pr_dec_int)(target, z         )

#define ck_pr_faa(target, delta)     \
    _Generic(target,                  \
            uint8_t *: ck_pr_faa_8,    \
            uint64_t *: ck_pr_faa_64,   \
            uint32_t *: ck_pr_faa_32,    \
            uint16_t *: ck_pr_faa_16,     \
            unsigned int *: ck_pr_faa_uint,\
            double *: ck_pr_faa_double,     \
            void *: ck_pr_faa_ptr,           \
            char *: ck_pr_faa_char,           \
            int *: ck_pr_faa_int)(target, delta)

#define ck_pr_fas(target, delta)     \
    _Generic(target,                  \
            uint8_t *: ck_pr_fas_8,    \
            uint64_t *: ck_pr_fas_64,   \
            uint32_t *: ck_pr_fas_32,    \
            uint16_t *: ck_pr_fas_16,     \
            unsigned int *: ck_pr_fas_uint,\
            double *: ck_pr_fas_double,     \
            void *: ck_pr_fas_ptr,           \
            char *: ck_pr_fas_char,           \
            int *: ck_pr_fas_int)(tart, delta  )

#define ck_pr_xor(target, delta)     \
    _Generic(target,                  \
            uint8_t *: ck_pr_xor_8,    \
            uint64_t *: ck_pr_xor_64,   \
            uint32_t *: ck_pr_xor_32,    \
            uint16_t *: ck_pr_xor_16,     \
            unsigned int *: ck_pr_xor_uint,\
            double *: ck_pr_xor_double,     \
            void *: ck_pr_xor_ptr,           \
            char *: ck_pr_xor_char,           \
            int *: ck_pr_xor_int)(target, delta)

#define ck_pr_not(target, delta)     \
    _Generic(target,                  \
            uint8_t *: ck_pr_not_8,    \
            uint64_t *: ck_pr_not_64,   \
            uint32_t *: ck_pr_not_32,    \
            uint16_t *: ck_pr_not_16,     \
            unsigned int *: ck_pr_not_uint,\
            double *: ck_pr_not_double,     \
            void *: ck_pr_not_ptr,           \
            char *: ck_pr_not_char,           \
            int *: ck_pr_not_int)(target, delta)

#define ck_pr_or(target, delta)     \
    _Generic(target,                 \
            uint8_t *: ck_pr_or_8,    \
            uint64_t *: ck_pr_or_64,   \
            uint32_t *: ck_pr_or_32,    \
            uint16_t *: ck_pr_or_16,     \
            unsigned int *: ck_pr_or_uint,\
            double *: ck_pr_or_double,     \
            void *: ck_pr_or_ptr,           \
            char *: ck_pr_or_char,           \
            int *: ck_pr_or_int)(target, delta)

#define ck_pr_and(target, delta)     \
    _Generic(target,                  \
            uint8_t *: ck_pr_and_8,    \
            uint64_t *: ck_pr_and_64,   \
            uint32_t *: ck_pr_and_32,    \
            uint16_t *: ck_pr_and_16,     \
            unsigned int *: ck_pr_and_uint,\
            double *: ck_pr_and_double,     \
            void *: ck_pr_and_ptr,           \
            char *: ck_pr_and_char,           \
            int *: ck_pr_and_int)(target, delta)
